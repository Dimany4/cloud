package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// hanzod /v1/sandbox L1 KVM microVM customer build dispatcher.
//
// Customer builds (lane == customer) run inside isolated, ephemeral hanzo-vm
// L1 KVM microVMs via host hanzod (/v1/sandbox) instead of batch/v1 BuildKit
// Jobs in hanzo-build. This eliminates moby/buildkit:*-rootless pods and
// unconfined AppArmor for untrusted customer code, unblocking tenant-build-hold.
//
// Wire contract matches hanzoai/node daemon/src/sandbox_vm.rs + policy.rs:
//   - POST   /v1/sandbox/create      (CreateSandboxReq, deny_unknown_fields)
//   - POST   /v1/sandbox/{id}/exec   (ExecSandboxReq, deny_unknown_fields)
//   - GET    /v1/sandbox/{id}
//   - DELETE /v1/sandbox/{id}
//
// All requests carry Authorization: Bearer <machine-or-service-token>.
const (
	sandboxBuildPrefix = "sb-"

	// Default zero-config hanzod endpoints (ZT dark-network in cluster, loopback locally).
	defaultClusterHanzodURL = "http://hanzod.zt:3690"
	defaultLocalHanzodURL   = "http://127.0.0.1:3690"
	defaultSandboxTokenFile = "/etc/hanzo/sandbox/token"

	// Hard ceilings mirroring hanzoai/node daemon/src/sandbox_vm.rs.
	sandboxHardMaxCPUs        uint32 = 16
	sandboxHardMaxMemoryMB    uint64 = 16384
	sandboxHardMaxDiskMB      uint64 = 65536
	sandboxMinMemoryMB        uint64 = 256
	sandboxMinDiskMB          uint64 = 512
	sandboxMaxExecTimeoutSecs uint64 = 600
	sandboxMaxZTServices             = 16
	sandboxMaxAllowHosts             = 32

	sandboxCreateTimeout = 45 * time.Second
	sandboxDeleteTimeout = 15 * time.Second
	sandboxMaxLogBytes   = 256 * 1024
)

// sandboxCreateRequest matches hanzod CreateSandboxReq (serde deny_unknown_fields).
type sandboxCreateRequest struct {
	ID         string   `json:"id,omitempty"`
	TenantID   string   `json:"tenant_id,omitempty"`
	CPUs       uint32   `json:"cpus,omitempty"`
	MemoryMB   uint64   `json:"memory_mb,omitempty"`
	DiskMB     uint64   `json:"disk_mb,omitempty"`
	Persistent bool     `json:"persistent"`
	AllowNet   bool     `json:"allow_net"`
	ZTServices []string `json:"zt_services,omitempty"`
	AllowHosts []string `json:"allow_hosts,omitempty"`
}

// sandboxExecRequest matches hanzod ExecSandboxReq (serde deny_unknown_fields).
type sandboxExecRequest struct {
	Argv        []string `json:"argv"`
	TimeoutSecs uint64   `json:"timeout_secs,omitempty"`
}

// sandboxExecResponse matches hanzod POST /v1/sandbox/{id}/exec reply.
type sandboxExecResponse struct {
	OK        bool            `json:"ok"`
	ID        string          `json:"id"`
	Transport string          `json:"transport"`
	ExecMS    float64         `json:"exec_ms"`
	Result    json.RawMessage `json:"result"`
	Error     string          `json:"error,omitempty"`
}

type sandboxExecResult struct {
	ExitCode *int   `json:"exit_code"`
	Code     *int   `json:"code"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
}

type sandboxGetResponse struct {
	OK      bool `json:"ok"`
	Sandbox struct {
		ID    string `json:"id"`
		State string `json:"state"`
	} `json:"sandbox"`
}

type sandboxErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// sandboxBuildRequest is the validated customer build specification dispatched
// to an ephemeral hanzod /v1/sandbox L1 KVM microVM.
type sandboxBuildRequest struct {
	BuildID    string
	Org        string
	Tier       buildTier
	Image      string
	Argv       []string
	ZTServices []string
	AllowNet   bool
	AllowHosts []string
	CPUs       uint32
	MemoryMB   uint64
	DiskMB     uint64
	TimeoutSec uint64
}

type sandboxBuildRecord struct {
	sandboxID string
	buildID   string
	org       string
	startedAt time.Time
	done      bool
	succeeded bool
	reason    string
	logs      string
	digest    string
	finished  chan struct{}
}

// sandboxBuilder dispatches customer builds to hanzod /v1/sandbox L1 KVM microVMs
// and tracks their execution state, logs, digest, and guaranteed VM cleanup.
type sandboxBuilder struct {
	endpoint string
	client   *http.Client
	tokenFn  func(context.Context) (string, error)

	mu      sync.RWMutex
	byJob   map[string]*sandboxBuildRecord
	byBuild map[string]*sandboxBuildRecord
}

// newSandboxBuilder constructs the default zero-config hanzod /v1/sandbox builder.
// Endpoint auto-discovers hanzod over ZT in cluster or loopback locally; auth
// reads the mounted service bearer token without requiring extra env vars.
func newSandboxBuilder() *sandboxBuilder {
	return &sandboxBuilder{
		endpoint: discoverHanzodEndpoint(),
		client:   &http.Client{Timeout: time.Duration(sandboxMaxExecTimeoutSecs+30) * time.Second},
		tokenFn:  defaultSandboxToken,
		byJob:    make(map[string]*sandboxBuildRecord),
		byBuild:  make(map[string]*sandboxBuildRecord),
	}
}

// newSandboxBuilderWith constructs a sandboxBuilder with an explicit endpoint,
// HTTP client, and bearer token provider (used by tests and custom wiring).
func newSandboxBuilderWith(endpoint string, client *http.Client, tokenFn func(context.Context) (string, error)) *sandboxBuilder {
	if client == nil {
		client = &http.Client{Timeout: time.Duration(sandboxMaxExecTimeoutSecs+30) * time.Second}
	}
	if tokenFn == nil {
		tokenFn = defaultSandboxToken
	}
	return &sandboxBuilder{
		endpoint: strings.TrimRight(strings.TrimSpace(endpoint), "/"),
		client:   client,
		tokenFn:  tokenFn,
		byJob:    make(map[string]*sandboxBuildRecord),
		byBuild:  make(map[string]*sandboxBuildRecord),
	}
}

func discoverHanzodEndpoint() string {
	if u := strings.TrimSpace(os.Getenv("HANZOD_URL")); u != "" {
		return strings.TrimRight(u, "/")
	}
	if strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != "" {
		return defaultClusterHanzodURL
	}
	return defaultLocalHanzodURL
}

func defaultSandboxToken(_ context.Context) (string, error) {
	if path := strings.TrimSpace(os.Getenv("HANZO_SANDBOX_TOKEN_FILE")); path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read sandbox token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return "", errors.New("sandbox token file is empty")
		}
		return tok, nil
	}
	if tok := strings.TrimSpace(os.Getenv("HANZO_SANDBOX_TOKEN")); tok != "" {
		return tok, nil
	}
	if b, err := os.ReadFile(defaultSandboxTokenFile); err == nil {
		if tok := strings.TrimSpace(string(b)); tok != "" {
			return tok, nil
		}
	}
	return "", errors.New("hanzod sandbox credential not configured")
}

// isSandboxBuild reports whether jobName identifies an L1 KVM sandbox build.
func isSandboxBuild(jobName string) bool {
	return strings.HasPrefix(jobName, sandboxBuildPrefix)
}

// sandboxIDForBuild formats buildID into a valid hanzod sandbox identifier:
// 3..=48 characters of [a-z0-9-], starting and ending with alphanumeric.
func sandboxIDForBuild(buildID string) string {
	var b strings.Builder
	b.Grow(48)
	b.WriteString(sandboxBuildPrefix)
	prevDash := true
	for _, r := range strings.ToLower(strings.TrimSpace(buildID)) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case !prevDash:
			b.WriteByte('-')
			prevDash = true
		}
		if b.Len() >= 48 {
			break
		}
	}
	out := strings.TrimRight(b.String(), "-")
	if len(out) < 3 {
		out = "sb-build"
	}
	return out
}

// sandboxTierResources returns the clamped (cpus, memoryMB, diskMB, timeoutSecs)
// for tier, guaranteed to respect hanzod hard ceilings.
func sandboxTierResources(tier buildTier, cpus uint32, memoryMB, diskMB, timeoutSecs uint64) (uint32, uint64, uint64, uint64) {
	var defCPU uint32 = 4
	var defMem uint64 = 4096
	var defDisk uint64 = 16384
	var defTimeout uint64 = sandboxMaxExecTimeoutSecs
	switch tier {
	case tierFree:
		defCPU, defMem, defDisk, defTimeout = 2, 2048, 8192, 300
	case tierEstate:
		defCPU, defMem, defDisk, defTimeout = 4, 8192, 32768, sandboxMaxExecTimeoutSecs
	}
	if cpus == 0 {
		cpus = defCPU
	}
	if cpus > sandboxHardMaxCPUs {
		cpus = sandboxHardMaxCPUs
	}
	if memoryMB == 0 {
		memoryMB = defMem
	}
	if memoryMB < sandboxMinMemoryMB {
		memoryMB = sandboxMinMemoryMB
	}
	if memoryMB > sandboxHardMaxMemoryMB {
		memoryMB = sandboxHardMaxMemoryMB
	}
	if diskMB == 0 {
		diskMB = defDisk
	}
	if diskMB < sandboxMinDiskMB {
		diskMB = sandboxMinDiskMB
	}
	if diskMB > sandboxHardMaxDiskMB {
		diskMB = sandboxHardMaxDiskMB
	}
	if timeoutSecs == 0 {
		timeoutSecs = defTimeout
	}
	if timeoutSecs > sandboxMaxExecTimeoutSecs {
		timeoutSecs = sandboxMaxExecTimeoutSecs
	}
	return cpus, memoryMB, diskMB, timeoutSecs
}

// buildSandboxCreatePayload builds and validates the exact CreateSandboxReq payload
// for hanzod /v1/sandbox/create. Sandboxes default to ephemeral dark-network --zt mode.
func buildSandboxCreatePayload(req sandboxBuildRequest) (sandboxCreateRequest, uint64, error) {
	org := strings.TrimSpace(req.Org)
	if org == "" || len(org) > 128 || hasControlChar(org) {
		return sandboxCreateRequest{}, 0, errors.New("sandbox build requires a valid tenant org")
	}
	if strings.TrimSpace(req.BuildID) == "" {
		return sandboxCreateRequest{}, 0, errors.New("sandbox build requires a build ID")
	}
	if len(req.Argv) == 0 {
		return sandboxCreateRequest{}, 0, errors.New("sandbox build requires non-empty exec argv")
	}
	if len(req.ZTServices) > sandboxMaxZTServices {
		return sandboxCreateRequest{}, 0, fmt.Errorf("too many zt_services (%d > %d)", len(req.ZTServices), sandboxMaxZTServices)
	}
	if !req.AllowNet && len(req.AllowHosts) > 0 {
		return sandboxCreateRequest{}, 0, errors.New("allow_hosts requires allow_net=true")
	}
	if len(req.AllowHosts) > sandboxMaxAllowHosts {
		return sandboxCreateRequest{}, 0, fmt.Errorf("too many allow_hosts (%d > %d)", len(req.AllowHosts), sandboxMaxAllowHosts)
	}

	cpus, memMB, diskMB, timeoutSecs := sandboxTierResources(req.Tier, req.CPUs, req.MemoryMB, req.DiskMB, req.TimeoutSec)
	payload := sandboxCreateRequest{
		ID:         sandboxIDForBuild(req.BuildID),
		TenantID:   org,
		CPUs:       cpus,
		MemoryMB:   memMB,
		DiskMB:     diskMB,
		Persistent: false,
		AllowNet:   req.AllowNet,
		ZTServices: req.ZTServices,
	}
	if req.AllowNet {
		payload.AllowHosts = req.AllowHosts
	}
	return payload, timeoutSecs, nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func anySliceToStrings(in []any) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		if s, ok := v.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

// Launch creates an ephemeral L1 KVM sandbox on hanzod synchronously (failing
// fast on auth/admission/capacity errors), then executes the build argv in the
// background and guarantees DELETE /v1/sandbox/{id} on exit.
func (sb *sandboxBuilder) Launch(ctx context.Context, req sandboxBuildRequest) (string, error) {
	if sb == nil || sb.endpoint == "" {
		return "", errors.New("hanzod sandbox endpoint not configured")
	}
	createReq, timeoutSecs, err := buildSandboxCreatePayload(req)
	if err != nil {
		return "", err
	}
	token, err := sb.tokenFn(ctx)
	if err != nil {
		return "", fmt.Errorf("sandbox auth: %w", err)
	}

	createCtx, cancel := context.WithTimeout(ctx, sandboxCreateTimeout)
	defer cancel()
	if _, err := sb.doJSON(createCtx, http.MethodPost, "/v1/sandbox/create", token, createReq); err != nil {
		return "", fmt.Errorf("create L1 KVM build sandbox %s: %w", createReq.ID, err)
	}

	rec := &sandboxBuildRecord{
		sandboxID: createReq.ID,
		buildID:   req.BuildID,
		org:       req.Org,
		startedAt: time.Now(),
		finished:  make(chan struct{}),
	}
	sb.mu.Lock()
	sb.byJob[createReq.ID] = rec
	sb.byBuild[req.BuildID] = rec
	sb.mu.Unlock()

	execReq := sandboxExecRequest{
		Argv:        append([]string(nil), req.Argv...),
		TimeoutSecs: timeoutSecs,
	}
	go sb.runBuild(rec, execReq)
	return createReq.ID, nil
}

func (sb *sandboxBuilder) runBuild(rec *sandboxBuildRecord, execReq sandboxExecRequest) {
	defer close(rec.finished)
	defer sb.cleanupSandbox(rec.sandboxID)

	runTimeout := time.Duration(execReq.TimeoutSecs+30) * time.Second
	execCtx, cancel := context.WithTimeout(context.Background(), runTimeout)
	defer cancel()

	token, err := sb.tokenFn(execCtx)
	if err != nil {
		sb.finish(rec, false, "sandbox auth: "+err.Error(), "")
		return
	}
	raw, err := sb.doJSON(execCtx, http.MethodPost, "/v1/sandbox/"+rec.sandboxID+"/exec", token, execReq)
	if err != nil {
		sb.finish(rec, false, err.Error(), "")
		return
	}

	var resp sandboxExecResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		sb.finish(rec, false, "decode sandbox exec response: "+err.Error(), "")
		return
	}
	if !resp.OK {
		msg := strings.TrimSpace(resp.Error)
		if msg == "" {
			msg = "sandbox exec returned ok=false"
		}
		sb.finish(rec, false, msg, "")
		return
	}

	var res sandboxExecResult
	_ = json.Unmarshal(resp.Result, &res)
	logs := combineSandboxLogs(res.Stdout, res.Stderr)

	exitCode := 0
	switch {
	case res.ExitCode != nil:
		exitCode = *res.ExitCode
	case res.Code != nil:
		exitCode = *res.Code
	}
	if exitCode != 0 {
		reason := solveError(logs)
		if reason == "" {
			reason = fmt.Sprintf("sandbox build exited with status %d", exitCode)
		}
		sb.finish(rec, false, reason, logs)
		return
	}
	sb.finish(rec, true, "", logs)
}

func (sb *sandboxBuilder) cleanupSandbox(sandboxID string) {
	ctx, cancel := context.WithTimeout(context.Background(), sandboxDeleteTimeout)
	defer cancel()
	token, err := sb.tokenFn(ctx)
	if err != nil {
		return
	}
	_, _ = sb.doJSON(ctx, http.MethodDelete, "/v1/sandbox/"+sandboxID, token, nil)
}

func (sb *sandboxBuilder) finish(rec *sandboxBuildRecord, succeeded bool, reason, logs string) {
	digest := ""
	if succeeded && logs != "" {
		digest = parseBuildDigest(logs)
	}
	sb.mu.Lock()
	rec.done = true
	rec.succeeded = succeeded
	rec.reason = reason
	rec.logs = logs
	rec.digest = digest
	sb.mu.Unlock()
}

func combineSandboxLogs(stdout, stderr string) string {
	var b strings.Builder
	if stdout != "" {
		b.WriteString(stdout)
		if !strings.HasSuffix(stdout, "\n") && stderr != "" {
			b.WriteByte('\n')
		}
	}
	if stderr != "" {
		b.WriteString(stderr)
	}
	out := b.String()
	if len(out) > sandboxMaxLogBytes {
		out = out[len(out)-sandboxMaxLogBytes:]
	}
	return out
}

func (sb *sandboxBuilder) doJSON(ctx context.Context, method, path, token string, body any) ([]byte, error) {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, sb.endpoint+path, bodyReader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := sb.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2*sandboxMaxLogBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var er sandboxErrorResponse
		_ = json.Unmarshal(raw, &er)
		msg := strings.TrimSpace(er.Error)
		if msg == "" {
			msg = strings.TrimSpace(er.Message)
		}
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return nil, fmt.Errorf("hanzod %s %s: HTTP %d: %s", method, path, resp.StatusCode, msg)
	}
	return raw, nil
}

// Result reports completion status for a sandbox build. If not tracked in local
// memory (e.g. replica failover), it probes GET /v1/sandbox/{id} on hanzod.
func (sb *sandboxBuilder) Result(ctx context.Context, jobName string) (done, succeeded bool, err error) {
	sb.mu.RLock()
	rec := sb.byJob[jobName]
	if rec != nil {
		done, succeeded = rec.done, rec.succeeded
		sb.mu.RUnlock()
		return done, succeeded, nil
	}
	sb.mu.RUnlock()

	token, tErr := sb.tokenFn(ctx)
	if tErr != nil {
		return false, false, tErr
	}
	raw, gErr := sb.doJSON(ctx, http.MethodGet, "/v1/sandbox/"+jobName, token, nil)
	if gErr != nil {
		return false, false, gErr
	}
	var st sandboxGetResponse
	if err := json.Unmarshal(raw, &st); err != nil {
		return false, false, err
	}
	if st.Sandbox.State == "running" || st.Sandbox.State == "busy" {
		return false, false, nil
	}
	return true, false, nil
}

// Started reports whether buildID is running in an L1 KVM sandbox.
func (sb *sandboxBuilder) Started(buildID string) (waiting bool, started time.Time, ok bool) {
	sb.mu.RLock()
	rec := sb.byBuild[buildID]
	if rec == nil {
		sb.mu.RUnlock()
		return false, time.Time{}, false
	}
	started = rec.startedAt
	sb.mu.RUnlock()
	return false, started, true
}

func (sb *sandboxBuilder) Logs(jobName string) (string, bool) {
	sb.mu.RLock()
	rec := sb.byJob[jobName]
	if rec == nil || rec.logs == "" {
		sb.mu.RUnlock()
		return "", false
	}
	logs := rec.logs
	sb.mu.RUnlock()
	return logs, true
}

func (sb *sandboxBuilder) Reason(jobName string) string {
	sb.mu.RLock()
	rec := sb.byJob[jobName]
	if rec == nil {
		sb.mu.RUnlock()
		return ""
	}
	reason := rec.reason
	sb.mu.RUnlock()
	return reason
}

func (sb *sandboxBuilder) Digest(jobName string) string {
	sb.mu.RLock()
	rec := sb.byJob[jobName]
	if rec == nil {
		sb.mu.RUnlock()
		return ""
	}
	digest := rec.digest
	sb.mu.RUnlock()
	return digest
}
