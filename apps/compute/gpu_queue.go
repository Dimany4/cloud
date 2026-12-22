// gpu_queue.go — The ONE canonical GPU queue implementation (namespace "gpu",
// with rolling-upgrade compatibility folding legacy "gpu-jobs" reads/cancels).
//
// Serves /v1/gpus/queue*, /v1/gpus/run, /v1/gpus/:id/run, and backs the thin
// /v1/compute/fleet/jobs* aliases in fleet.go with zero duplication.

package compute

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/client/workflow"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/principal"
	tasks "hanzo.ai/tasks/pkg/tasks"
	"zap-proto.io/zip"
)

const (
	defaultJobTimeoutSecs = 3600
	maxJobTimeoutSecs     = 14400
	defaultJobHeartbeat   = 2 * time.Minute
	defaultJobWaitWindow  = 7 * 24 * time.Hour
	maxJobAttempts        = 10
)

// gpuQueueFilter narrows GET /v1/gpus/queue within the caller's validated tenant org.
type gpuQueueFilter struct {
	// GPU selects one GPU or device's lane: "<device_id>:<index>", "<device_id>",
	// "gpu:<device_id>", or "shared" for the any-GPU lane.
	GPU string `json:"gpu"`
	// DeviceID selects jobs targeted at or claimed by one device id ("dev_...").
	DeviceID string `json:"device_id"`
	// Status selects one lifecycle state: queued, running, stalled, completed, failed, or canceled.
	Status string `json:"status"`
}

// gpuRunReq submits a workload onto the caller org's canonical "gpu" namespace via POST /v1/gpus/run.
type gpuRunReq struct {
	// ID is an optional caller-chosen job id for idempotent submission; re-submitting
	// an existing id returns the existing job unchanged. Generated when omitted.
	ID string `json:"id,omitempty"`
	// Type is the worker handler to invoke: "research.bench", "engine.serve",
	// "studio.render", "fn.run", "hanzod.run", "research.tick", or "echo".
	// Defaults to "research.bench" when omitted. "eval.*" types are refused (422).
	Type string `json:"type,omitempty"`
	// GPU targets a specific GPU ("dev_...:0") or linked device ("dev_...").
	// Omit or pass "shared" to submit onto the org's shared "gpu" lane.
	GPU string `json:"gpu,omitempty"`
	// DeviceID optionally targets a specific linked device ("dev_...") when GPU is omitted.
	DeviceID string `json:"device_id,omitempty"`
	// Input is the handler-specific JSON payload handed verbatim to the claiming worker
	// (at most 1 MiB; defaults to {} when empty).
	Input json.RawMessage `json:"input,omitempty"`
	// Command is an optional top-level shell command string or argv array folded into
	// input.command when input.command is not already set.
	Command json.RawMessage `json:"command,omitempty"`
	// Backend is an optional top-level compute backend ("cuda", "metal", "rocm", "cpu")
	// folded into input.required_backend (uppercased) when not already set.
	Backend string `json:"backend,omitempty"`
	// MemoryGB is an optional top-level required GPU memory in GiB folded into
	// input.memory_gb as a whole-GiB ceiling integer when not already set.
	MemoryGB *float64 `json:"memory_gb,omitempty"`
	// TimeoutSeconds bounds one execution attempt in seconds (default 3600, max 14400).
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
	// Attempts is the maximum number of claim attempts before permanent failure (default 1, max 10).
	Attempts int `json:"attempts,omitempty"`
	// ReservationID authorizes this job to run on a device held under an active exclusive
	// reservation owned by the caller.
	ReservationID string `json:"reservation_id,omitempty"`
	// WhenIdleOnly refuses submission with 409 Conflict when the target device (or any
	// device on the shared lane) currently has an active exclusive reservation, and sets
	// input.when_idle_only=true for the claiming worker.
	WhenIdleOnly bool `json:"when_idle_only,omitempty"`
	// WhenIdle is an alias for when_idle_only accepted for top-level convenience and folded
	// into input.when_idle_only=true.
	WhenIdle bool `json:"when_idle,omitempty"`
}

// gpuRunByIDReq submits a workload pinned to one GPU or device via POST /v1/gpus/:id/run.
type gpuRunByIDReq struct {
	// ID is the target GPU identifier ("<device_id>:<index>") or device identifier
	// ("<device_id>"), bound from the URL path.
	ID string `json:"id"`
	// JobID is an optional caller-chosen job id for idempotent submission. Generated when omitted.
	JobID string `json:"job_id,omitempty"`
	// Type is the worker handler to invoke: "research.bench", "engine.serve",
	// "studio.render", "fn.run", "hanzod.run", "research.tick", or "echo".
	// Defaults to "research.bench" when omitted.
	Type string `json:"type,omitempty"`
	// Input is the handler-specific JSON payload handed verbatim to the claiming worker
	// (at most 1 MiB; defaults to {} when empty).
	Input json.RawMessage `json:"input,omitempty"`
	// Command is an optional top-level shell command string or argv array folded into
	// input.command when input.command is not already set.
	Command json.RawMessage `json:"command,omitempty"`
	// Backend is an optional top-level compute backend ("cuda", "metal", "rocm", "cpu")
	// folded into input.required_backend (uppercased) when not already set.
	Backend string `json:"backend,omitempty"`
	// MemoryGB is an optional top-level required GPU memory in GiB folded into
	// input.memory_gb as a whole-GiB ceiling integer when not already set.
	MemoryGB *float64 `json:"memory_gb,omitempty"`
	// TimeoutSeconds bounds one execution attempt in seconds (default 3600, max 14400).
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
	// Attempts is the maximum number of claim attempts before permanent failure (default 1, max 10).
	Attempts int `json:"attempts,omitempty"`
	// ReservationID authorizes this job to run on a device held under an active exclusive
	// reservation owned by the caller.
	ReservationID string `json:"reservation_id,omitempty"`
	// WhenIdleOnly refuses submission with 409 Conflict when the target device currently
	// has an active exclusive reservation, and sets input.when_idle_only=true for the claiming worker.
	WhenIdleOnly bool `json:"when_idle_only,omitempty"`
	// WhenIdle is an alias for when_idle_only accepted for top-level convenience and folded
	// into input.when_idle_only=true.
	WhenIdle bool `json:"when_idle,omitempty"`
}

// ---- unified GPU queue (canonical "gpu" + rolling-upgrade compat "gpu-jobs") ----

// gpuJob is one row of the org's GPU queue, normalized for the console + CLI.
// The full ComfyUI graph (activity Input) is intentionally OMITTED — the list is
// a queue view, not a render spec; `label` carries the cheap SaveImage prefix.
type gpuJob struct {
	// ID is the job's id, and the id the cancel route takes.
	ID string `json:"id"`
	// RunID identifies this execution of the job.
	RunID string `json:"runId,omitempty"`
	// Namespace is the durable engine namespace holding this job ("gpu", or legacy
	// "gpu-jobs" for in-flight jobs submitted before rollout).
	Namespace string `json:"namespace,omitempty"`
	// Type is the work being done ("research.bench", "engine.serve", "studio.render",
	// "fn.run", "hanzod.run") — what the claiming worker has to be able to execute.
	Type string `json:"type,omitempty"`
	// Status is the job's lifecycle state: queued, running, completed, failed or
	// canceled — plus "stalled" when a STARTED job's lease has elapsed.
	Status string `json:"status"`
	// GPU is the device id of the machine this job is aimed AT — the lane "gpu:<id>"
	// it was submitted on. Empty means the shared any-GPU lane.
	GPU string `json:"gpu,omitempty"`
	// GPUIndex is the zero-based physical GPU index targeted on a multi-GPU device, when pinned.
	GPUIndex *int `json:"gpu_index,omitempty"`
	// Worker is the node that actually CLAIMED the job. Empty while still waiting.
	Worker string `json:"worker,omitempty"`
	// Label is the cheap human name for the job (e.g. benchmark name or SaveImage prefix).
	Label string `json:"label,omitempty"`
	// Attempt is which try this is, counting from 1.
	Attempt int `json:"attempt,omitempty"`
	// StartTime is when a worker began executing the job, RFC 3339.
	StartTime string `json:"startTime,omitempty"`
	// CloseTime is when the job reached a terminal state, RFC 3339.
	CloseTime string `json:"closeTime,omitempty"`
	// LastHeartbeat is the claiming worker's most recent beat on this job, RFC 3339.
	LastHeartbeat string `json:"lastHeartbeat,omitempty"`
	// LeaseExpiry is when the worker's claim lapses, RFC 3339.
	LeaseExpiry string `json:"leaseExpiry,omitempty"`
	// FailureCause is the engine's reason the job failed. Empty unless it did.
	FailureCause string `json:"failureCause,omitempty"`
	// Result is the claiming worker's terminal JSON output once completed,
	// populated on single-job reads and omitted on the queue summary list.
	Result json.RawMessage `json:"result,omitempty"`
}

// gpuTarget parses the GPU device id a job targets from its taskQueue:
// "gpu:<id>" → "<id>"; the shared lane ("gpu", "gpu-jobs") or non-prefixed → "".
func gpuTarget(taskQueue string) string {
	if id, ok := strings.CutPrefix(taskQueue, gpuQueuePrefix); ok {
		return id
	}
	return ""
}

// normalizeStatus maps the engine's ACTIVITY_TASK_STATE_* enum to the console's
// lifecycle vocabulary.
func normalizeStatus(s string) string {
	switch s {
	case "ACTIVITY_TASK_STATE_SCHEDULED":
		return "queued"
	case "ACTIVITY_TASK_STATE_STARTED":
		return "running"
	case "ACTIVITY_TASK_STATE_COMPLETED":
		return "completed"
	case "ACTIVITY_TASK_STATE_FAILED":
		return "failed"
	case "ACTIVITY_TASK_STATE_CANCELED":
		return "canceled"
	}
	return strings.ToLower(strings.TrimPrefix(s, "ACTIVITY_TASK_STATE_"))
}

// renderLabel extracts the cheap human label for a job from its activity Input.
func renderLabel(input any) string {
	m, ok := input.(map[string]any)
	if !ok {
		return ""
	}
	prompt, ok := m["prompt"].(map[string]any)
	if !ok {
		if n, ok := m["name"].(string); ok {
			return strings.TrimSpace(n)
		}
		return ""
	}
	for _, n := range prompt {
		node, ok := n.(map[string]any)
		if !ok {
			continue
		}
		switch node["class_type"] {
		case "SaveImage", "SaveVideo", "SaveWEBM":
			if inp, ok := node["inputs"].(map[string]any); ok {
				if p, ok := inp["filename_prefix"].(string); ok && strings.TrimSpace(p) != "" {
					return p
				}
			}
		}
	}
	return ""
}

func extractGPUIndex(input any) *int {
	m, ok := input.(map[string]any)
	if !ok {
		return nil
	}
	raw, ok := m["gpu_index"]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case float64:
		n := int(v)
		if n >= 0 && float64(n) == v && n < maxGPUIndex {
			return &n
		}
	case int:
		if v >= 0 && v < maxGPUIndex {
			return &v
		}
	}
	return nil
}

const (
	activityPageSize = 10000
	maxActivityPages = 50
	maxTerminalJobs  = 50
	queueUnavailable = "GPU queue unavailable"
)

// An empty page may have a successor because workflow filters rows for the
// caller after paging. Only an empty cursor proves the read is complete.
func allActivitiesForOrg(ctx context.Context, org, ns string) ([]tasks.StandaloneActivity, error) {
	var out []tasks.StandaloneActivity
	seen := map[string]bool{}
	cursor := ""
	for range maxActivityPages {
		page, err := workflow.WorkflowActivities(asCaller(ctx, org),
			&client.ActivitiesIn{Namespace: ns, Cursor: cursor, Size: activityPageSize})
		if err != nil {
			return nil, err
		}
		if page == nil {
			return nil, errors.New("missing activities page")
		}
		var rows []tasks.StandaloneActivity
		if err := json.Unmarshal(page.Rows, &rows); err != nil {
			return nil, err
		}
		for i := range rows {
			if rows[i].Execution.WorkflowId == "" || rows[i].Status == "" {
				return nil, errors.New("incomplete activity")
			}
		}
		out = append(out, rows...)
		cursor = page.Next
		if cursor == "" {
			return out, nil
		}
		if seen[cursor] {
			return nil, errors.New("repeated activities cursor")
		}
		seen[cursor] = true
	}
	return nil, errors.New("activities page limit exceeded")
}

func queueDown() []sourceFailure {
	return []sourceFailure{{Source: "queue", Reason: queueUnavailable}}
}

func leaseElapsed(leaseExpiry string, now time.Time) bool {
	if leaseExpiry == "" {
		return false
	}
	exp, err := time.Parse(time.RFC3339, leaseExpiry)
	return err == nil && now.After(exp)
}

func toGPUJob(a tasks.StandaloneActivity, now time.Time) gpuJob {
	j := gpuJob{
		ID:            a.Execution.WorkflowId,
		RunID:         a.Execution.RunId,
		Type:          a.Type.Name,
		Status:        normalizeStatus(a.Status),
		GPU:           gpuTarget(a.TaskQueue),
		GPUIndex:      extractGPUIndex(a.Input),
		Worker:        a.Identity,
		Label:         renderLabel(a.Input),
		Attempt:       a.Attempt,
		StartTime:     a.StartTime,
		CloseTime:     a.CloseTime,
		LastHeartbeat: a.LastHeartbeatTime,
		LeaseExpiry:   a.LeaseExpiry,
		FailureCause:  a.FailureCause,
	}
	if j.Status == "running" && leaseElapsed(a.LeaseExpiry, now) {
		j.Status = "stalled"
	}
	return j
}

func jobRecency(j gpuJob) string {
	return max(j.CloseTime, max(j.LastHeartbeat, j.StartTime))
}

func isTerminalJob(status string) bool {
	switch status {
	case "completed", "failed", "canceled":
		return true
	}
	return false
}

// gpuJobs reads the org's ENTIRE GPU queue across canonical "gpu" and legacy
// rolling-upgrade "gpu-jobs" (deduplicated with canonical winning), ordered
// most-recent-first with every live job kept and terminal history bounded.
func (o ops) gpuJobs(ctx context.Context, org string) ([]gpuJob, error) {
	now := time.Now().UTC()
	seen := map[string]struct{}{}
	all := make([]gpuJob, 0)
	for _, ns := range []string{gpuNamespace, legacyGPUNamespace} {
		rows, err := allActivitiesForOrg(ctx, org, ns)
		if err != nil {
			o.Log.Warn(queueUnavailable, "org", org, "namespace", ns, "err", terse(err))
			return nil, err
		}
		for _, a := range rows {
			key := a.Execution.WorkflowId + "\x00" + a.Execution.RunId
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			j := toGPUJob(a, now)
			j.Namespace = ns
			all = append(all, j)
		}
	}
	return orderAndBoundJobs(all), nil
}

func orderAndBoundJobs(all []gpuJob) []gpuJob {
	sort.SliceStable(all, func(i, j int) bool { return jobRecency(all[i]) > jobRecency(all[j]) })
	out := make([]gpuJob, 0, len(all))
	terminal := 0
	for _, j := range all {
		if isTerminalJob(j.Status) {
			if terminal >= maxTerminalJobs {
				continue
			}
			terminal++
		}
		out = append(out, j)
	}
	return out
}

// filterGPUJobs narrows jobs to one GPU/device lane and/or a lifecycle status.
func filterGPUJobs(jobs []gpuJob, gpu, status string) []gpuJob {
	gpu = strings.ToLower(strings.TrimSpace(gpu))
	if node, ok := strings.CutPrefix(gpu, gpuQueuePrefix); ok && node != "" {
		gpu = node
	}
	var wantIdx *int
	if devPart, idxPart, hasColon := strings.Cut(gpu, ":"); hasColon && devPart != "" {
		if n, err := strconv.Atoi(idxPart); err == nil && n >= 0 {
			gpu = devPart
			wantIdx = &n
		}
	}
	status = strings.ToLower(strings.TrimSpace(status))
	sharedOnly := gpu == "shared" || gpu == gpuNamespace || gpu == legacyGPUNamespace
	out := make([]gpuJob, 0, len(jobs))
	for _, j := range jobs {
		switch {
		case sharedOnly:
			if j.GPU != "" || j.Worker != "" {
				continue
			}
		case gpu != "":
			if !strings.EqualFold(j.GPU, gpu) && !strings.EqualFold(j.Worker, gpu) {
				continue
			}
			if wantIdx != nil && (j.GPUIndex == nil || *j.GPUIndex != *wantIdx) {
				continue
			}
		}
		if status != "" && j.Status != status {
			continue
		}
		out = append(out, j)
	}
	return out
}

type jobCount struct{ queued, running int }

func gpuJobCounts(jobs []gpuJob) map[string]jobCount {
	out := map[string]jobCount{}
	for _, j := range jobs {
		switch j.Status {
		case "queued":
			if j.GPU != "" {
				c := out[j.GPU]
				c.queued++
				out[j.GPU] = c
			}
		case "running":
			if j.Worker != "" {
				c := out[j.Worker]
				c.running++
				out[j.Worker] = c
			}
		}
	}
	return out
}

// jobTarget reads the machine a job or reservation is aimed at: "" for the shared
// lane, else the device id.
func jobTarget(raw string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(raw))
	switch id {
	case "", "shared", gpuNamespace, legacyGPUNamespace:
		return "", nil
	}
	id = strings.TrimPrefix(id, gpuQueuePrefix)
	if !deviceRE.MatchString(id) {
		return "", zip.ErrBadRequest("invalid gpu: a machine is named by its device id (dev_…), or shared")
	}
	return id, nil
}

// parseGPUTarget parses a /v1/gpus run target: empty/"shared"/"gpu"/"gpu-jobs"
// selects the shared org lane; "<device_id>" targets that device; "<device_id>:<index>"
// targets a specific physical GPU ordinal on that device.
func parseGPUTarget(raw string, allowShared bool) (deviceID string, gpuIdx *int, err error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "shared", "any", gpuNamespace, legacyGPUNamespace:
		if !allowShared {
			return "", nil, zip.ErrBadRequest("invalid gpu id: pass <device_id>:<index> or <device_id>")
		}
		return "", nil, nil
	}
	s = strings.TrimPrefix(s, gpuQueuePrefix)
	if devPart, idxPart, hasColon := strings.Cut(s, ":"); hasColon {
		if !deviceRE.MatchString(devPart) {
			return "", nil, zip.ErrBadRequest("invalid gpu: a machine is named by its device id (dev_…), or shared")
		}
		n, convErr := strconv.Atoi(idxPart)
		if convErr != nil || n < 0 || n >= maxGPUIndex {
			return "", nil, zip.ErrBadRequest("invalid gpu index: must be an integer between 0 and 63")
		}
		return devPart, &n, nil
	}
	if !deviceRE.MatchString(s) {
		return "", nil, zip.ErrBadRequest("invalid gpu: a machine is named by its device id (dev_…), or shared")
	}
	return s, nil, nil
}

func mintFleetJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "job-" + hex.EncodeToString(b[:])
}

func shellQuoteArg(s string) string {
	if s != "" {
		safe := true
		for i := range len(s) {
			b := s[i]
			if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') ||
				strings.IndexByte("/._-+:=,@%", b) >= 0) {
				safe = false
				break
			}
		}
		if safe {
			return s
		}
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// normalizeCommandValue decodes either a shell command string or an argv string array
// into the single shell command string expected by hanzod's tasks_worker (claim.rs).
func normalizeCommandValue(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", nil
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err == nil {
		return strings.TrimSpace(str), nil
	}
	var argv []string
	if err := json.Unmarshal(trimmed, &argv); err == nil {
		if len(argv) == 0 {
			return "", nil
		}
		if len(argv) == 1 {
			return strings.TrimSpace(argv[0]), nil
		}
		if strings.TrimSpace(argv[0]) == "" {
			return "", nil
		}
		quoted := make([]string, len(argv))
		for i, arg := range argv {
			quoted[i] = shellQuoteArg(arg)
		}
		return strings.Join(quoted, " "), nil
	}
	return "", zip.ErrBadRequest("command must be a string or array of strings")
}

func isRawNullOrEmpty(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) == 0 || bytes.Equal(t, []byte("null"))
}

// prepareGPUJobInput validates and normalizes the activity input handed to hanzod's
// tasks_worker on namespace "gpu":
//   - preserves every canonical field inside input verbatim;
//   - folds top-level convenience fields (command, backend, memory_gb, when_idle_only/when_idle)
//     into input when not already set in input;
//   - normalizes command to a string, required_backend to uppercase, memory_gb to a positive
//     whole-GiB ceiling integer (hanzod decodes via Value::as_u64), and when_idle_only to bool;
//   - fails closed (422) when hanzod.run or research.bench carries neither command nor script.
func prepareGPUJobInput(jobType string, in *jobSubmit, gpuIdx *int) (json.RawMessage, bool, error) {
	rawInput := bytes.TrimSpace(in.Input)
	if len(rawInput) == 0 {
		rawInput = []byte("{}")
	}
	if !json.Valid(rawInput) {
		return nil, false, zip.ErrBadRequest("input must be valid JSON")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawInput, &obj); err != nil {
		return nil, false, zip.ErrBadRequest("input must be a JSON object")
	}
	if obj == nil {
		obj = map[string]json.RawMessage{}
	}

	// 1. Command / script normalization + top-level command folding.
	var cmd string
	if rawCmd, ok := obj["command"]; ok && !isRawNullOrEmpty(rawCmd) {
		var err error
		cmd, err = normalizeCommandValue(rawCmd)
		if err != nil {
			return nil, false, err
		}
	}
	if cmd == "" && !isRawNullOrEmpty(in.Command) {
		var err error
		cmd, err = normalizeCommandValue(in.Command)
		if err != nil {
			return nil, false, err
		}
	}
	if cmd != "" {
		b, err := json.Marshal(cmd)
		if err != nil {
			return nil, false, err
		}
		obj["command"] = b
	} else {
		delete(obj, "command")
	}

	var script string
	if rawScript, ok := obj["script"]; ok && !isRawNullOrEmpty(rawScript) {
		if err := json.Unmarshal(rawScript, &script); err != nil {
			return nil, false, zip.ErrBadRequest("input.script must be a string")
		}
		script = strings.TrimSpace(script)
	}

	if (jobType == "hanzod.run" || jobType == "research.bench") && cmd == "" && script == "" {
		return nil, false, zip.Errorf(http.StatusUnprocessableEntity,
			"%s requires a non-empty command (in input.command or top-level command)", jobType)
	}

	// 2. required_backend validation & top-level backend folding (hanzod expects uppercase).
	if rawBackend, ok := obj["required_backend"]; ok && !isRawNullOrEmpty(rawBackend) {
		var b string
		if err := json.Unmarshal(rawBackend, &b); err != nil {
			return nil, false, zip.ErrBadRequest("input.required_backend must be a string")
		}
		b = strings.ToUpper(strings.TrimSpace(b))
		if b != "" {
			enc, err := json.Marshal(b)
			if err != nil {
				return nil, false, err
			}
			obj["required_backend"] = enc
		} else {
			delete(obj, "required_backend")
		}
	} else if b := strings.ToUpper(strings.TrimSpace(in.Backend)); b != "" {
		enc, err := json.Marshal(b)
		if err != nil {
			return nil, false, err
		}
		obj["required_backend"] = enc
	}

	// 3. memory_gb validation & top-level folding (hanzod reads whole GiB via Value::as_u64).
	if rawMem, ok := obj["memory_gb"]; ok && !isRawNullOrEmpty(rawMem) {
		var gb float64
		if err := json.Unmarshal(rawMem, &gb); err != nil || math.IsNaN(gb) || math.IsInf(gb, 0) || gb <= 0 {
			return nil, false, zip.ErrBadRequest("input.memory_gb must be a positive number")
		}
		obj["memory_gb"] = json.RawMessage(strconv.FormatInt(int64(math.Ceil(gb)), 10))
	} else if in.MemoryGB != nil {
		gb := *in.MemoryGB
		if math.IsNaN(gb) || math.IsInf(gb, 0) || gb <= 0 {
			return nil, false, zip.ErrBadRequest("memory_gb must be a positive number")
		}
		obj["memory_gb"] = json.RawMessage(strconv.FormatInt(int64(math.Ceil(gb)), 10))
	}

	// 4. when_idle_only validation & top-level when_idle_only/when_idle folding.
	whenIdleOnly := in.WhenIdleOnly || in.WhenIdle
	if rawIdle, ok := obj["when_idle_only"]; ok && !isRawNullOrEmpty(rawIdle) {
		var v bool
		if err := json.Unmarshal(rawIdle, &v); err != nil {
			return nil, false, zip.ErrBadRequest("input.when_idle_only must be a boolean")
		}
		if v {
			whenIdleOnly = true
		}
	}
	if rawIdleAlias, ok := obj["when_idle"]; ok && !isRawNullOrEmpty(rawIdleAlias) {
		var v bool
		if err := json.Unmarshal(rawIdleAlias, &v); err != nil {
			return nil, false, zip.ErrBadRequest("input.when_idle must be a boolean")
		}
		if v {
			whenIdleOnly = true
		}
	}
	if whenIdleOnly {
		obj["when_idle_only"] = json.RawMessage("true")
	}

	// 5. Attach pinned GPU ordinal if targeting <device_id>:<index>.
	if gpuIdx != nil {
		if _, exists := obj["gpu_index"]; !exists {
			obj["gpu_index"] = json.RawMessage(strconv.Itoa(*gpuIdx))
		}
	}

	out, err := json.Marshal(obj)
	if err != nil {
		return nil, false, err
	}
	return out, whenIdleOnly, nil
}

func isEvalJob(jobType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(jobType)), evalJobPrefix)
}

func isNotFoundErr(err error) bool {
	if he, ok := errors.AsType[*zip.HTTPError](err); ok && he.Status == http.StatusNotFound {
		return true
	}
	return false
}

// ---- /v1/gpus queue + run handlers (and single shared implementation) ----

// listGPUQueue returns the caller org's unified GPU queue across canonical "gpu"
// and legacy rolling-upgrade "gpu-jobs", filterable by ?gpu=, ?device_id=, and ?status=.
// Returns 503 if either namespace cannot be read in full.
//
// Response: {"jobs":[{"id":"job-1","runId":"job-1","namespace":"gpu","type":"research.bench","status":"queued","gpu":"dev_0123456789abcdef0123456789abcdef"}]}
func (o ops) listGPUQueue(ctx context.Context, in *gpuQueueFilter) (*jobList, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	gpuSel, statusSel := "", ""
	if in != nil {
		gpuSel = cmp.Or(strings.TrimSpace(in.GPU), strings.TrimSpace(in.DeviceID))
		statusSel = in.Status
	}
	jobs, err := o.gpuJobs(ctx, org)
	if err != nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, queueUnavailable)
	}
	jobs = filterGPUJobs(jobs, gpuSel, statusSel)
	if in != nil && strings.TrimSpace(in.GPU) != "" && strings.TrimSpace(in.DeviceID) != "" {
		jobs = filterGPUJobs(jobs, in.DeviceID, "")
	}
	return &jobList{Jobs: jobs}, nil
}

// getGPUQueueJob returns one job from the caller org's GPU queue by id, checking
// canonical "gpu" first and falling back to legacy "gpu-jobs" during rolling upgrades.
//
// Response: {"id":"job-1","runId":"job-1","namespace":"gpu","type":"research.bench","status":"completed","gpu":"dev_0123456789abcdef0123456789abcdef","worker":"dgx","attempt":1}
func (o ops) getGPUQueueJob(ctx context.Context, in *jobRef) (*gpuJob, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.getJob(ctx, org, in.ID)
}

// runGPU submits a workload onto the caller org's canonical "gpu" namespace,
// targeting either a specific GPU/device or the shared org "gpu" lane. Uses the
// workflow plane's IAM-vouched HMAC seal and org-member admission.
//
// Example: {"type":"hanzod.run","input":{"command":"nvidia-smi","required_backend":"CUDA","memory_gb":8,"when_idle_only":true}}
// Response: {"id":"job-1","runId":"job-1","type":"hanzod.run","status":"queued"}
func (o ops) runGPU(ctx context.Context, in *gpuRunReq) (*jobSubmitted, error) {
	c, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	target := cmp.Or(strings.TrimSpace(in.GPU), strings.TrimSpace(in.DeviceID))
	return o.enqueueGPUJob(ctx, c, org, &jobSubmit{
		ID:             in.ID,
		Type:           in.Type,
		GPU:            target,
		Input:          in.Input,
		Command:        in.Command,
		Backend:        in.Backend,
		MemoryGB:       in.MemoryGB,
		TimeoutSeconds: in.TimeoutSeconds,
		Attempts:       in.Attempts,
		ReservationID:  in.ReservationID,
		WhenIdleOnly:   in.WhenIdleOnly,
		WhenIdle:       in.WhenIdle,
	}, true)
}

// runGPUByID submits a workload pinned to one GPU ("<device_id>:<index>") or
// device ("<device_id>") onto the caller org's canonical "gpu" namespace.
//
// Example: {"type":"engine.serve","input":{"model":"zen-4"}}
// Response: {"id":"job-1","runId":"job-1","type":"engine.serve","status":"queued","gpu":"dev_0123456789abcdef0123456789abcdef"}
func (o ops) runGPUByID(ctx context.Context, in *gpuRunByIDReq) (*jobSubmitted, error) {
	c, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.enqueueGPUJob(ctx, c, org, &jobSubmit{
		ID:             in.JobID,
		Type:           in.Type,
		GPU:            in.ID,
		Input:          in.Input,
		Command:        in.Command,
		Backend:        in.Backend,
		MemoryGB:       in.MemoryGB,
		TimeoutSeconds: in.TimeoutSeconds,
		Attempts:       in.Attempts,
		ReservationID:  in.ReservationID,
		WhenIdleOnly:   in.WhenIdleOnly,
		WhenIdle:       in.WhenIdle,
	}, false)
}

// cancelGPUQueueJob cancels a queued or running job on the caller org's GPU queue,
// checking canonical "gpu" first and falling back to legacy "gpu-jobs" on 404.
//
// Response: {"canceled":"job-1","run":"job-1"}
func (o ops) cancelGPUQueueJob(ctx context.Context, in *jobCancel) (*jobCanceled, error) {
	_, org, err := scope(ctx)
	if err != nil {
		return nil, err
	}
	return o.cancelJob(ctx, org, in.ID, in.Run, in.Reason)
}

func (o ops) enqueueGPUJob(ctx context.Context, c *zip.Ctx, org string, in *jobSubmit, allowShared bool) (*jobSubmitted, error) {
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = mintFleetJobID()
	} else if !fleetJobRE.MatchString(id) {
		return nil, zip.ErrBadRequest("invalid job id")
	}
	jobType := cmp.Or(strings.TrimSpace(in.Type), "research.bench")
	if isEvalJob(jobType) {
		return nil, zip.Errorf(http.StatusUnprocessableEntity, "%s jobs are made by the eval service for a run of POST /v1/eval/runs; a caller does not submit them", jobType)
	}
	target, gpuIdx, err := parseGPUTarget(in.GPU, allowShared)
	if err != nil {
		return nil, err
	}
	queue := gpuNamespace
	if target != "" {
		queue = gpuQueuePrefix + target
		if _, err = deviceOf(ctx, org, target); err != nil {
			return nil, err
		}
	}
	rawInput, whenIdleOnly, err := prepareGPUJobInput(jobType, in, gpuIdx)
	if err != nil {
		return nil, err
	}
	timeoutSecs := in.TimeoutSeconds
	if timeoutSecs <= 0 {
		timeoutSecs = defaultJobTimeoutSecs
	}
	if timeoutSecs > maxJobTimeoutSecs {
		timeoutSecs = maxJobTimeoutSecs
	}
	attempts := in.Attempts
	if attempts <= 0 {
		attempts = 1
	}
	if attempts > maxJobAttempts {
		attempts = maxJobAttempts
	}
	if o.State.reservations != nil {
		st, err := o.reservationsFor(org)
		if err != nil {
			return nil, err
		}
		resID, whenIdle := fleetJobLeaseHints(in, rawInput)
		whenIdle = whenIdle || whenIdleOnly
		callerUser, _ := reservationHolder(c)
		if err := st.checkJobAdmission(ctx, target, resID, callerUser, principal.Super(c), whenIdle, o.now()); err != nil {
			var conflict *ReservationConflictError
			if errors.As(err, &conflict) {
				c.SetHeader("Retry-After", strconv.Itoa(conflict.RetryAfterSeconds))
				return nil, conflict.HTTPError()
			}
			return nil, err
		}
	}
	act, err := workflow.WorkflowEnqueue(asCaller(ctx, org), &client.EnqueueIn{
		Namespace: gpuNamespace,
		ID:        id,
		Type:      jobType,
		Queue:     queue,
		Input:     rawInput,
		Attempts:  attempts,
		Heartbeat: defaultJobHeartbeat.String(),
		Start:     defaultJobWaitWindow.String(),
		Close:     (time.Duration(timeoutSecs) * time.Second).String(),
	})
	if err != nil {
		if errors.Is(err, cloud.ErrNoPeer) {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "tasks engine not ready")
		}
		if he, ok := errors.AsType[*zip.HTTPError](err); ok {
			return nil, he
		}
		return nil, zip.Errorf(http.StatusBadGateway, "enqueue: %v", err)
	}
	runID := id
	status := "queued"
	if act != nil && len(act.Row) > 0 {
		var row tasks.StandaloneActivity
		if json.Unmarshal(act.Row, &row) == nil {
			if row.TaskQueue != "" {
				target = gpuTarget(row.TaskQueue)
			}
			if row.Type.Name != "" {
				jobType = row.Type.Name
			}
			if row.Execution.RunId != "" {
				runID = row.Execution.RunId
			}
			if row.Status != "" {
				status = normalizeStatus(row.Status)
			}
		}
	}
	return &jobSubmitted{
		ID:     id,
		RunID:  runID,
		Type:   jobType,
		Status: status,
		GPU:    target,
	}, nil
}

func (o ops) getJob(ctx context.Context, org, rawID string) (*gpuJob, error) {
	id := strings.TrimSpace(rawID)
	if id == "" {
		return nil, zip.ErrBadRequest("job id required")
	}
	ns := gpuNamespace
	act, err := workflow.WorkflowActivity(asCaller(ctx, org), &client.ActivityIn{
		Namespace: ns,
		ID:        id,
	})
	if isNotFoundErr(err) {
		ns = legacyGPUNamespace
		act, err = workflow.WorkflowActivity(asCaller(ctx, org), &client.ActivityIn{
			Namespace: ns,
			ID:        id,
		})
	}
	if err != nil {
		if errors.Is(err, cloud.ErrNoPeer) {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "tasks engine not ready")
		}
		if he, ok := errors.AsType[*zip.HTTPError](err); ok {
			return nil, he
		}
		return nil, zip.Errorf(http.StatusBadGateway, "describe job: %v", err)
	}
	if act == nil || len(act.Row) == 0 {
		return nil, zip.ErrNotFound("job not found")
	}
	var row tasks.StandaloneActivity
	if err := json.Unmarshal(act.Row, &row); err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "decode job: %v", err)
	}
	j := toGPUJob(row, time.Now().UTC())
	j.Namespace = ns
	if row.Result != nil && !isEvalJob(row.Type.Name) {
		if b, err := json.Marshal(row.Result); err == nil && string(b) != "null" {
			j.Result = b
		}
	}
	return &j, nil
}

func (o ops) cancelJob(ctx context.Context, org, rawID, rawRun, rawReason string) (*jobCanceled, error) {
	id := strings.TrimSpace(rawID)
	if id == "" {
		return nil, zip.ErrBadRequest("job id required")
	}
	run := cmp.Or(strings.TrimSpace(rawRun), id)
	reason := cmp.Or(strings.TrimSpace(rawReason), "canceled from console")
	_, err := workflow.WorkflowCancel(asCaller(ctx, org), &client.CancelIn{
		Namespace: gpuNamespace, ID: id, Run: run, Reason: reason,
	})
	if isNotFoundErr(err) {
		_, err = workflow.WorkflowCancel(asCaller(ctx, org), &client.CancelIn{
			Namespace: legacyGPUNamespace, ID: id, Run: run, Reason: reason,
		})
	}
	if err != nil {
		if errors.Is(err, cloud.ErrNoPeer) {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "tasks engine not ready")
		}
		if he, ok := errors.AsType[*zip.HTTPError](err); ok {
			return nil, he
		}
		return nil, zip.Errorf(http.StatusBadGateway, "cancel: %v", err)
	}
	return &jobCanceled{Canceled: id, Run: run}, nil
}
