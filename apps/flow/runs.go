package flow

// runs.go — unified flat, typed, algebraic execution surface on /v1/flow/runs
// (canonical /v1/flows/runs, aliased from /v1/flow/runs via manifest/number.go).
//
// Rich Hickey / Haskell Curry design (3 orthogonal nouns, ONE way to do everything):
//   - /v1/devices              — link, list, revoke machines (immutable dev_... identity)
//   - /v1/compute              — machines, GPUs, clusters, exclusive /v1/compute/reservations
//   - /v1/flow (/v1/flows)     — saved flow definitions; /v1/flow/runs = ALL executions
//     (both synchronous saved DAG runs AND durable async device/fleet runs).
//
// Every async run delegates over the internal ZAP plane to the ONE shared durable
// hanzoai/tasks engine (workflow), the ONE device registry (devices), and the ONE
// reservation gate (compute) — zero duplicate queues, zero new stores, zero
// Temporal namespace/activity plumbing exposed to callers.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/client"
	computepeer "hanzo.ai/cloud/client/compute"
	devicespeer "hanzo.ai/cloud/client/devices"
	workflowpeer "hanzo.ai/cloud/client/workflow"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/mint"
	"hanzo.ai/cloud/sdk/principal"
	tasks "hanzo.ai/tasks/pkg/tasks"
	"zap-proto.io/zip"
)

// flowRunInput carries either a JSON string (for saved flow DAG trigger input) or
// any JSON object/value (for async device run payloads) without losing exact bytes.
type flowRunInput json.RawMessage

func flowRunInputString(s string) flowRunInput {
	if s == "" {
		return nil
	}
	b, _ := json.Marshal(s)
	return flowRunInput(b)
}

func (v *flowRunInput) UnmarshalJSON(b []byte) error {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*v = nil
		return nil
	}
	cp := make([]byte, len(trimmed))
	copy(cp, trimmed)
	*v = cp
	return nil
}

func (v flowRunInput) MarshalJSON() ([]byte, error) {
	trimmed := bytes.TrimSpace(v)
	if len(trimmed) == 0 {
		return []byte(`""`), nil
	}
	return trimmed, nil
}

// String unwraps a JSON string verbatim (preserving DAG trigger & approval digest
// compatibility) or returns compact JSON text for structured values.
func (v flowRunInput) String() string {
	trimmed := bytes.TrimSpace(v)
	if len(trimmed) == 0 {
		return ""
	}
	var s string
	if trimmed[0] == '"' && json.Unmarshal(trimmed, &s) == nil {
		return s
	}
	return string(trimmed)
}

// RawJSON returns valid JSON bytes for async device execution (defaults to {}).
func (v flowRunInput) RawJSON() json.RawMessage {
	trimmed := bytes.TrimSpace(v)
	if len(trimmed) == 0 {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(trimmed)
}

const (
	flowRunsNamespace      = "gpu-jobs"
	flowRunGPUQueuePrefix  = "gpu:"
	flowRunQueuePrefix     = "queue:"
	flowRunDefaultType     = "research.bench"
	flowRunEvalPrefix      = "eval."
	flowRunDefaultTimeout  = 3600
	flowRunMaxTimeout      = 14400
	flowRunDefaultAttempts = 1
	flowRunMaxAttempts     = 10
	flowRunDefaultLimit    = 100
	flowRunMaxLimit        = 500
	flowRunMaxScanPages    = 10
	flowRunHeartbeat       = 2 * time.Minute
	flowRunWaitWindow      = 7 * 24 * time.Hour
)

var (
	flowRunIDRE  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	flowDeviceRE = regexp.MustCompile(`^(?:dev|src)_[0-9a-f]{32}$`)
)

// FlowRunStatus is the closed lifecycle state of a durable flow run.
type FlowRunStatus string

const (
	// FlowRunQueued means the run is waiting in the durable queue for a worker.
	FlowRunQueued FlowRunStatus = "queued"
	// FlowRunRunning means a worker holds an active lease and is executing the run.
	FlowRunRunning FlowRunStatus = "running"
	// FlowRunStalled means the claiming worker's lease expired before heartbeat or completion.
	FlowRunStalled FlowRunStatus = "stalled"
	// FlowRunCompleted means the run finished cleanly with an optional JSON result.
	FlowRunCompleted FlowRunStatus = "completed"
	// FlowRunFailed means the run exhausted its attempts or terminated with an error.
	FlowRunFailed FlowRunStatus = "failed"
	// FlowRunCanceled means the run was canceled before completion.
	FlowRunCanceled FlowRunStatus = "canceled"
)

func isAsyncFlowRunRequest(in *flowRun) bool {
	if in == nil {
		return false
	}
	return strings.TrimSpace(in.Type) != "" ||
		strings.TrimSpace(in.Target) != "" ||
		strings.TrimSpace(in.ID) != "" ||
		in.Priority != 0 ||
		in.TimeoutSeconds != 0 ||
		in.MaxAttempts != 0 ||
		strings.TrimSpace(in.ReservationID) != "" ||
		in.WhenIdleOnly
}

// parseFlowRunStatus validates a caller-supplied status filter against the closed set.
func parseFlowRunStatus(raw string) (FlowRunStatus, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "", nil
	}
	switch FlowRunStatus(s) {
	case FlowRunQueued, FlowRunRunning, FlowRunStalled, FlowRunCompleted, FlowRunFailed, FlowRunCanceled:
		return FlowRunStatus(s), nil
	default:
		return "", zip.ErrBadRequest(fmt.Sprintf("invalid status %q: must be queued, running, stalled, completed, failed, or canceled", raw))
	}
}

// normalizeFlowRunStatus maps the durable engine's activity state into the closed
// FlowRunStatus vocabulary.
func normalizeFlowRunStatus(raw string, leaseExpiry string, now time.Time) FlowRunStatus {
	s := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(raw), "ACTIVITY_TASK_STATE_"))
	switch s {
	case "scheduled", "pending", "queued", "":
		return FlowRunQueued
	case "started", "running":
		if leaseExpiry != "" {
			if exp, err := time.Parse(time.RFC3339Nano, leaseExpiry); err == nil && now.After(exp) {
				return FlowRunStalled
			}
		}
		return FlowRunRunning
	case "completed":
		return FlowRunCompleted
	case "failed", "timed_out", "terminated":
		return FlowRunFailed
	case "canceled", "cancelled":
		return FlowRunCanceled
	default:
		return FlowRunFailed
	}
}

func isFlowRunTerminal(st FlowRunStatus) bool {
	return st == FlowRunCompleted || st == FlowRunFailed || st == FlowRunCanceled
}

// parseFlowRunTarget validates the target device: empty / "any" / "shared" selects
// the org's shared lane, and any specific target MUST be a registry-minted device id
// (dev_... or src_...), never a mutable hostname.
func parseFlowRunTarget(raw string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(raw))
	switch id {
	case "", "any", "shared", flowRunsNamespace:
		return "", nil
	}
	id = strings.TrimPrefix(id, flowRunGPUQueuePrefix)
	id = strings.TrimPrefix(id, "device:")
	if !flowDeviceRE.MatchString(id) {
		return "", zip.ErrBadRequest("invalid target: pass a linked device id (dev_…) from GET /v1/devices, or omit for any device")
	}
	return id, nil
}

// parseFlowRunPriority validates an optional priority tier (0 = default, 1 = highest .. 4 = lowest).
func parseFlowRunPriority(p int) (int, error) {
	if p < 0 || p > 4 {
		return 0, zip.ErrBadRequest("priority must be between 1 and 4 (or 0 for default)")
	}
	return p, nil
}

// flowRunTaskQueue derives the deterministic durable engine queue name from a
// validated (target, priority) pair.
func flowRunTaskQueue(target string, priority int) string {
	if priority >= 1 && priority <= 4 {
		if target == "" {
			return fmt.Sprintf("%sany.p%d", flowRunQueuePrefix, priority)
		}
		return fmt.Sprintf("%s%s.p%d", flowRunQueuePrefix, target, priority)
	}
	if target != "" {
		return flowRunGPUQueuePrefix + target
	}
	return flowRunsNamespace
}

// extractRunTargetAndPriority parses a durable engine task queue back into (target, priority).
func extractRunTargetAndPriority(taskQueue string) (target string, priority int) {
	q := strings.ToLower(strings.TrimSpace(taskQueue))
	if q == "" || q == flowRunsNamespace {
		return "", 0
	}
	if strings.HasPrefix(q, flowRunGPUQueuePrefix) {
		rest := strings.TrimPrefix(q, flowRunGPUQueuePrefix)
		rest, _, _ = strings.Cut(rest, ".")
		return rest, 0
	}
	if strings.HasPrefix(q, "hanzod:") {
		rest := strings.TrimPrefix(q, "hanzod:")
		rest, _, _ = strings.Cut(rest, ".")
		return rest, 0
	}
	if strings.HasPrefix(q, flowRunQueuePrefix) {
		rest := strings.TrimPrefix(q, flowRunQueuePrefix)
		head, tail, hasDot := strings.Cut(rest, ".")
		if hasDot && len(tail) == 2 && tail[0] == 'p' && tail[1] >= '1' && tail[1] <= '4' {
			priority = int(tail[1] - '0')
		}
		if head == "any" {
			return "", priority
		}
		return head, priority
	}
	return "", 0
}

func isFlowEvalType(runType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(runType)), flowRunEvalPrefix)
}

// ── Seam hooks (swapped in unit tests; production uses ZAP peers) ───────────

var (
	flowRunVerifyDevice = func(ctx context.Context, org, deviceID string) error {
		out, err := devicespeer.DevicesHosts(flowAsCaller(ctx, org), &client.HostIn{ID: deviceID})
		if err != nil {
			if errors.Is(err, cloud.ErrNoPeer) {
				return zip.Errorf(http.StatusServiceUnavailable, "device registry unavailable")
			}
			return zip.Errorf(http.StatusServiceUnavailable, "device registry: %v", err)
		}
		if out == nil || len(out.Devices) != 1 {
			return zip.ErrBadRequest("no active device of this org matches target " + deviceID)
		}
		return nil
	}

	flowRunCheckReservation = func(ctx context.Context, org string, in *client.FleetReservationCheckIn) (*client.FleetReservationCheckOut, error) {
		return computepeer.ComputeReservationCheck(flowAsCaller(ctx, org), in)
	}

	flowRunEnqueue = func(ctx context.Context, org string, in *client.EnqueueIn) (*client.Activity, error) {
		return workflowpeer.WorkflowEnqueue(flowAsCaller(ctx, org), in)
	}

	flowRunListActivities = func(ctx context.Context, org string, in *client.ActivitiesIn) (*client.Activities, error) {
		return workflowpeer.WorkflowActivities(flowAsCaller(ctx, org), in)
	}

	flowRunGetActivity = func(ctx context.Context, org string, in *client.ActivityIn) (*client.Activity, error) {
		return workflowpeer.WorkflowActivity(flowAsCaller(ctx, org), in)
	}

	flowRunCancelActivity = func(ctx context.Context, org string, in *client.CancelIn) error {
		_, err := workflowpeer.WorkflowCancel(flowAsCaller(ctx, org), in)
		return err
	}

	flowRunNow = func() time.Time { return time.Now().UTC() }
)

func flowAsCaller(ctx context.Context, org string) context.Context {
	if c, ok := cloud.Request(ctx); ok {
		return cloud.As(c, org)
	}
	return cloud.For(ctx, org)
}

// ── Wire shapes (every field carries its own doc comment for zipdoc/OpenAPI) ─

// flowRunRef addresses one durable run by its URL path id.
type flowRunRef struct {
	// ID is the run identifier, bound from the URL path.
	ID string `json:"id"`
}

// flowRunCancelIn requests cancellation of a queued or running durable run.
type flowRunCancelIn struct {
	// ID is the run identifier, bound from the URL path.
	ID string `json:"id"`
	// Run optionally names a specific execution run id; defaults to ID when omitted.
	Run string `json:"run,omitempty"`
	// Reason optionally records why the run was canceled.
	Reason string `json:"reason,omitempty"`
}

// flowRunView is the canonical, flat view of one queued, running, or completed async execution.
type flowRunView struct {
	// ID is the unique run identifier within the caller's org.
	ID string `json:"id"`
	// RunID identifies this durable execution in the shared engine.
	RunID string `json:"run_id"`
	// Type is the worker handler executed for this run.
	Type string `json:"type"`
	// Status is the closed lifecycle state: queued, running, stalled, completed, failed, or canceled.
	Status FlowRunStatus `json:"status"`
	// Target is the pinned linked device id (dev_...) when targeted, or omitted when eligible for any org device.
	Target string `json:"target,omitempty"`
	// Priority is the explicit priority tier (1..4) when scheduled on a priority lane, or omitted for the default lane.
	Priority int `json:"priority,omitempty"`
	// Worker is the identity of the worker that claimed or executed the run, once claimed.
	Worker string `json:"worker,omitempty"`
	// Attempt is the 1-based execution attempt count.
	Attempt int `json:"attempt"`
	// CreatedAt is the RFC3339 UTC timestamp when the run was enqueued.
	CreatedAt string `json:"created_at,omitempty"`
	// CompletedAt is the RFC3339 UTC timestamp when the run reached a terminal state.
	CompletedAt string `json:"completed_at,omitempty"`
	// FailureCause holds the error message when Status is failed.
	FailureCause string `json:"failure_cause,omitempty"`
	// Result holds the handler's JSON output once completed (omitted for sealed eval.* runs).
	Result json.RawMessage `json:"result,omitempty"`
}

// flowRunCanceled confirms cancellation of a durable run.
type flowRunCanceled struct {
	// ID is the canceled run identifier.
	ID string `json:"id"`
	// RunID is the execution run identifier that was canceled.
	RunID string `json:"run_id"`
	// Status is always "canceled".
	Status FlowRunStatus `json:"status"`
}

// ── Conversion & error helpers ──────────────────────────────────────────────

func activityToFlowRunView(row tasks.StandaloneActivity, now time.Time, includeResult bool) flowRunView {
	target, priority := extractRunTargetAndPriority(row.TaskQueue)
	r := flowRunView{
		ID:           row.Execution.WorkflowId,
		RunID:        cmp.Or(row.Execution.RunId, row.Execution.WorkflowId),
		Type:         row.Type.Name,
		Status:       normalizeFlowRunStatus(row.Status, row.LeaseExpiry, now),
		Target:       target,
		Priority:     priority,
		Worker:       row.Identity,
		Attempt:      row.Attempt,
		CreatedAt:    row.StartTime,
		CompletedAt:  row.CloseTime,
		FailureCause: row.FailureCause,
	}
	if includeResult && row.Result != nil && !isFlowEvalType(row.Type.Name) {
		if b, err := json.Marshal(row.Result); err == nil && string(b) != "null" {
			r.Result = b
		}
	}
	return r
}

func flowRunRecency(r flowRunView) int64 {
	for _, ts := range []string{r.CompletedAt, r.CreatedAt} {
		if ts == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			return t.UnixNano()
		}
	}
	return 0
}

func mapFlowPeerErr(verb string, err error) error {
	if errors.Is(err, cloud.ErrNoPeer) {
		return zip.Errorf(http.StatusServiceUnavailable, "durable work engine not ready")
	}
	if he, ok := errors.AsType[*zip.HTTPError](err); ok {
		return he
	}
	return zip.Errorf(http.StatusBadGateway, "%s: %v", verb, err)
}

func flowRunReservationHints(in *flowRun, rawInput []byte) (resID string, whenIdle bool) {
	resID = strings.TrimSpace(in.ReservationID)
	whenIdle = in.WhenIdleOnly
	if resID == "" || !whenIdle {
		var embedded struct {
			ReservationID string `json:"reservation_id"`
			WhenIdleOnly  bool   `json:"when_idle_only"`
		}
		if json.Unmarshal(rawInput, &embedded) == nil {
			if resID == "" {
				resID = strings.TrimSpace(embedded.ReservationID)
			}
			whenIdle = whenIdle || embedded.WhenIdleOnly
		}
	}
	return resID, whenIdle
}

// ── Async Run Implementation (invoked by POST/GET /v1/flow/runs + /:id) ─────

func (o ops) enqueueAsyncRun(ctx context.Context, in *flowRun) (*flowResult, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = mint.ID("run")
	} else if !flowRunIDRE.MatchString(id) {
		return nil, zip.ErrBadRequest("invalid run id: use 1-128 characters [A-Za-z0-9._:-] starting with alphanumeric")
	}
	runType := cmp.Or(strings.TrimSpace(in.Type), flowRunDefaultType)
	if isFlowEvalType(runType) {
		return nil, zip.Errorf(http.StatusUnprocessableEntity, "%s runs are created by POST /v1/eval/runs and cannot be submitted directly", runType)
	}
	target, err := parseFlowRunTarget(in.Target)
	if err != nil {
		return nil, err
	}
	priority, err := parseFlowRunPriority(in.Priority)
	if err != nil {
		return nil, err
	}
	if target != "" {
		if err := flowRunVerifyDevice(ctx, org, target); err != nil {
			return nil, err
		}
	}
	rawInput := in.Input.RawJSON()
	if !json.Valid(rawInput) {
		return nil, zip.ErrBadRequest("input must be valid JSON")
	}
	timeoutSecs := in.TimeoutSeconds
	if timeoutSecs <= 0 {
		timeoutSecs = flowRunDefaultTimeout
	}
	if timeoutSecs > flowRunMaxTimeout {
		timeoutSecs = flowRunMaxTimeout
	}
	attempts := in.MaxAttempts
	if attempts <= 0 {
		attempts = flowRunDefaultAttempts
	}
	if attempts > flowRunMaxAttempts {
		attempts = flowRunMaxAttempts
	}

	resID, whenIdle := flowRunReservationHints(in, rawInput)
	if target != "" || whenIdle {
		callerUser := ""
		isSuper := false
		var reqCtx *zip.Ctx
		if c, ok := cloud.Request(ctx); ok {
			reqCtx = c
			callerUser = strings.TrimSpace(c.Header("X-User-Id"))
			isSuper = principal.Super(c)
			if resID == "" {
				resID = strings.TrimSpace(c.Header("X-Fleet-Reservation-Id"))
			}
		}
		check, err := flowRunCheckReservation(ctx, org, &client.FleetReservationCheckIn{
			Target:        target,
			ReservationID: resID,
			CallerUser:    callerUser,
			IsSuper:       isSuper,
			WhenIdleOnly:  whenIdle,
		})
		if err != nil {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "compute reservation check unavailable: %v", err)
		}
		if check != nil && check.Reserved {
			if reqCtx != nil && check.RetryAfterSeconds > 0 {
				reqCtx.SetHeader("Retry-After", strconv.Itoa(check.RetryAfterSeconds))
			}
			return nil, (&zip.HTTPError{
				Status: http.StatusConflict,
				Code:   "target_reserved",
				Msg:    fmt.Sprintf("target %s is held by an active exclusive reservation until %s", strings.Join(check.Targets, ", "), check.EarliestAvailableAt),
			}).With(map[string]any{
				"blocking_reservation_ids": check.BlockingIDs,
				"conflicting_targets":      check.Targets,
				"earliest_available_at":    check.EarliestAvailableAt,
				"retry_after_seconds":      check.RetryAfterSeconds,
			})
		}
	}

	queue := flowRunTaskQueue(target, priority)
	act, err := flowRunEnqueue(ctx, org, &client.EnqueueIn{
		Namespace: flowRunsNamespace,
		ID:        id,
		Type:      runType,
		Queue:     queue,
		Input:     rawInput,
		Attempts:  attempts,
		Heartbeat: flowRunHeartbeat.String(),
		Start:     flowRunWaitWindow.String(),
		Close:     (time.Duration(timeoutSecs) * time.Second).String(),
	})
	if err != nil {
		return nil, mapFlowPeerErr("enqueue run", err)
	}

	now := flowRunNow()
	out := flowRunView{
		ID:       id,
		RunID:    id,
		Type:     runType,
		Status:   FlowRunQueued,
		Target:   target,
		Priority: priority,
		Attempt:  0,
	}
	if act != nil && len(act.Row) > 0 {
		var row tasks.StandaloneActivity
		if json.Unmarshal(act.Row, &row) == nil && row.Execution.WorkflowId != "" {
			out = activityToFlowRunView(row, now, false)
		}
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: encode run")
	}
	return &flowResult{raw: encoded}, nil
}

func (o ops) listAsyncRuns(ctx context.Context, in *flowRuns) (*flowResult, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	wantStatus, err := parseFlowRunStatus(in.Status)
	if err != nil {
		return nil, err
	}
	rawTarget := strings.ToLower(strings.TrimSpace(in.Target))
	wantAnyOnly := rawTarget == "any" || rawTarget == "shared"
	wantTarget := ""
	if rawTarget != "" && !wantAnyOnly {
		wantTarget, err = parseFlowRunTarget(rawTarget)
		if err != nil {
			return nil, err
		}
	}
	wantType := strings.ToLower(strings.TrimSpace(in.Type))
	limit := in.Limit
	if limit <= 0 {
		limit = flowRunDefaultLimit
	}
	if limit > flowRunMaxLimit {
		limit = flowRunMaxLimit
	}

	now := flowRunNow()
	var runs []flowRunView
	cursor := ""
	for range flowRunMaxScanPages {
		page, err := flowRunListActivities(ctx, org, &client.ActivitiesIn{
			Namespace: flowRunsNamespace,
			Cursor:    cursor,
			Size:      100,
		})
		if err != nil {
			if errors.Is(err, cloud.ErrNoPeer) {
				runs = []flowRunView{}
				break
			}
			return nil, mapFlowPeerErr("list runs", err)
		}
		if page == nil || len(page.Rows) == 0 {
			break
		}
		var rows []tasks.StandaloneActivity
		if err := json.Unmarshal(page.Rows, &rows); err != nil {
			return nil, zip.Errorf(http.StatusBadGateway, "decode runs: %v", err)
		}
		for _, row := range rows {
			r := activityToFlowRunView(row, now, false)
			if wantStatus != "" && r.Status != wantStatus {
				continue
			}
			if wantAnyOnly && (r.Target != "" || r.Worker != "") {
				continue
			}
			if wantTarget != "" && !strings.EqualFold(r.Target, wantTarget) && !strings.EqualFold(r.Worker, wantTarget) {
				continue
			}
			if wantType != "" && strings.ToLower(r.Type) != wantType {
				continue
			}
			runs = append(runs, r)
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}

	sort.SliceStable(runs, func(i, k int) bool {
		ri, rk := flowRunRecency(runs[i]), flowRunRecency(runs[k])
		if ri != rk {
			return ri > rk
		}
		return !isFlowRunTerminal(runs[i].Status) && isFlowRunTerminal(runs[k].Status)
	})
	if len(runs) > limit {
		runs = runs[:limit]
	}
	if runs == nil {
		runs = []flowRunView{}
	}
	encoded, err := json.Marshal(map[string]any{
		"engine": nativeEngineName,
		"runs":   runs,
		"total":  len(runs),
	})
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: encode runs")
	}
	return &flowResult{raw: encoded}, nil
}

// GetRun inspects one durable run in the caller's org by id, including its closed
// lifecycle status, target device, claiming worker, failure cause, and completed
// JSON result (redacted for sealed eval.* runs).
func (o ops) getRun(ctx context.Context, in *flowRunRef) (*flowRunView, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return nil, zip.ErrBadRequest("run id is required")
	}
	act, err := flowRunGetActivity(ctx, org, &client.ActivityIn{
		Namespace: flowRunsNamespace,
		ID:        id,
	})
	if err != nil {
		return nil, mapFlowPeerErr("get run", err)
	}
	if act == nil || len(act.Row) == 0 {
		return nil, zip.ErrNotFound("run not found")
	}
	var row tasks.StandaloneActivity
	if err := json.Unmarshal(act.Row, &row); err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "decode run: %v", err)
	}
	r := activityToFlowRunView(row, flowRunNow(), true)
	return &r, nil
}

// CancelRun cancels a queued or running execution in the caller's org by id.
// Already-completed runs return 409 Conflict; another tenant's run returns 404.
func (o ops) cancelRun(ctx context.Context, in *flowRunCancelIn) (*flowRunCanceled, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return nil, zip.ErrBadRequest("run id is required")
	}
	runID := cmp.Or(strings.TrimSpace(in.Run), id)
	reason := cmp.Or(strings.TrimSpace(in.Reason), "canceled via /v1/flow/runs")
	if err := flowRunCancelActivity(ctx, org, &client.CancelIn{
		Namespace: flowRunsNamespace,
		ID:        id,
		Run:       runID,
		Reason:    reason,
	}); err != nil {
		return nil, mapFlowPeerErr("cancel run", err)
	}
	return &flowRunCanceled{
		ID:     id,
		RunID:  runID,
		Status: FlowRunCanceled,
	}, nil
}
