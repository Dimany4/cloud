package flow

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/mint"
	"hanzo.ai/cloud/sdk/principal"
	"zap-proto.io/zip"
)

// timeoutRun bounds one synchronous run: the ceiling a platform call inside a
// step may take, so a stuck model or connector can never hold a run open
// forever.
const timeoutRun = 305 * time.Second

// idRE is the shape of a flow id this plane mints (mint.ID("wf")). It is
// checked before any store lookup, so a hostile path segment never reaches SQL.
var idRE = regexp.MustCompile(`^wf_[0-9a-f]{32}$`)

// emptyGraph is the canvas a flow created without a graph starts from.
var emptyGraph = json.RawMessage(`{"schema":"` + unifiedSchema + `","nodes":[],"edges":[]}`)

// state is this subsystem's own data: a bounded per-org ring of recent run
// traces, and the per-org durable store that holds flows, runs and the
// idempotency ledger.
type state struct {
	runs   *dagRunStore
	stores *cloud.OrgStore[*flowStore]
}

// Use wires /v1/flows/* onto app. Flows, runs and the idempotency ledger live
// in per-org durable SQLite/PostgreSQL stores under DataDir, so every record
// survives process restarts. When DataDir is configured, Use also attaches one
// shared org-agnostic hanzoai/tasks worker on (default, flow-runs) and re-arms
// all enabled scheduled flows on startup.
func Use(app cloud.Router, deps cloud.Deps) error {
	return cloud.Use(app, deps, "flow",
		func(b cloud.Base) (state, error) {
			var stores *cloud.OrgStore[*flowStore]
			if b.DataDir != "" {
				stores = cloud.NewOrgStore(b, flowStoreSubsystem, openFlowStore)
				mountedMu.Lock()
				mountedStores = stores
				mountedMu.Unlock()
			}
			return state{runs: newDAGRunStore(), stores: stores}, nil
		},
		routes)
}

// ops binds the service to every op on this plane. A TypedHandler is
// func(context.Context, *In) (*Out, error) — no parameter for the service — so
// it arrives as a RECEIVER and each op is a method value (o.flows), the
// only bound form cmd/zipdoc can lift prose from.
type ops struct{ s *cloud.Service[state] }

// zipdoc lifts the doc comment off each typed op and its In/Out fields into
// zipdoc_gen.go, which is the ONLY way that prose reaches the published
// document and the MCP tool list — Go drops comments at compile time. Run by
// `make -C apps/flow generate` (a prerequisite of build).
//
//go:generate go run zap-proto.io/zip/cmd/zipdoc

// routes registers the served /v1/flows surface: eleven typed ops, nothing
// untyped. Ops are declared on the GROUP, so each op's path is the group's
// prefix composed with its leaf — the identity every projection (document, MCP
// tool, CLI command, SDK method) keys on.
func routes(app cloud.Router, s *cloud.Service[state]) {
	o := ops{s: s}

	if s.State.stores != nil {
		startFlowScheduler(s)
	}

	// cloud.Bridge is not installed here: the composer owns it — the fused
	// host installs it once at its root, and the plugin constructor does the
	// same for a plugin program — and typed ops read the validated principal
	// it parks on the context.

	g := app.Group("/v1/flows")
	g.Get("/status", o.status)
	g.Post("/runs", o.run)
	g.Get("/runs", o.runs)
	g.Get("/runs/:id", o.getRun,
		zip.WithOperationID("getFlowRun"), zip.WithTags("flow"))
	g.Post("/runs/:id/cancel", o.cancelRun,
		zip.WithOperationID("cancelFlowRun"), zip.WithTags("flow"))

	g.Get("", o.flows)
	g.Post("", o.flowCreate)
	g.Get("/:flow", o.flow)
	g.Patch("/:flow", o.flowUpdate)
	g.Delete("/:flow", o.flowDelete)
	g.Post("/:flow/enable", o.flowEnable)
	g.Post("/:flow/disable", o.flowDisable)
	g.Post("/:flow/run", o.flowRunByID)
}

// ── the shapes the ops take and give ────────────────────────────────────────
//
// A typed op's Go type name IS its schema name and the fleet's schema namespace
// is FLAT, so every name below carries the product prefix — apps/auto
// already publishes Flow/flowPage/runIn for ITS workflow plane, and
// openapi.Compose refuses one name with two shapes.

// flowNoInput is the In of an op that takes nothing off the wire. Its whole
// input is the caller's validated principal.
type flowNoInput struct{}

// flowStatus names the engine that runs flows and reports whether the caller's
// org store and shared durable scheduler are active — an honest lens for
// "is the flow plane up".
type flowStatus struct {
	// Engine is the executor every run goes through.
	Engine string `json:"engine"`
	// Schema is the graph document the engine runs.
	Schema string `json:"schema"`
	// Durable is true when the org's flow and run store is open.
	Durable bool `json:"durable"`
	// Scheduler is true when the shared embedded hanzoai/tasks scheduler is attached.
	Scheduler bool `json:"scheduler"`
}

// flowResult is an opaque JSON document — a run's trace or a run history page —
// emitted exactly as produced, so an int64 beyond float64 reaches the caller
// intact.
type flowResult struct{ raw json.RawMessage }

// MarshalJSON emits the document as-is.
func (r flowResult) MarshalJSON() ([]byte, error) {
	if len(r.raw) == 0 {
		return []byte(`{}`), nil
	}
	return r.raw, nil
}

// flowWorkflow is one flow: a hanzo.flow/v1 graph and the metadata around it.
// Times are Unix milliseconds.
type flowWorkflow struct {
	// ID is the flow's id, minted here on create.
	ID string `json:"id"`
	// Name is the flow's display name.
	Name string `json:"name"`
	// Description says what the flow does.
	Description string `json:"description"`
	// Data is the flow graph: a hanzo.flow/v1 document of nodes and edges,
	// plus the approval policy it declares (requires_approval, gated_stages,
	// stage_actions, action) and any trigger node schedule.
	Data json.RawMessage `json:"data"`
	// Locked freezes the flow against edits.
	Locked bool `json:"locked"`
	// Enabled reports whether this flow is active; when enabled with a cron
	// schedule trigger, a durable hanzoai/tasks schedule is armed for it.
	Enabled bool `json:"enabled"`
	// Schedule is an optional top-level cron expression (with optional CRON_TZ=<IANA>
	// prefix) for recurring durable execution.
	Schedule string `json:"schedule,omitempty"`
	// CreatedAt is when the flow was created.
	CreatedAt int64 `json:"created_at"`
	// UpdatedAt is when the flow last changed; an approval is bound to the
	// version it was granted on, so a change invalidates it.
	UpdatedAt int64 `json:"updated_at"`
}

// flowWorkflows pages the caller's flow list. Both fields are optional and
// ride the query string.
type flowWorkflows struct {
	// Page is the 1-based page of flows to return.
	Page string `json:"page"`
	// Size is how many flows one page holds, at most 100.
	Size string `json:"size"`
}

// flowWorkflowPage is one page of the caller's flows, newest first.
type flowWorkflowPage struct {
	// Items are the flows on this page.
	Items []flowWorkflow `json:"items"`
	// Total is how many flows the org holds.
	Total int `json:"total"`
	// Page is the page returned.
	Page int `json:"page"`
	// Size is the page size applied.
	Size int `json:"size"`
	// Pages is how many pages the org's flows fill.
	Pages int `json:"pages"`
}

// flowCreate names a new flow. The graph is optional — a flow created without
// one is an empty canvas the visual builder fills in.
type flowCreate struct {
	// Name is the flow's display name.
	Name string `json:"name"`
	// Description says what the flow does.
	Description string `json:"description"`
	// Data is the flow graph, a hanzo.flow/v1 document. Omit it to create
	// an empty flow.
	Data json.RawMessage `json:"data,omitempty"`
	// Enabled activates the flow on create and arms its durable schedule when
	// a cron/schedule trigger is present.
	Enabled *bool `json:"enabled,omitempty"`
	// Schedule is an optional top-level 5-field cron expression (with optional
	// CRON_TZ=<IANA> prefix).
	Schedule string `json:"schedule,omitempty"`
}

// flowRef addresses one flow by id. The id is the path segment: the URL is
// the addressing authority, so it binds from there whatever a body says.
type flowRef struct {
	// Flow is the flow's id, taken from the path.
	Flow string `json:"flow"`
}

// flowUpdate patches one flow. Absent fields are left untouched — only what
// the caller states moves.
type flowUpdate struct {
	// Flow is the flow's id, taken from the path.
	Flow string `json:"flow"`
	// Name renames the flow when present.
	Name *string `json:"name,omitempty"`
	// Description replaces the description when present.
	Description *string `json:"description,omitempty"`
	// Data replaces the flow graph when present; it must be a
	// hanzo.flow/v1 document.
	Data json.RawMessage `json:"data,omitempty"`
	// Locked freezes or unfreezes the flow against edits when present.
	Locked *bool `json:"locked,omitempty"`
	// Enabled activates or deactivates the flow and arms/disarms its durable
	// schedule when present.
	Enabled *bool `json:"enabled,omitempty"`
	// Schedule sets or clears the top-level cron schedule when present.
	Schedule *string `json:"schedule,omitempty"`
}

// flowDeleted confirms a deletion.
type flowDeleted struct {
	// ID is the flow that was deleted.
	ID string `json:"id"`
	// Deleted is true: the flow, its durable schedule, and its run records are gone.
	Deleted bool `json:"deleted"`
}

// flowObject identifies the target record bound to a gated flow stage run.
type flowObject struct {
	// Type is the record collection name (e.g. "opportunities").
	Type string `json:"type"`
	// ID is the record identifier within Type.
	ID string `json:"id"`
}

// flowRun starts one execution on the unified /v1/flows/runs (and /v1/flow/runs)
// surface:
//   - Pass `flow` (wf_...) to execute a saved hanzo.flow/v1 graph synchronously in Go
//     (with optional Idempotency-Key, stage uniqueness, and server-side approval gates).
//   - Omit `flow` and pass `type` (and optional `target` device id `dev_...` from
//     GET /v1/devices) to enqueue a durable async execution onto the shared engine.
type flowRun struct {
	// ID is an optional caller-chosen run id for idempotent async submission; re-submitting an existing id returns that run unchanged. Auto-minted as run_<hex> when omitted.
	ID string `json:"id,omitempty"`
	// Flow is the id of a saved flow (wf_...) to execute synchronously. Omit for an inline async device run.
	Flow string `json:"flow,omitempty"`
	// Workflow is an alias for Flow.
	Workflow string `json:"workflow,omitempty"`
	// Type is the handler to run for an inline async execution (e.g. "hanzod.run", "research.bench", "research.tick", "studio.render", "fn.run", "echo"). Sealed "eval.*" types are refused.
	Type string `json:"type,omitempty"`
	// Target optionally pins an async run to one linked device by its registry-issued device id (dev_... from GET /v1/devices). Omit or pass "any" to run on any eligible org device.
	Target string `json:"target,omitempty"`
	// Input is the run's input: a string for saved flow DAG runs, or any JSON object/value for async device runs.
	Input flowRunInput `json:"input,omitempty"`
	// Priority optionally selects an async priority lane from 1 (highest) to 4 (lowest); omit or pass 0 for the default lane.
	Priority int `json:"priority,omitempty"`
	// TimeoutSeconds bounds one async execution attempt in seconds (default 3600, max 14400).
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
	// MaxAttempts is the maximum number of async claim attempts before permanent failure (default 1, max 10).
	MaxAttempts int `json:"max_attempts,omitempty"`
	// ReservationID authorizes an async run to execute on a device held under an active exclusive compute reservation owned by the caller.
	ReservationID string `json:"reservation_id,omitempty"`
	// WhenIdleOnly refuses async submission with 409 Conflict when the target device (or any device on the shared lane) holds an active exclusive reservation.
	WhenIdleOnly bool `json:"when_idle_only,omitempty"`
	// Session groups saved flow runs into one conversation; one is minted when absent and returned in the response.
	Session string `json:"session,omitempty"`
	// Tweaks override node fields for this saved flow run only, verbatim.
	Tweaks json.RawMessage `json:"tweaks,omitempty"`
	// OrgID optionally echoes the caller's org; tenant comes strictly from the validated principal and a mismatch is refused with 403.
	OrgID string `json:"org_id,omitempty"`
	// Stage names the durable flow stage; at most one active or completed run is permitted per (org, flow, stage).
	Stage string `json:"stage,omitempty"`
	// OpportunityID optionally links this run to a CRM opportunity for durable reconciliation.
	OpportunityID string `json:"opportunity_id,omitempty"`
	// PersonID optionally links this run to a CRM person.
	PersonID string `json:"person_id,omitempty"`
	// Action names the exact authorized action when consuming a server approval.
	Action string `json:"action,omitempty"`
	// Object identifies the target record bound to the server approval.
	Object *flowObject `json:"object,omitempty"`
	// ApprovalID is the server-issued approval id to atomically consume before execution.
	ApprovalID string `json:"approval_id,omitempty"`
	// Approval is an alias for ApprovalID.
	Approval string `json:"approval,omitempty"`
	// IdempotencyKey optionally carries the stage-level idempotency key for reconciliation.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// FlowIdempotencyKey optionally carries the flow-step idempotency key for reconciliation.
	FlowIdempotencyKey string `json:"flow_idempotency_key,omitempty"`
}

// flowTriggerRun triggers one run of the flow named by the URL path segment.
type flowTriggerRun struct {
	// Flow is the flow's id, taken from the path.
	Flow string `json:"flow"`
	// Input is the run's input value, handed to the graph's trigger node.
	Input string `json:"input,omitempty"`
	// Session groups runs into one conversation; one is minted when absent and
	// returned in the response.
	Session string `json:"session,omitempty"`
	// Tweaks override node fields for this run only, verbatim.
	Tweaks json.RawMessage `json:"tweaks,omitempty"`
	// OrgID optionally echoes the caller's org; tenant comes strictly from the
	// validated principal and a mismatch is refused with 403.
	OrgID string `json:"org_id,omitempty"`
	// Stage names the durable flow stage; at most one active or completed
	// run is permitted per (org, flow, stage).
	Stage string `json:"stage,omitempty"`
	// OpportunityID optionally links this run to a CRM opportunity for durable reconciliation.
	OpportunityID string `json:"opportunity_id,omitempty"`
	// PersonID optionally links this run to a CRM person.
	PersonID string `json:"person_id,omitempty"`
	// Action names the exact authorized action when consuming a server approval.
	Action string `json:"action,omitempty"`
	// Object identifies the target record bound to the server approval.
	Object *flowObject `json:"object,omitempty"`
	// ApprovalID is the server-issued approval id to atomically consume before execution.
	ApprovalID string `json:"approval_id,omitempty"`
	// Approval is an alias for ApprovalID.
	Approval string `json:"approval,omitempty"`
	// IdempotencyKey optionally carries the stage-level idempotency key for reconciliation.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// FlowIdempotencyKey optionally carries the flow-step idempotency key for reconciliation.
	FlowIdempotencyKey string `json:"flow_idempotency_key,omitempty"`
}

// flowRuns reads recorded executions on /v1/flows/runs (and /v1/flow/runs).
// Pass `flow` (wf_...) to read a saved flow's runs, or omit `flow` to list all
// durable async device runs in the caller's org with optional filters.
type flowRuns struct {
	// Flow is the id of a saved flow (wf_...) whose run records to read. Omit to list org-wide async runs.
	Flow string `json:"flow,omitempty"`
	// Workflow is an alias for Flow on the query string.
	Workflow string `json:"workflow,omitempty"`
	// Status narrows org-wide async runs to one closed lifecycle state: queued, running, stalled, completed, failed, or canceled.
	Status string `json:"status,omitempty"`
	// Target narrows org-wide async runs to one linked device id (dev_...), or "any" for untargeted shared-lane runs.
	Target string `json:"target,omitempty"`
	// Type narrows org-wide async runs to one handler type (e.g. "hanzod.run", "research.bench").
	Type string `json:"type,omitempty"`
	// Limit caps how many org-wide async runs to return (default 100, max 500).
	Limit int `json:"limit,omitempty"`
	// OpportunityID optionally filters durable saved-flow runs to one opportunity (exact match).
	OpportunityID string `json:"opportunity_id,omitempty"`
	// IdempotencyKey optionally filters durable saved-flow runs to one exact idempotency key.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// Stage optionally filters durable saved-flow runs to one exact stage name.
	Stage string `json:"stage,omitempty"`
}

// ── the ops ─────────────────────────────────────────────────────────────────

// Status names the engine and reports whether the caller's org store and shared
// durable scheduler are open. Durable is measured by opening the store, never assumed.
func (o ops) status(ctx context.Context, _ *flowNoInput) (*flowStatus, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	out := &flowStatus{
		Engine:    nativeEngineName,
		Schema:    unifiedSchema,
		Scheduler: flowTasksEngine() != nil,
	}
	if st, err := o.storeForOrg(org); err == nil && st != nil {
		out.Durable = true
	}
	return out, nil
}

// Flows lists the caller's flows, newest first, paged. The store is the org's
// own — the page can only ever hold the caller's flows.
func (o ops) flows(ctx context.Context, in *flowWorkflows) (*flowWorkflowPage, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	page, err := pageArg("page", in.Page, 1)
	if err != nil {
		return nil, err
	}
	size, err := pageArg("size", in.Size, 50)
	if err != nil {
		return nil, err
	}
	size = min(size, 100)
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	items, total, err := st.ListWorkflows(ctx, org, page, size)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: list flows: %v", err)
	}
	if items == nil {
		items = []flowWorkflow{}
	}
	return &flowWorkflowPage{Items: items, Total: total, Page: page, Size: size, Pages: (total + size - 1) / size}, nil
}

// FlowCreate creates a flow in the caller's org. The org comes from the
// validated principal — there is no field by which a caller could place a flow
// in another org. A graph, when given, must be a hanzo.flow/v1 document. If
// enabled (or carrying an enabled cron/schedule trigger node), its durable
// hanzoai/tasks schedule is armed immediately.
//
// Example: {"name": "support-triage", "description": "route tickets"}
func (o ops) flowCreate(ctx context.Context, in *flowCreate) (*flowWorkflow, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return nil, zip.ErrBadRequest("name is required")
	}
	data := in.Data
	if len(bytes.TrimSpace(data)) == 0 {
		data = emptyGraph
	}
	data, err = checkGraph(data)
	if err != nil {
		return nil, err
	}
	sched, err := checkFlowCron(in.Schedule)
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	w := flowWorkflow{
		ID:          mint.ID("wf"),
		Name:        name,
		Description: in.Description,
		Data:        data,
		Schedule:    sched,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	_, autoEnable, err := extractFlowSchedule(w)
	if err != nil {
		return nil, err
	}
	if in.Enabled != nil {
		w.Enabled = *in.Enabled
	} else if autoEnable {
		w.Enabled = true
	}

	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	if err := st.PutWorkflow(ctx, org, w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: store flow: %v", err)
	}
	if w.Enabled {
		if err := syncFlowSchedule(flowTasksEngine(), org, w); err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "flow: arm schedule: %v", err)
		}
	}
	return &w, nil
}

// Flow reads one of the caller's flows — the full record, graph included. A
// flow outside the caller's org answers 404, indistinguishable from one that
// does not exist.
func (o ops) flow(ctx context.Context, in *flowRef) (*flowWorkflow, error) {
	_, w, err := o.load(ctx, in.Flow)
	return w, err
}

// FlowUpdate patches one of the caller's flows: name, description, graph,
// locked, enabled, or schedule — only the stated fields move. A locked flow
// refuses every edit but unlocking. Any change moves updated_at, so an
// approval granted on the previous version no longer binds. Updating enabled,
// schedule, or a trigger node synchronizes the durable hanzoai/tasks schedule.
//
// Example: {"description": "route tickets to the right queue"}
func (o ops) flowUpdate(ctx context.Context, in *flowUpdate) (*flowWorkflow, error) {
	org, w, err := o.load(ctx, in.Flow)
	if err != nil {
		return nil, err
	}
	edits := in.Name != nil || in.Description != nil || len(bytes.TrimSpace(in.Data)) > 0 || in.Enabled != nil || in.Schedule != nil
	if w.Locked && edits && (in.Locked == nil || *in.Locked) {
		return nil, zip.ErrConflict("flow is locked")
	}
	if !edits && in.Locked == nil {
		return w, nil
	}
	if in.Name != nil {
		name := strings.TrimSpace(*in.Name)
		if name == "" {
			return nil, zip.ErrBadRequest("name is required")
		}
		w.Name = name
	}
	if in.Description != nil {
		w.Description = *in.Description
	}
	if len(bytes.TrimSpace(in.Data)) > 0 {
		data, err := checkGraph(in.Data)
		if err != nil {
			return nil, err
		}
		w.Data = data
	}
	if in.Locked != nil {
		w.Locked = *in.Locked
	}
	if in.Schedule != nil {
		sched, err := checkFlowCron(*in.Schedule)
		if err != nil {
			return nil, err
		}
		w.Schedule = sched
	}
	if in.Enabled != nil {
		w.Enabled = *in.Enabled
	}
	if _, _, err := extractFlowSchedule(*w); err != nil {
		return nil, err
	}
	w.UpdatedAt = time.Now().UnixMilli()
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	if err := st.UpdateWorkflow(ctx, org, *w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: update flow: %v", err)
	}
	if err := syncFlowSchedule(flowTasksEngine(), org, *w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: sync schedule: %v", err)
	}
	return w, nil
}

// FlowDelete deletes one of the caller's flows, disarms any durable schedule,
// and removes its run records. Ownership is verified first; a foreign id
// answers 404 and deletes nothing.
func (o ops) flowDelete(ctx context.Context, in *flowRef) (*flowDeleted, error) {
	org, w, err := o.load(ctx, in.Flow)
	if err != nil {
		return nil, err
	}
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	if derr := disarmFlowSchedule(flowTasksEngine(), org, w.ID); derr != nil {
		o.s.Log.Warn("flow: disarm schedule on delete failed (continuing)", "org", org, "flow", w.ID, "err", derr)
	}
	if err := st.DeleteWorkflow(ctx, org, w.ID); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: delete flow: %v", err)
	}
	o.s.State.runs.delete(org, w.ID)
	return &flowDeleted{ID: w.ID, Deleted: true}, nil
}

// FlowEnable enables one of the caller's flows and arms a durable hanzoai/tasks
// schedule inside the caller's org shard whenever the flow carries a cron or
// schedule trigger.
func (o ops) flowEnable(ctx context.Context, in *flowRef) (*flowWorkflow, error) {
	org, w, err := o.load(ctx, in.Flow)
	if err != nil {
		return nil, err
	}
	if _, _, err := extractFlowSchedule(*w); err != nil {
		return nil, err
	}
	w.Enabled = true
	w.UpdatedAt = time.Now().UnixMilli()
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	if err := st.UpdateWorkflow(ctx, org, *w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: enable flow: %v", err)
	}
	if err := syncFlowSchedule(flowTasksEngine(), org, *w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: arm schedule: %v", err)
	}
	return w, nil
}

// FlowDisable disables one of the caller's flows and disarms any durable
// hanzoai/tasks schedule registered for it.
func (o ops) flowDisable(ctx context.Context, in *flowRef) (*flowWorkflow, error) {
	org, w, err := o.load(ctx, in.Flow)
	if err != nil {
		return nil, err
	}
	w.Enabled = false
	w.UpdatedAt = time.Now().UnixMilli()
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	if err := st.UpdateWorkflow(ctx, org, *w); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: disable flow: %v", err)
	}
	if err := disarmFlowSchedule(flowTasksEngine(), org, w.ID); err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: disarm schedule: %v", err)
	}
	return w, nil
}

// FlowRunByID executes the flow addressed by the URL path synchronously and
// returns its trace. Supports the same durable idempotency, stage uniqueness,
// and approval gates as POST /v1/flows/runs.
//
// Example: {"input": "summarize today's tickets"}
func (o ops) flowRunByID(ctx context.Context, in *flowTriggerRun) (*flowResult, error) {
	return o.runGatedOrDurable(ctx, &flowRun{
		Flow:               in.Flow,
		Workflow:           in.Flow,
		Input:              flowRunInputString(in.Input),
		Session:            in.Session,
		Tweaks:             in.Tweaks,
		OrgID:              in.OrgID,
		Stage:              in.Stage,
		OpportunityID:      in.OpportunityID,
		PersonID:           in.PersonID,
		Action:             in.Action,
		Object:             in.Object,
		ApprovalID:         in.ApprovalID,
		Approval:           in.Approval,
		IdempotencyKey:     in.IdempotencyKey,
		FlowIdempotencyKey: in.FlowIdempotencyKey,
	})
}

// Run executes work on the unified /v1/flow/runs (and /v1/flows/runs) surface:
//   - When `flow` (wf_...) is present, runs that saved hanzo.flow/v1 graph
//     synchronously in Go and returns its trace.
//   - When `flow` is omitted and `type` (or async target/options) is present,
//     enqueues a durable async run onto the shared engine for any eligible org
//     device or a pinned `target` (`dev_...` from `GET /v1/devices`).
//
// Example: {"type": "hanzod.run", "target": "dev_0123456789abcdef0123456789abcdef", "input": {"command": ["echo", "ok"]}}
func (o ops) run(ctx context.Context, in *flowRun) (*flowResult, error) {
	if strings.TrimSpace(in.Flow) == "" && strings.TrimSpace(in.Workflow) == "" && isAsyncFlowRunRequest(in) {
		return o.enqueueAsyncRun(ctx, in)
	}
	return o.runGatedOrDurable(ctx, in)
}

// executeOwned runs an owned flow's graph. The caller pays before the graph
// runs, not after — a run the caller cannot afford must never reach the steps
// that bill a model provider (billing.go).
func (o ops) executeOwned(ctx context.Context, org, id string, raw json.RawMessage, in *flowRun) (*flowResult, error) {
	g, ok, parseErr := parseUnifiedGraph(raw)
	if !ok {
		return nil, zip.ErrBadRequest(`unsupported_schema: data.schema must be "` + unifiedSchema + `"`)
	}
	if parseErr != nil {
		return nil, zip.ErrBadRequest(parseErr.Error())
	}
	compiled, err := compileDAG(g)
	if err != nil {
		return nil, err
	}
	if err := o.gate(ctx); err != nil {
		return nil, err
	}
	trace, runErr := o.executeUnified(ctx, org, id, g, compiled, in)
	o.s.State.runs.record(org, id, trace)
	if runErr != nil {
		return nil, runErr
	}
	o.meter(ctx)
	encoded, err := json.Marshal(trace)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: encode run trace")
	}
	return &flowResult{raw: encoded}, nil
}

// Runs lists recorded executions on /v1/flow/runs (and /v1/flows/runs):
//   - Pass `?flow=wf_...` to read one saved flow's durable ledger rows and recent traces.
//   - Omit `flow` to list all durable async runs in the caller's org (optionally narrowed
//     by closed `status`, `target` device id or `"any"`, `type`, and `limit`).
func (o ops) runs(ctx context.Context, in *flowRuns) (*flowResult, error) {
	targetID := cmp.Or(strings.TrimSpace(in.Flow), strings.TrimSpace(in.Workflow))
	if targetID == "" {
		return o.listAsyncRuns(ctx, in)
	}
	org, w, err := o.load(ctx, targetID)
	if err != nil {
		return nil, err
	}
	st, err := o.store(org)
	if err != nil {
		return nil, err
	}
	durable, err := st.ListRuns(ctx, org, w.ID, in.OpportunityID, in.IdempotencyKey, in.Stage)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: list runs: %v", err)
	}
	hasFilter := strings.TrimSpace(in.OpportunityID) != "" || strings.TrimSpace(in.IdempotencyKey) != "" || strings.TrimSpace(in.Stage) != ""
	items := make([]any, 0, len(durable))
	seen := make(map[string]bool, len(durable))
	for _, r := range durable {
		seen[r.ID] = true
		items = append(items, r.toMap())
	}
	if !hasFilter {
		for _, nr := range o.s.State.runs.list(org, w.ID) {
			if !seen[nr.RunID] {
				items = append(items, nr)
			}
		}
	}
	encoded, err := json.Marshal(map[string]any{"engine": nativeEngineName, "schema": unifiedSchema, "runs": items})
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "flow: encode runs")
	}
	return &flowResult{raw: encoded}, nil
}

// ── tenancy ─────────────────────────────────────────────────────────────────

// flowIdempotencyHeader reads Idempotency-Key off the HTTP request (empty off-HTTP).
func flowIdempotencyHeader(ctx context.Context) string {
	c, ok := cloud.Request(ctx)
	if !ok {
		return ""
	}
	return strings.TrimSpace(c.Header("Idempotency-Key"))
}

// store opens the caller org's durable store. A deployment without a data
// directory has no flow plane, and says so.
func (o ops) store(org string) (*flowStore, error) {
	st, err := o.storeForOrg(org)
	if err != nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "flow: %v", err)
	}
	return st, nil
}

// load is the ownership gate every per-flow op passes through: validate the id
// shape, then read the flow from the caller's org store. A foreign or unknown
// id is the SAME 404 — existence is not leaked.
func (o ops) load(ctx context.Context, id string) (string, *flowWorkflow, error) {
	org, err := principal.Acting(ctx)
	if err != nil {
		return "", nil, err
	}
	id = strings.TrimSpace(id)
	if !idRE.MatchString(id) {
		return "", nil, zip.ErrBadRequest("flow must be a flow id (wf_…)")
	}
	st, err := o.store(org)
	if err != nil {
		return "", nil, err
	}
	w, ok, err := st.GetWorkflow(ctx, org, id)
	if err != nil {
		return "", nil, zip.Errorf(http.StatusInternalServerError, "flow: read flow: %v", err)
	}
	if !ok {
		return "", nil, zip.Errorf(http.StatusNotFound, "flow not found")
	}
	return org, &w, nil
}

// owned is load for the run path: it returns the validated id and the flow
// record as JSON, the bytes the approval digest and the executor both read, so
// what was approved is exactly what runs.
func (o ops) owned(ctx context.Context, id string) (string, json.RawMessage, error) {
	_, w, err := o.load(ctx, id)
	if err != nil {
		return "", nil, err
	}
	raw, err := json.Marshal(w)
	if err != nil {
		return "", nil, zip.Errorf(http.StatusInternalServerError, "flow: encode flow")
	}
	return w.ID, raw, nil
}

// checkGraph admits a graph document: it must parse as hanzo.flow/v1. It is
// returned compacted, so the stored bytes and the bytes every read emits are
// one and the same. Shape beyond that — cycles, limits — is judged when the
// graph runs, so an unfinished canvas can be saved.
func checkGraph(data json.RawMessage) (json.RawMessage, error) {
	rec, _ := json.Marshal(struct {
		Data json.RawMessage `json:"data"`
	}{Data: data})
	_, ok, err := parseUnifiedGraph(rec)
	if !ok {
		return nil, zip.ErrBadRequest(`unsupported_schema: data.schema must be "` + unifiedSchema + `"`)
	}
	if err != nil {
		return nil, zip.ErrBadRequest(err.Error())
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		return nil, zip.ErrBadRequest("data is not valid JSON")
	}
	return json.RawMessage(buf.Bytes()), nil
}

// pageArg reads a positive integer off the query string, def when absent.
func pageArg(name, v string, def int) (int, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, zip.ErrBadRequest(name + " must be a positive integer")
	}
	return n, nil
}
