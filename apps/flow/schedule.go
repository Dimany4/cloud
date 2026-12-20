package flow

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/mint"
	"hanzo.ai/cloud/sdk/principal"
	"hanzo.ai/namespace"
	tasksclient "hanzo.ai/tasks/pkg/sdk/client"
	"hanzo.ai/tasks/pkg/sdk/temporal"
	tasksworker "hanzo.ai/tasks/pkg/sdk/worker"
	"hanzo.ai/tasks/pkg/sdk/workflow"
	tasksengine "hanzo.ai/tasks/pkg/tasks"
	"zap-proto.io/zip"
)

const (
	// flowScheduleNamespace is the internal hanzoai/tasks namespace inside each
	// org's shard where durable flow schedules and runs live.
	flowScheduleNamespace = "default"
	// flowTaskQueue is the shared org-agnostic task queue polled by the single
	// flow DAG worker.
	flowTaskQueue = "flow-runs"
	// flowDAGWorkflowType is the registered workflow name on flowTaskQueue. It
	// MUST match the reflected Go name of FlowDAGWorkflow.
	flowDAGWorkflowType = "FlowDAGWorkflow"
	// flowSchedulePrefix namespaces flow schedule ids inside the org's shard.
	flowSchedulePrefix = "flow-"
)

// flowCronParser validates standard 5-field cron expressions (minute precision,
// no sub-minute seconds or @every descriptors).
var flowCronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// Package vars for tests to inject an in-process tasks engine without booting
// the full cloud host. Production never reassigns these.
var (
	flowTasksEngine = cloud.EmbeddedTasks
	waitFlowTasks   = cloud.WaitEmbeddedTasks
)

// FlowDAGInput is the durable workflow payload stamped server-side when arming
// a flow schedule. Org is always derived from the validated principal at arm
// time and never widened by flow inputs.
type FlowDAGInput struct {
	Org    string `json:"org"`
	FlowID string `json:"flow_id"`
	Input  string `json:"input,omitempty"`
}

// FlowDAGResult summarizes one scheduled execution of a flow DAG.
type FlowDAGResult struct {
	RunID   string `json:"run_id"`
	FlowID  string `json:"flow_id"`
	Status  string `json:"status"`
	Summary string `json:"summary,omitempty"`
}

// FlowDAGWorkflow executes one scheduled flow DAG tick as a retried activity on
// the shared org-agnostic flow-runs worker.
func FlowDAGWorkflow(ctx workflow.Context, in FlowDAGInput) (FlowDAGResult, error) {
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: timeoutRun,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    time.Minute,
			MaximumAttempts:    3,
		},
	})
	var out FlowDAGResult
	err := workflow.ExecuteActivity(actCtx, ExecuteFlowDAGActivity, in).Get(actCtx, &out)
	return out, err
}

// ExecuteFlowDAGActivity runs the flow DAG for the server-stamped (Org, FlowID)
// by loading the latest flow definition from the org's durable store.
func ExecuteFlowDAGActivity(ctx context.Context, in FlowDAGInput) (FlowDAGResult, error) {
	org := strings.TrimSpace(in.Org)
	flowID := strings.TrimSpace(in.FlowID)
	if org == "" || !idRE.MatchString(flowID) {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, errors.New("flow: invalid scheduled flow input")
	}

	schedulerMu.Lock()
	svc := schedulerSvc
	schedulerMu.Unlock()
	if svc == nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, errors.New("flow: service not mounted")
	}

	o := ops{s: svc}
	st, err := o.storeForOrg(org)
	if err != nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, err
	}
	w, ok, err := st.GetWorkflow(ctx, org, flowID)
	if err != nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, err
	}
	if !ok || !w.Enabled {
		return FlowDAGResult{FlowID: flowID, Status: "skipped"}, nil
	}

	raw, err := json.Marshal(&w)
	if err != nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, err
	}
	// Protected workflows require a server-authoritative approval per run and
	// must never bypass their approval gate on a scheduled tick.
	if inspectWorkflowPolicy(raw).hasProtectedExecution() {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, errors.New("flow: scheduled execution refused for approval-gated flow")
	}

	g, ok, parseErr := parseUnifiedGraph(raw)
	if !ok {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, errors.New("flow: unsupported graph schema")
	}
	if parseErr != nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, parseErr
	}
	compiled, err := compileDAG(g)
	if err != nil {
		return FlowDAGResult{FlowID: flowID, Status: runStatusFailed}, err
	}

	runCtx, cancel := context.WithTimeout(ctx, timeoutRun)
	defer cancel()
	trace, runErr := o.executeUnified(runCtx, org, w.ID, g, compiled, &flowRun{
		Flow:     w.ID,
		Workflow: w.ID,
		Input:    flowRunInputString(in.Input),
	})
	o.s.State.runs.record(org, w.ID, trace)

	runID := cmp.Or(trace.RunID, mint.ID("run"))
	status := runStatusCompleted
	if runErr != nil || trace.Status == runStatusFailed {
		status = runStatusFailed
	}
	if encoded, merr := json.Marshal(trace); merr == nil {
		_ = st.RecordCompletedRun(ctx, durableFlowRun{
			ID:           runID,
			Org:          org,
			WorkflowID:   w.ID,
			Action:       "flow.schedule.run",
			Status:       status,
			ResponseJSON: string(encoded),
		})
	}
	if runErr != nil {
		return FlowDAGResult{RunID: runID, FlowID: w.ID, Status: runStatusFailed}, runErr
	}
	return FlowDAGResult{
		RunID:   runID,
		FlowID:  w.ID,
		Status:  trace.Status,
		Summary: trace.Summary,
	}, nil
}

// ── schedule extraction & validation ────────────────────────────────────────

func flowScheduleID(flowID string) string { return flowSchedulePrefix + flowID }

// checkFlowCron normalizes and validates a cron expression (5-field cron with
// optional leading CRON_TZ=<IANA zone>).
func checkFlowCron(expr string) (string, error) {
	expr = strings.Join(strings.Fields(expr), " ")
	if expr == "" {
		return "", nil
	}
	tzPrefix := ""
	rest := expr
	if zone, tail, ok := strings.Cut(expr, " "); ok && strings.HasPrefix(zone, "CRON_TZ=") {
		tz := strings.TrimPrefix(zone, "CRON_TZ=")
		if tz == "" || tz == "Local" || len(tz) > 64 {
			return "", zip.ErrBadRequest(fmt.Sprintf("invalid schedule: %q is not an IANA time zone", tz))
		}
		if _, err := time.LoadLocation(tz); err != nil {
			return "", zip.ErrBadRequest(fmt.Sprintf("invalid schedule: %q is not an IANA time zone", tz))
		}
		tzPrefix = zone + " "
		rest = tail
	}
	if strings.Contains(rest, "TZ=") {
		return "", zip.ErrBadRequest("invalid schedule: CRON_TZ must appear only at the start")
	}
	if _, err := flowCronParser.Parse(rest); err != nil {
		return "", zip.ErrBadRequest(fmt.Sprintf("invalid schedule cron %q: %v", rest, err))
	}
	return tzPrefix + rest, nil
}

// withOptionalTZ attaches CRON_TZ=<tz> when tz is set and expr does not already
// specify a zone prefix.
func withOptionalTZ(expr, tz string) string {
	expr = strings.TrimSpace(expr)
	tz = strings.TrimSpace(tz)
	if expr == "" || tz == "" || strings.HasPrefix(expr, "CRON_TZ=") {
		return expr
	}
	return "CRON_TZ=" + tz + " " + expr
}

// extractFlowSchedule resolves the effective normalized cron expression for w
// (checking top-level w.Schedule first, then graph-level schedule/cron or a
// trigger node carrying cron/schedule). autoEnable is true when a trigger node
// explicitly sets enabled: true alongside a cron/schedule.
func extractFlowSchedule(w flowWorkflow) (cronExpr string, autoEnable bool, err error) {
	if s := strings.TrimSpace(w.Schedule); s != "" {
		norm, err := checkFlowCron(s)
		if err != nil {
			return "", false, err
		}
		return norm, false, nil
	}
	data := bytes.TrimSpace(w.Data)
	if len(data) == 0 {
		return "", false, nil
	}
	var graphDoc struct {
		Schedule string    `json:"schedule"`
		Cron     string    `json:"cron"`
		TZ       string    `json:"tz"`
		Timezone string    `json:"timezone"`
		Nodes    []dagNode `json:"nodes"`
	}
	if json.Unmarshal(data, &graphDoc) != nil {
		return "", false, nil
	}
	if top := cmp.Or(strings.TrimSpace(graphDoc.Schedule), strings.TrimSpace(graphDoc.Cron)); top != "" {
		norm, err := checkFlowCron(withOptionalTZ(top, cmp.Or(graphDoc.TZ, graphDoc.Timezone)))
		if err != nil {
			return "", false, err
		}
		return norm, false, nil
	}
	for _, n := range graphDoc.Nodes {
		if !isScheduleTriggerNode(n) || n.Data == nil {
			continue
		}
		expr, nodeEnabled, explicitlyDisabled := triggerNodeSchedule(n.Data)
		if explicitlyDisabled || expr == "" {
			continue
		}
		norm, err := checkFlowCron(expr)
		if err != nil {
			return "", false, err
		}
		return norm, nodeEnabled, nil
	}
	return "", false, nil
}

func isScheduleTriggerNode(n dagNode) bool {
	switch n.resolvedKind() {
	case "trigger", "schedule", "cron", "schedule_trigger", "cron_trigger":
		return true
	default:
		return false
	}
}

func triggerNodeSchedule(data map[string]any) (expr string, enabled bool, explicitlyDisabled bool) {
	checkEnabled := func(m map[string]any) (set bool, val bool) {
		if v, ok := m["enabled"]; ok {
			if b, ok := v.(bool); ok {
				return true, b
			}
		}
		return false, false
	}
	if set, val := checkEnabled(data); set {
		if !val {
			return "", false, true
		}
		enabled = true
	}
	expr = cmp.Or(strVal(data, "cron"), strVal(data, "schedule"))
	tz := cmp.Or(strVal(data, "tz"), strVal(data, "timezone"))
	if cfg, ok := data["config"].(map[string]any); ok && cfg != nil {
		if set, val := checkEnabled(cfg); set {
			if !val {
				return "", false, true
			}
			enabled = true
		}
		if expr == "" {
			expr = cmp.Or(strVal(cfg, "cron"), strVal(cfg, "schedule"))
		}
		if tz == "" {
			tz = cmp.Or(strVal(cfg, "tz"), strVal(cfg, "timezone"))
		}
	}
	return withOptionalTZ(expr, tz), enabled, false
}

// ── engine schedule registration ────────────────────────────────────────────

func ensureFlowNamespace(view tasksengine.View) error {
	err := view.RegisterNamespace(tasksengine.Namespace{
		NamespaceInfo: tasksengine.NamespaceInfo{Name: flowScheduleNamespace},
	})
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "exist") {
		return err
	}
	return nil
}

func flowScheduleSpec(org, flowID, cronExpr string) tasksengine.Schedule {
	return tasksengine.Schedule{
		ScheduleId: flowScheduleID(flowID),
		Namespace:  flowScheduleNamespace,
		Spec:       tasksengine.ScheduleSpec{CronString: []string{cronExpr}},
		Action: tasksengine.ScheduleAction{
			WorkflowType: tasksengine.TypeRef{Name: flowDAGWorkflowType},
			TaskQueue:    flowTaskQueue,
			Input:        []any{FlowDAGInput{Org: org, FlowID: flowID}},
		},
	}
}

func flowScheduleDrifted(have, want tasksengine.Schedule) bool {
	if len(have.Spec.CronString) != 1 || have.Spec.CronString[0] != want.Spec.CronString[0] {
		return true
	}
	return have.Action.WorkflowType.Name != want.Action.WorkflowType.Name ||
		have.Action.TaskQueue != want.Action.TaskQueue
}

// armFlowSchedule idempotently registers or updates the durable schedule for
// (org, flowID) inside the org's shard on the shared tasks engine.
func armFlowSchedule(eng *tasksengine.Embedded, org, flowID, cronExpr string) error {
	if eng == nil || org == "" || flowID == "" || cronExpr == "" {
		return nil
	}
	view := eng.View(tasksengine.Org(org))
	if err := ensureFlowNamespace(view); err != nil {
		return fmt.Errorf("flow: register schedule namespace: %w", err)
	}
	want := flowScheduleSpec(org, flowID, cronExpr)
	if cur, ok, _ := view.DescribeSchedule(flowScheduleNamespace, want.ScheduleId); ok && cur != nil {
		if !flowScheduleDrifted(*cur, want) {
			return nil
		}
		want.Info.ActionCount = cur.Info.ActionCount
		want.Info.UpdateTime = cur.Info.UpdateTime
	}
	if err := view.CreateSchedule(want); err != nil {
		return fmt.Errorf("flow: register schedule: %w", err)
	}
	return nil
}

// disarmFlowSchedule removes the durable schedule for (org, flowID) if present.
func disarmFlowSchedule(eng *tasksengine.Embedded, org, flowID string) error {
	if eng == nil || org == "" || flowID == "" {
		return nil
	}
	view := eng.View(tasksengine.Org(org))
	err := view.DeleteSchedule(flowScheduleNamespace, flowScheduleID(flowID))
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "not found") {
		return nil
	}
	return err
}

// syncFlowSchedule aligns the shared tasks engine's durable schedule for w with
// w.Enabled and its effective cron trigger.
func syncFlowSchedule(eng *tasksengine.Embedded, org string, w flowWorkflow) error {
	if eng == nil {
		return nil
	}
	if !w.Enabled {
		return disarmFlowSchedule(eng, org, w.ID)
	}
	cronExpr, _, err := extractFlowSchedule(w)
	if err != nil {
		return err
	}
	if cronExpr == "" {
		return disarmFlowSchedule(eng, org, w.ID)
	}
	return armFlowSchedule(eng, org, w.ID, cronExpr)
}

// ── shared org-agnostic worker + startup re-arm ─────────────────────────────

var (
	schedulerMu     sync.Mutex
	schedulerSvc    *cloud.Service[state]
	schedulerCancel context.CancelFunc
	schedulerDone   chan struct{}
	schedulerClient tasksclient.Client
	schedulerWorker tasksworker.Worker
)

// startFlowScheduler launches one background goroutine that waits for the
// shared embedded hanzoai/tasks engine, starts ONE org-agnostic worker on
// (ns="default", queue="flow-runs"), and re-arms all enabled scheduled flows
// from every org's durable flow store.
func startFlowScheduler(s *cloud.Service[state]) {
	stopFlowScheduler(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	schedulerMu.Lock()
	schedulerSvc = s
	schedulerCancel = cancel
	schedulerDone = done
	schedulerMu.Unlock()
	go func() {
		defer close(done)
		runFlowScheduler(ctx, s)
	}()
}

func runFlowScheduler(ctx context.Context, s *cloud.Service[state]) {
	eng := waitFlowTasks(ctx)
	if eng == nil || ctx.Err() != nil {
		return
	}
	cli, err := tasksclient.Dial(tasksclient.Options{
		Address:   eng.Address(),
		Namespace: flowScheduleNamespace,
		Identity:  "flow",
	})
	if err != nil {
		s.Log.Error("flow: dial shared tasks engine failed", "err", err)
		return
	}
	w := tasksworker.New(cli, flowTaskQueue, tasksworker.Options{
		Identity: "flow",
		Logger:   s.Log,
	})
	w.RegisterWorkflow(FlowDAGWorkflow)
	w.RegisterActivity(ExecuteFlowDAGActivity)
	if err := w.Start(); err != nil {
		cli.Close()
		s.Log.Error("flow: start shared flow-runs worker failed", "err", err)
		return
	}

	schedulerMu.Lock()
	if ctx.Err() != nil {
		schedulerMu.Unlock()
		w.Stop()
		cli.Close()
		return
	}
	schedulerClient = cli
	schedulerWorker = w
	schedulerMu.Unlock()

	armed, failed := rearmScheduledFlows(ctx, s, eng)
	s.Log.Info("flow: shared durable scheduler live",
		"namespace", flowScheduleNamespace,
		"task_queue", flowTaskQueue,
		"rearmed", armed,
		"failed", failed,
	)
}

// rearmScheduledFlows sweeps every org store (both hanzo-sql registry entries
// and local SQLite org/project shards) and idempotently re-arms every enabled
// flow that carries a valid cron/schedule trigger.
func rearmScheduledFlows(ctx context.Context, s *cloud.Service[state], eng *tasksengine.Embedded) (armed, failed int) {
	if s == nil || s.State.stores == nil || eng == nil {
		return 0, 0
	}
	seen := make(map[namespace.Namespace]bool)
	rearmStore := func(st *flowStore) {
		records, lerr := st.ListEnabledFlows(ctx)
		if lerr != nil {
			s.Log.Warn("flow: list enabled flows during startup rearm", "err", lerr)
			return
		}
		for _, rec := range records {
			cronExpr, _, serr := extractFlowSchedule(rec.Flow)
			if serr != nil {
				s.Log.Warn("flow: invalid schedule on enabled flow; skipping rearm",
					"org", rec.Org, "flow", rec.Flow.ID, "err", serr)
				failed++
				continue
			}
			if cronExpr == "" {
				continue
			}
			if aerr := armFlowSchedule(eng, rec.Org, rec.Flow.ID, cronExpr); aerr != nil {
				s.Log.Warn("flow: rearm schedule failed",
					"org", rec.Org, "flow", rec.Flow.ID, "err", aerr)
				failed++
				continue
			}
			armed++
		}
	}

	_ = s.State.stores.Sweep(ctx, func(ns namespace.Namespace, st *flowStore, err error) {
		seen[ns] = true
		if err != nil || st == nil {
			return
		}
		rearmStore(st)
	})

	// Local SQLite stores for apps/flow live at orgs/<slug>/projects/<project>/flow.db
	// (principal.OrgNamespace(org, principal.DefaultProject)). OrgStore.loadLocalPending
	// only scans orgs/<slug>/<subsystem>.db, so also discover project-scoped local DBs.
	if s.DataDir != "" {
		orgsDir := filepath.Join(s.DataDir, "orgs")
		if orgEnts, err := os.ReadDir(orgsDir); err == nil {
			for _, oe := range orgEnts {
				if !oe.IsDir() || strings.HasPrefix(oe.Name(), "_") {
					continue
				}
				projDir := filepath.Join(orgsDir, oe.Name(), "projects")
				projEnts, perr := os.ReadDir(projDir)
				if perr != nil {
					continue
				}
				for _, pe := range projEnts {
					if !pe.IsDir() {
						continue
					}
					dbPath := filepath.Join(projDir, pe.Name(), flowStoreSubsystem+".db")
					if _, serr := os.Stat(dbPath); serr != nil {
						continue
					}
					ns, nerr := principal.OrgOnServer("org/" + oe.Name() + "/" + pe.Name())
					if nerr != nil || seen[ns] {
						continue
					}
					seen[ns] = true
					st, ferr := s.State.stores.For(ns)
					if ferr != nil || st == nil {
						continue
					}
					rearmStore(st)
				}
			}
		}
	}
	return armed, failed
}

func stopFlowScheduler(ctx context.Context) {
	schedulerMu.Lock()
	cancel := schedulerCancel
	done := schedulerDone
	w := schedulerWorker
	cli := schedulerClient
	schedulerCancel = nil
	schedulerDone = nil
	schedulerWorker = nil
	schedulerClient = nil
	schedulerSvc = nil
	schedulerMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
	schedulerMu.Lock()
	if w == nil {
		w = schedulerWorker
		schedulerWorker = nil
	}
	if cli == nil {
		cli = schedulerClient
		schedulerClient = nil
	}
	schedulerMu.Unlock()
	if w != nil {
		w.Stop()
	}
	if cli != nil {
		cli.Close()
	}
}
