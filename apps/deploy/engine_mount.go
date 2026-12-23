// engine_mount.go wires the embedded gitops-engine (source_git.go) into the
// /v1/deploy surface: CR-driven multi-universe GitOps reconciliation from
// apps.hanzo.ai/v1alpha1 Application CRs, leader-elected via coord.RunAsLeader,
// event-driven on git pushes, and SuperAdmin-gated on POST /v1/deploy/reconcile.
//
// Each universe (hanzo, lux, zoo) declares and manages strictly its own
// Application CRs and AppProject fences — zero new env vars, zero cross-universe
// lumping. Fail-safe: the whole path is gated by the existing
// DEPLOY_ENGINE_ENABLED (default off).

package deploy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/coord"
	"hanzo.ai/cloud/sdk/env"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"zap-proto.io/zip"

	synccommon "github.com/hanzoai/cd/gitops-engine/pkg/sync/common"
)

const (
	deployReconcileLease = "deploy:gitops-reconcile"
	deployTriggerSubject = "deploy.reconcile.trigger"
	engineResyncInterval = 5 * time.Minute
)

func init() {
	coord.Fence(deployReconcileLease)
}

// Existing engine config (zero new env vars). When the cluster serves
// applications.apps.hanzo.ai CRs, those CRs drive every source; the env defaults
// remain solely as the single-source fallback when no Application CRs exist.
func engineEnabled() bool { return env.Or("DEPLOY_ENGINE_ENABLED", "") == "true" }
func enginePrune() bool   { return env.Or("DEPLOY_ENGINE_PRUNE", "") == "true" }

// pruneFuse bounds a single reconcile's deletions (RED HIGH-1). Conservative
// defaults: at most 10 objects OR 20% of the managed set, whichever is smaller,
// unless explicitly raised. A silent empty/partial render trips the fuse instead
// of sweeping the fleet.
func pruneFuse() PruneFuse {
	return PruneFuse{
		MaxDeletions: env.Int("DEPLOY_ENGINE_PRUNE_MAX", 10),
		MaxRatio:     env.Float("DEPLOY_ENGINE_PRUNE_MAX_RATIO", 0.20),
	}
}
func engineRepo() string {
	return env.Or("DEPLOY_ENGINE_REPO", "https://github.com/hanzoai/universe")
}
func engineRef() string       { return env.Or("DEPLOY_ENGINE_REF", "main") }
func enginePath() string      { return env.Or("DEPLOY_ENGINE_PATH", "infra/k8s/operator/crs") }
func engineInstance() string  { return env.Or("DEPLOY_ENGINE_INSTANCE", "universe") }
func engineDefaultNS() string { return env.Or("DEPLOY_ENGINE_NAMESPACE", "hanzo") }

func fallbackSourceSpec() SourceSpec {
	return SourceSpec{
		Name:             engineInstance(),
		Repo:             engineRepo(),
		Ref:              engineRef(),
		Path:             enginePath(),
		Namespace:        engineDefaultNS(),
		Prune:            enginePrune(),
		DirectoryRecurse: true,
	}
}

// reconcileTrigger coalesces burst push/source triggers into a single wakeup for
// coord.RunAsLeader so repeated pushes to the same repo never queue redundant
// reconciles.
type reconcileTrigger struct {
	mu      sync.Mutex
	repos   map[string]string   // normalized owner/repo -> ref ("" = any ref)
	sources map[string]struct{} // explicit source names
	wake    chan struct{}        // buffered(1), signaled via coord.Wake
}

func newReconcileTrigger() *reconcileTrigger {
	return &reconcileTrigger{
		repos:   map[string]string{},
		sources: map[string]struct{}{},
		wake:    make(chan struct{}, 1),
	}
}

// enqueueRepo records a push for repoURL (deduplicated by normalized repo key)
// and wakes the leader loop. Returns false if repoURL normalizes to empty.
func (t *reconcileTrigger) enqueueRepo(repoURL, ref string) bool {
	key := normalizeRepoKey(repoURL)
	if key == "" {
		return false
	}
	branch := normalizeBranch(ref)
	t.mu.Lock()
	if prev, ok := t.repos[key]; ok {
		// Multiple branches pushed before drain -> widen to any ref for this repo.
		if prev != branch {
			t.repos[key] = ""
		}
	} else {
		t.repos[key] = branch
	}
	t.mu.Unlock()
	coord.Wake(t.wake)
	return true
}

// enqueueSources records explicit source names (deduplicated) and wakes the loop.
func (t *reconcileTrigger) enqueueSources(names ...string) int {
	added := 0
	t.mu.Lock()
	for _, n := range names {
		n = strings.TrimSpace(n)
		if n == "" {
			continue
		}
		if _, exists := t.sources[n]; !exists {
			t.sources[n] = struct{}{}
			added++
		}
	}
	t.mu.Unlock()
	if len(names) > 0 {
		coord.Wake(t.wake)
	}
	return added
}

// drain atomically returns the deduplicated pending repos and explicit sources.
func (t *reconcileTrigger) drain() (repos map[string]string, sources []string) {
	t.mu.Lock()
	if len(t.repos) > 0 {
		repos = t.repos
		t.repos = map[string]string{}
	}
	if len(t.sources) > 0 {
		sources = make([]string, 0, len(t.sources))
		for n := range t.sources {
			sources = append(sources, n)
		}
		sort.Strings(sources)
		t.sources = map[string]struct{}{}
	}
	t.mu.Unlock()
	return repos, sources
}

// matchTriggeredSources selects automated sources matching the drained push
// triggers. When both repos and explicit names are empty (safety timer wakeup),
// all automated sources are returned.
func matchTriggeredSources(all []SourceSpec, repos map[string]string, names []string) []SourceSpec {
	if len(repos) == 0 && len(names) == 0 {
		out := make([]SourceSpec, 0, len(all))
		for _, sp := range all {
			if sp.Automated {
				out = append(out, sp)
			}
		}
		return out
	}
	wantName := make(map[string]bool, len(names))
	for _, n := range names {
		wantName[n] = true
	}
	var out []SourceSpec
	for _, sp := range all {
		if wantName[sp.Name] {
			out = append(out, sp)
			continue
		}
		if !sp.Automated {
			continue
		}
		if branch, ok := repos[normalizeRepoKey(sp.Repo)]; ok {
			if branch == "" || normalizeBranch(sp.Ref) == "" || branch == normalizeBranch(sp.Ref) {
				out = append(out, sp)
			}
		}
	}
	return out
}

// embeddedSourceState records the embedded engine's last reconcile outcome for
// one source so GET /v1/deploy/gitops serves live status with zero hanzocd pods.
type embeddedSourceState struct {
	spec         SourceSpec
	revision     string
	sync         string
	health       string
	reconciledAt string
	resources    int
	operation    *GitOpsOperation
	history      []GitOpsDeploy
	nextID       int64
}

type sourceSyncFunc func(ctx context.Context, spec SourceSpec, fuse PruneFuse) (*reconcileReport, error)

// engineController owns the embedded reconciler's trigger queue, background
// leader loop, and recorded per-source status.
type engineController struct {
	trigger *reconcileTrigger
	runSync sourceSyncFunc // nil uses syncSourceDefault; overridable in tests

	mu      sync.RWMutex
	records map[string]*embeddedSourceState

	lifeMu    sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{}
	unsubBus  func()
	busCoord  *coord.Coord
	lifecycle bool
}

func newEngineController() *engineController {
	return &engineController{
		trigger: newReconcileTrigger(),
		records: map[string]*embeddedSourceState{},
	}
}

var (
	activeEngineMu    sync.RWMutex
	activeEngine      *engineController
	lifecycleSubOnce  sync.Once
)

func setActiveEngine(ec *engineController) {
	activeEngineMu.Lock()
	activeEngine = ec
	activeEngineMu.Unlock()
}

func getActiveEngine() *engineController {
	activeEngineMu.RLock()
	ec := activeEngine
	activeEngineMu.RUnlock()
	return ec
}

func ensureLifecycleSubscriber() {
	lifecycleSubOnce.Do(func() {
		cloud.RegisterLifecycleSubscriber(func(_ context.Context, ev cloud.LifecycleEvent) {
			if ev.Kind != cloud.LifecyclePushLanded || ev.Repo == "" {
				return
			}
			repo := ev.Repo
			if ev.Org != "" {
				repo = ev.Org + "/" + ev.Repo
			}
			TriggerSourceWithRef(repo, ev.Branch)
		})
	})
}

// TriggerSource notifies the embedded GitOps reconciler that repoURL received a
// push so matching automated Application CRs reconcile immediately instead of
// waiting for the safety resync interval. Safe to call from apps/git push hooks
// or webhooks; returns true if accepted.
func TriggerSource(repoURL string) bool {
	return TriggerSourceWithRef(repoURL, "")
}

// TriggerSourceWithRef is TriggerSource scoped to a pushed branch/ref.
func TriggerSourceWithRef(repoURL, ref string) bool {
	ec := getActiveEngine()
	if ec == nil {
		return false
	}
	return ec.notifyRepo(repoURL, ref, true)
}

type busTriggerPayload struct {
	Repo string `json:"repo"`
	Ref  string `json:"ref,omitempty"`
}

func (ec *engineController) notifyRepo(repoURL, ref string, broadcast bool) bool {
	if !ec.trigger.enqueueRepo(repoURL, ref) {
		return false
	}
	if broadcast {
		ec.lifeMu.Lock()
		c := ec.busCoord
		ec.lifeMu.Unlock()
		if c != nil && c.Shared() {
			if raw, err := json.Marshal(busTriggerPayload{Repo: normalizeRepoKey(repoURL), Ref: normalizeBranch(ref)}); err == nil {
				_ = c.Publish(deployTriggerSubject, raw)
			}
		}
	}
	return true
}

func (ec *engineController) sync(ctx context.Context, spec SourceSpec, fuse PruneFuse) (*reconcileReport, error) {
	if ec.runSync != nil {
		return ec.runSync(ctx, spec, fuse)
	}
	return syncSourceDefault(ctx, spec, fuse)
}

func (ec *engineController) recordRun(spec SourceSpec, report *reconcileReport, runErr error, automated bool, startedAt, finishedAt time.Time) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	st := ec.records[spec.Name]
	if st == nil {
		st = &embeddedSourceState{}
		ec.records[spec.Name] = st
	}
	st.spec = spec
	started := startedAt.UTC().Format(time.RFC3339)
	finished := finishedAt.UTC().Format(time.RFC3339)
	st.reconciledAt = finished

	if runErr != nil {
		st.sync = "OutOfSync"
		if st.health == "" {
			st.health = "Degraded"
		}
		st.operation = &GitOpsOperation{
			Phase:      "Failed",
			Message:    runErr.Error(),
			StartedAt:  started,
			FinishedAt: finished,
		}
		return
	}
	st.revision = report.Revision
	st.resources = report.Declared
	phase := "Succeeded"
	msg := fmt.Sprintf("successfully synced (%d synced, %d pruned)", report.Synced, report.Pruned)
	st.sync = "Synced"
	st.health = "Healthy"
	if report.Failed > 0 {
		phase = "Failed"
		msg = fmt.Sprintf("partial sync: %d/%d resource(s) failed", report.Failed, report.Declared)
		st.sync = "OutOfSync"
		st.health = "Degraded"
	}
	st.operation = &GitOpsOperation{
		Phase:      phase,
		Message:    msg,
		StartedAt:  started,
		FinishedAt: finished,
		Revision:   report.Revision,
	}
	st.nextID++
	entry := GitOpsDeploy{
		ID:         st.nextID,
		Revision:   report.Revision,
		StartedAt:  started,
		DeployedAt: finished,
		Automated:  automated,
	}
	st.history = append([]GitOpsDeploy{entry}, st.history...)
	if len(st.history) > gitOpsHistoryMax {
		st.history = st.history[:gitOpsHistoryMax]
	}
}

func (ec *engineController) snapshot() []embeddedSourceState {
	if ec == nil {
		return nil
	}
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	out := make([]embeddedSourceState, 0, len(ec.records))
	for _, st := range ec.records {
		cp := *st
		if st.operation != nil {
			op := *st.operation
			cp.operation = &op
		}
		if len(st.history) > 0 {
			cp.history = append([]GitOpsDeploy(nil), st.history...)
		}
		out = append(out, cp)
	}
	return out
}

func (st embeddedSourceState) toGitOpsApp() GitOpsApp {
	ns := st.spec.CRNamespace
	if ns == "" {
		ns = st.spec.Namespace
	}
	hist := st.history
	if hist == nil {
		hist = []GitOpsDeploy{}
	}
	return GitOpsApp{
		Name:           st.spec.Name,
		Namespace:      ns,
		Project:        st.spec.Project,
		RepoURL:        st.spec.Repo,
		Path:           st.spec.Path,
		TargetRevision: st.spec.Ref,
		Revision:       st.revision,
		Sync:           st.sync,
		Health:         st.health,
		ReconciledAt:   st.reconciledAt,
		Automated:      st.spec.Automated,
		SelfHeal:       st.spec.SelfHeal,
		Resources:      st.resources,
		Operation:      st.operation,
		History:        hist,
	}
}

// startReconciler wires the event-driven, leader-elected GitOps reconciler into
// the deploy subsystem lifecycle and stops it cleanly on app.OnShutdown.
// Inert unless DEPLOY_ENGINE_ENABLED=true.
func startReconciler(app cloud.Router, s *cloud.Service[state]) {
	ec := s.State.engine
	if ec == nil {
		return
	}
	setActiveEngine(ec)
	ensureLifecycleSubscriber()
	if !engineEnabled() {
		return
	}
	ec.start(context.Background(), s)
	if app != nil {
		app.OnShutdown(func(sdCtx context.Context) error {
			ec.stop(sdCtx)
			return nil
		})
	}
}

func (ec *engineController) start(parent context.Context, s *cloud.Service[state]) {
	ec.lifeMu.Lock()
	if ec.cancel != nil {
		ec.lifeMu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	ec.cancel = cancel
	ec.done = done
	ec.busCoord = s.Coord
	if s.Coord != nil && s.Coord.Shared() {
		ec.unsubBus = s.Coord.Subscribe(deployTriggerSubject, func(_ string, payload []byte) {
			var p busTriggerPayload
			if err := json.Unmarshal(payload, &p); err == nil && p.Repo != "" {
				ec.notifyRepo(p.Repo, p.Ref, false)
			}
		}, nil)
	}
	ec.lifeMu.Unlock()

	go func() {
		defer close(done)
		coord.RunAsLeader(runCtx, s.Coord, deployReconcileLease, ec.trigger.wake, engineResyncInterval, func(lctx context.Context) {
			ec.runScheduledPass(lctx, s)
		})
	}()
}

func (ec *engineController) stop(ctx context.Context) {
	if ec == nil {
		return
	}
	ec.lifeMu.Lock()
	cancel := ec.cancel
	done := ec.done
	unsub := ec.unsubBus
	ec.cancel = nil
	ec.done = nil
	ec.unsubBus = nil
	ec.lifeMu.Unlock()

	if unsub != nil {
		unsub()
	}
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
}

// Shutdown stops the active embedded reconciler cleanly. Idempotent.
func Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ec := getActiveEngine(); ec != nil {
		ec.stop(ctx)
	}
	return nil
}

func (ec *engineController) runScheduledPass(ctx context.Context, s *cloud.Service[state]) {
	repos, names := ec.trigger.drain()
	all, _, err := discoverSources(ctx, s.State.dyn)
	if err != nil {
		s.Log.Warn("deploy engine: discover Application CRs failed", "err", err)
		return
	}
	targets := matchTriggeredSources(all, repos, names)
	if len(targets) == 0 {
		return
	}
	fuse := pruneFuse()
	for _, sp := range targets {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		report, err := ec.sync(ctx, sp, fuse)
		ec.recordRun(sp, report, err, true, started, time.Now())
		if err != nil {
			s.Log.Warn("deploy engine auto-reconcile failed", "source", sp.Name, "repo", sp.Repo, "err", err)
			continue
		}
		s.Log.Info("deploy engine auto-reconcile", "source", sp.Name, "revision", report.Revision,
			"declared", report.Declared, "synced", report.Synced, "pruned", report.Pruned, "failed", report.Failed)
	}
}

// registerEngineRoutes adds the engine (write) op alongside the existing
// read/visualize routes. Called from routes() in deploy.go.
//
// It is declared ABSOLUTELY on the concrete *zip.App rather than on a group: this
// file builds no group of its own, and cmd/zipdoc resolves a prefix it can READ
// in the file it is generating from — the same form the health probe beside it
// takes (routes(), deploy.go). Declared on the `cloud.Router` interface instead,
// zipdoc refuses outright and the op ships with no prose.
func registerEngineRoutes(app cloud.Router, s *cloud.Service[state]) {
	app.Group("/v1/deploy/reconcile").Post("", ops{s: s}.reconcile)
}

// reconcileRequest optionally narrows a reconcile to one named Application CR.
type reconcileRequest struct {
	// Source names a single discovered Application CR to reconcile (query `?source=`
	// or JSON field). Empty reconciles every local Application CR discovered from
	// the cluster, or the single-source fallback when none are declared.
	Source string `query:"source" json:"source,omitempty"`
}

// RunDeployReconcile renders the declared Application CR sources (or the single
// fallback source when no Application CRs exist) and applies them to the cluster.
//
// It discovers each universe's own apps.hanzo.ai/v1alpha1 Application CRs from
// the cluster, renders each git source at its target revision, enforces its
// AppProject namespace fence, PruneFuse, and self-update protection guard
// (Deployment/hanzo-cloud and kube-system are never pruned), and runs three-way
// server-side apply. Passing `source` reconciles that single Application CR;
// omitting it reconciles all discovered local Application CRs and returns both
// the aggregated totals and per-source reports.
//
// SuperAdmin-only and fail-closed, with the gate INSIDE the op because a typed op
// is also reached by POST /mcp and by the by-name call plane, where no route
// middleware runs. A deployment with the engine switched off, or with no usable
// cluster config, answers 503; an unknown `source` is 404; a failure to start,
// render or sync is a 502.
func (o ops) reconcile(ctx context.Context, in *reconcileRequest) (*reconcileReport, error) {
	if _, err := superAdminOf(ctx); err != nil {
		return nil, err
	}
	if !engineEnabled() {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "deploy engine disabled (set DEPLOY_ENGINE_ENABLED=true)")
	}
	ec := o.s.State.engine
	if ec == nil {
		ec = newEngineController()
	}

	var wantSource string
	if in != nil {
		wantSource = strings.TrimSpace(in.Source)
	}

	discovered, _, err := discoverSources(ctx, o.s.State.dyn)
	if err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "engine: discover Application CRs: %v", err)
	}

	var targets []SourceSpec
	if wantSource != "" {
		for _, sp := range discovered {
			if sp.Name == wantSource {
				targets = append(targets, sp)
				break
			}
		}
		if len(targets) == 0 && len(discovered) == 0 && wantSource == engineInstance() {
			targets = append(targets, fallbackSourceSpec())
		}
		if len(targets) == 0 {
			return nil, zip.Errorf(http.StatusNotFound, "engine: source %q not found", wantSource)
		}
	} else if len(discovered) > 0 {
		targets = discovered
	} else {
		targets = []SourceSpec{fallbackSourceSpec()}
	}

	fuse := pruneFuse()
	if len(targets) == 1 {
		sp := targets[0]
		started := time.Now()
		report, err := ec.sync(ctx, sp, fuse)
		ec.recordRun(sp, report, err, false, started, time.Now())
		if err != nil {
			return nil, err
		}
		o.s.Log.Info("deploy engine reconcile", "source", sp.Name, "revision", report.Revision,
			"objects", report.Declared, "synced", report.Synced, "pruned", report.Pruned,
			"failed", report.Failed, "prune", report.Prune)
		return report, nil
	}

	agg := reconcileReport{
		Instance: "hanzo-cd",
		Results:  make([]appliedResource, 0),
		Sources:  make([]reconcileReport, 0, len(targets)),
	}
	for _, sp := range targets {
		started := time.Now()
		report, err := ec.sync(ctx, sp, fuse)
		ec.recordRun(sp, report, err, false, started, time.Now())
		if err != nil {
			agg.Failed++
			agg.Results = append(agg.Results, appliedResource{
				Message:  err.Error(),
				Resource: "apps.hanzo.ai/v1alpha1/Application/" + sp.CRNamespace + "/" + sp.Name,
				Status:   string(synccommon.ResultCodeSyncFailed),
			})
			agg.Sources = append(agg.Sources, reconcileReport{
				Failed:   1,
				Instance: sp.Instance(),
				Name:     sp.Name,
				Prune:    sp.Prune,
				Results: []appliedResource{{
					Message:  err.Error(),
					Resource: "apps.hanzo.ai/v1alpha1/Application/" + sp.CRNamespace + "/" + sp.Name,
					Status:   string(synccommon.ResultCodeSyncFailed),
				}},
				Source: reconcileSource{Path: sp.Path, Ref: sp.Ref, Repo: sp.Repo},
			})
			continue
		}
		report.Name = sp.Name
		agg.Declared += report.Declared
		agg.Synced += report.Synced
		agg.Pruned += report.Pruned
		agg.Failed += report.Failed
		agg.Prune = agg.Prune || report.Prune
		agg.Results = append(agg.Results, report.Results...)
		agg.Sources = append(agg.Sources, *report)
	}
	o.s.Log.Info("deploy engine multi-source reconcile", "sources", len(targets),
		"objects", agg.Declared, "synced", agg.Synced, "pruned", agg.Pruned, "failed", agg.Failed)
	return &agg, nil
}

func syncSourceDefault(ctx context.Context, sp SourceSpec, fuse PruneFuse) (*reconcileReport, error) {
	cfg, err := engineRestConfig()
	if err != nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "engine: kube config: %v", err)
	}

	instance := sp.Instance()
	rec := newReconciler(cfg, sp.watchNamespaces(), instance, logr.Discard())
	stop, err := rec.run()
	if err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "engine start: %v", err)
	}
	defer stop()
	// Let the informer cache warm before the first sync so live state is known.
	select {
	case <-time.After(2 * time.Second):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	objs, revision, err := newSourceWithFilter(sp.Repo, sp.Ref, sp.Path, sp.dirFilter()).render(ctx)
	if err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "engine: render source: %v", err)
	}
	if err := validateAllowedNamespaces(sp, objs); err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "engine: %v", err)
	}

	results, err := rec.reconcile(ctx, objs, revision, sp.Namespace, sp.Prune, fuse)
	if err != nil {
		return nil, zip.Errorf(http.StatusBadGateway, "engine: sync: %v", err)
	}

	report := reconcileReport{
		Declared: len(objs),
		Instance: instance,
		Prune:    sp.Prune,
		Results:  make([]appliedResource, 0, len(results)),
		Revision: revision,
		Source:   reconcileSource{Path: sp.Path, Ref: sp.Ref, Repo: sp.Repo},
	}
	for _, rr := range results {
		switch rr.Status {
		case synccommon.ResultCodeSynced:
			report.Synced++
		case synccommon.ResultCodePruned:
			report.Pruned++
		case synccommon.ResultCodeSyncFailed:
			report.Failed++
		}
		report.Results = append(report.Results, appliedResource{
			Message:  rr.Message,
			Resource: rr.ResourceKey.String(),
			Status:   string(rr.Status),
		})
	}
	return &report, nil
}

// reconcileReport is one engine run, as the answer carries it.
//
// Its fields are declared in ALPHABETICAL json-tag order, and that is load
// bearing rather than tidy: this shape replaced a map[string]any, encoding/json
// writes a map's keys sorted and a struct's fields in declaration order, so any
// other order would move the bytes on a route whose job is to report a live
// cluster mutation. TestReconcileReportIsByteIdenticalToTheMapItReplaced asserts
// the marshalled BYTES rather than an equal value, which is what proves it.
type reconcileReport struct {
	// Declared is how many objects the rendered source declares — the denominator
	// the three outcome counts below are read against. Zero means the render
	// produced nothing, which trips the prune fuse rather than sweeping the fleet.
	Declared int `json:"declared"`
	// Failed is how many objects the apply could not reconcile. Non-zero is a
	// PARTIAL run reported at 200: the engine applied what it could and each
	// failure names itself in Results, so a caller reads this number rather than
	// the status code to learn whether the fleet matches the source.
	Failed int `json:"failed"`
	// Instance is the tracking id this run stamps on everything it manages, so a
	// later run can tell the objects it owns from objects another instance
	// declares (`hanzo-cd:<name>` for discovered Application CRs).
	Instance string `json:"instance"`
	// Name is the Application CR name when this report is an entry in a
	// multi-source reconcile summary. Omitted for single-source answers.
	Name string `json:"name,omitempty"`
	// Prune reports whether DELETION was enabled for this run. False means an
	// object the source no longer declares was left alone rather than removed, so
	// a zero Pruned below means "nothing to delete" only when this is true.
	Prune bool `json:"prune"`
	// Pruned is how many live objects this run DELETED because the source no
	// longer declares them. Always 0 when Prune is false.
	Pruned int `json:"pruned"`
	// Results is one entry per object the run acted on, in the order the engine
	// applied them. Empty (never null) when the run reconciled nothing.
	Results []appliedResource `json:"results"`
	// Revision is the source commit this run applied, as the source resolved it —
	// a git commit SHA, not an image tag. It is what an operator cites when asking
	// what the cluster was last made to match.
	Revision string `json:"revision"`
	// Source is the git coordinate the run rendered. It is this deployment's own
	// configuration echoed back, never a request parameter, and it is reported so
	// a reader of the answer knows WHICH tree the revision names.
	Source reconcileSource `json:"source"`
	// Sources holds per-Application reports when a reconcile run covers multiple
	// discovered Application CRs. Omitted for single-source runs.
	Sources []reconcileReport `json:"sources,omitempty"`
	// Synced is how many objects the run applied successfully.
	Synced int `json:"synced"`
}

// reconcileSource is the git coordinate one engine run rendered. Alphabetical for
// the reason reconcileReport is: it replaced a nested map.
type reconcileSource struct {
	// Path is the directory WITHIN the repository that is rendered — everything
	// outside it is not this plane's desired state and is never applied.
	Path string `json:"path"`
	// Ref is the branch or tag the revision was resolved from.
	Ref string `json:"ref"`
	// Repo is the clone URL of the repository holding the desired state.
	Repo string `json:"repo"`
}

// appliedResource is what one engine run did to ONE cluster object. Alphabetical,
// for the reason reconcileReport is.
type appliedResource struct {
	// Message is the engine's own sentence about this object — the apiserver's
	// refusal on a failure, and typically empty on success. It is for a human
	// reading a failed run, not a value to branch on.
	Message string `json:"message"`
	// Resource identifies the object as group/version/kind/namespace/name, the
	// engine's own key. It is stable across runs, so two reports can be diffed on
	// it.
	Resource string `json:"resource"`
	// Status is what happened to this object, from the engine's closed
	// vocabulary: `Synced` (applied), `Pruned` (deleted because the source no
	// longer declares it), `SyncFailed` (refused — read Message) and
	// `PruneSkipped` (deletion was declined). It is the per-object detail behind
	// the report's counts.
	Status string `json:"status"`
}

// engineAccount is the Kubernetes account every engine read and write is made as. The
// rights to deploy belong to it (universe: infra/k8s/rbac/cd-application-controller.yaml,
// with the admission policy that admits only declared workloads), never to the account
// this internet-facing process runs under. That one holds a single right here: to
// impersonate this account.
const engineAccount = "system:serviceaccount:hanzo-cd:hanzocd-application-controller"

// asEngineAccount returns cfg acting as engineAccount. A cluster that does not grant the
// impersonation refuses every call, so nothing falls back to this process's own rights.
func asEngineAccount(cfg *rest.Config) *rest.Config {
	out := rest.CopyConfig(cfg)
	out.Impersonate = rest.ImpersonationConfig{UserName: engineAccount}
	return out
}

// engineRestConfig builds a rest.Config from the in-cluster service account, acting as
// engineAccount, and falls back to KUBECONFIG as itself for local/dev — the same cluster
// newClients() (deploy.go) talks to.
func engineRestConfig() (*rest.Config, error) {
	cfg, err := rest.InClusterConfig()
	if err == nil {
		cfg = asEngineAccount(cfg)
	} else {
		cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{})
		cfg, err = cc.ClientConfig()
		if err != nil {
			return nil, err
		}
	}
	cfg.UserAgent = userAgent
	return cfg, nil
}
