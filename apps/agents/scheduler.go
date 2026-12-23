package agents

// The long-running-agent scheduler: it invokes each long-running agent's run on
// its cron cadence, through the SAME runAgent path the HTTP handler uses —
// so a scheduled run is gated (fail-closed on the agent's OWN org balance),
// executed, recorded, and billed identically to an interactive one. There is no
// self-HTTP call: the endpoint's BEHAVIOR is the contract, and calling runAgent
// directly keeps ONE run path (no duplicated gate/meter, no re-crossing the
// identity boundary with a synthetic token).
//
// Cadence: one ticker fires every minute (cron's finest granularity). On each
// tick it loads the long-running work set and, for every agent whose schedule
// matches the current minute, launches a run — subject to two safety controls:
//
//   - Concurrency cap: at most maxConcurrentPerAgent in-flight runs per agent.
//     A slow model must never let cron stack unbounded goroutines for one agent.
//   - Exponential backoff: after a failed run (gate denial OR model error) an
//     agent is skipped for a growing number of ticks (1,2,4,… up to a cap), so a
//     persistently-failing or unfunded agent stops hammering commerce/the model.
//     A success resets the backoff.
//
// Its bookkeeping (backoff, concurrency) is in-memory and keyed by org/name: the
// scheduler is a per-process singleton owned by the mounted Service, torn down on
// Shutdown. What a minute ran is not: each due minute is claimed in the org's own
// store and the claim is shipped, fenced, before the run (claim), so one minute is
// one run and one fee across every pod that ticks it.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"hanzo.ai/account"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/coord"
	"hanzo.ai/cloud/sdk/meter"
	"hanzo.ai/namespace"
	luxlog "lux.network/log"
)

const (
	// tickInterval is cron's resolution. The ticker runs on its process's phase,
	// not the top of the minute; a minute runs once however many ticks, on however
	// many pods, land in it (claim).
	tickInterval = time.Minute
	// maxConcurrentPerAgent caps in-flight runs for ONE agent. A cron agent is
	// expected to complete within its period; 1 means "never overlap a run with
	// itself" (the safe default for periodic work). >1 would allow catch-up.
	maxConcurrentPerAgent = 1
	// maxBackoffTicks caps the exponential skip so a failing agent still retries
	// roughly hourly rather than backing off forever.
	maxBackoffTicks = 60
	// runTimeout bounds a single scheduled run so one stuck completion cannot pin
	// a concurrency slot indefinitely.
	runTimeout = 10 * time.Minute
	// reconcileInterval bounds how long an already-scanned empty org is skipped
	// before a discovery pass re-checks it. Local mutations (Store Create/Update/
	// Delete + OrgStore.AskedAt) and cross-replica mutations (coord.Relay) mark
	// the org dirty immediately; this is the safety net if a relay message is
	// lost or a database is edited out of band.
	reconcileInterval = 15 * time.Minute
	// schedRelaySubject is the coord.Relay subject used to notify peer replicas
	// whenever an org's scheduled long-running agents change.
	schedRelaySubject = "agents.sched"
)

// orgScan records when an org was last scanned and found to have zero scheduled
// long-running agents. tickAt tracks the scheduler's evaluation clock (for
// reconcileInterval) while wallAt tracks real wall-clock time right before the
// query (compared against OrgStore.AskedAt, which uses time.Now).
type orgScan struct {
	tickAt time.Time
	wallAt time.Time
}

// agentState is the per-agent runtime bookkeeping the scheduler keeps between
// ticks: how many runs are in flight, and the backoff countdown after failures.
type agentState struct {
	inFlight   int
	failstreak int // consecutive failures; drives the backoff window.
	skipRemain int // ticks still to skip before the next attempt.
	parsed     schedule
	parsedExpr string // the expression `parsed` was compiled from (recompile on change).
}

type scheduler struct {
	s      *cloud.Service[state]
	log    luxlog.Logger
	cancel context.CancelFunc // cancels the loop + all in-flight run contexts.

	mu         sync.Mutex
	states     map[string]*agentState        // key: org + "\x00" + name
	activeOrgs map[namespace.Namespace]uint64 // orgs with >=1 scheduled agent or pending re-check -> dirty generation
	scannedAt  map[namespace.Namespace]orgScan
	gen        uint64
	relaySend  func(string)
	relayStop  func()
	wg         sync.WaitGroup // tracks in-flight run goroutines for clean shutdown.

	// now is time.Now, overridable in tests for deterministic cron evaluation.
	now func() time.Time
	// tick, when non-nil, replaces the internal ticker so tests drive cadence.
	tickC <-chan time.Time
}

func newScheduler(s *cloud.Service[state], log luxlog.Logger) *scheduler {
	sc := &scheduler{
		s:          s,
		log:        log.New("component", "scheduler"),
		states:     map[string]*agentState{},
		activeOrgs: map[namespace.Namespace]uint64{},
		scannedAt:  map[namespace.Namespace]orgScan{},
		now:        time.Now,
	}
	if s != nil {
		s.State.activeSched.Store(sc)
		if s.Coord != nil {
			send, stop := coord.Relay(s.Coord, schedRelaySubject, sc.markOrgDirtyLocal)
			sc.relaySend = send
			sc.relayStop = stop
		}
	}
	return sc
}

// noteOrg records that org's scheduled long-running agents may have changed on
// this pod and broadcasts the org to peer replicas so whichever pod owns the
// org picks up the change on the very next tick without scanning idle orgs.
func (sc *scheduler) noteOrg(org string) {
	if sc == nil || org == "" {
		return
	}
	sc.markOrgDirtyLocal(org)
	sc.mu.Lock()
	send := sc.relaySend
	sc.mu.Unlock()
	if send != nil {
		send(org)
	}
}

func (sc *scheduler) markOrgDirtyLocal(org string) {
	if sc == nil || sc.s == nil || org == "" {
		return
	}
	ns, err := sc.s.State.namespaceFor(org)
	if err != nil {
		return
	}
	sc.mu.Lock()
	sc.gen++
	sc.activeOrgs[ns] = sc.gen
	delete(sc.scannedAt, ns)
	sc.mu.Unlock()
}

// start launches the scheduler loop in its own goroutine. Cancelled by stop().
func (sc *scheduler) start() {
	ctx, cancel := context.WithCancel(context.Background())
	sc.cancel = cancel
	sc.wg.Add(1)
	go sc.loop(ctx)
}

// stop halts the scheduler and waits for in-flight runs to drain BEFORE the
// caller closes the store — otherwise a run could InsertRun into a closed DB.
//
// Cancelling the loop context also cancels every in-flight run's derived
// context, so a run whose AIClient honors ctx returns promptly. The drain wait
// is bounded by the caller's shutdown ctx: if a run ignores cancellation and
// runs long (up to runTimeout), stop returns at the deadline rather than hanging
// SIGTERM. Idempotent.
func (sc *scheduler) stop(ctx context.Context) {
	sc.mu.Lock()
	stopRelay := sc.relayStop
	sc.relayStop = nil
	sc.relaySend = nil
	sc.mu.Unlock()
	if stopRelay != nil {
		stopRelay()
	}
	if sc.cancel == nil {
		return
	}
	sc.cancel()
	sc.cancel = nil

	done := make(chan struct{})
	go func() { sc.wg.Wait(); close(done) }()
	select {
	case <-done: // clean drain
	case <-ctx.Done():
		sc.log.Warn("scheduler drain timed out; in-flight runs may not have recorded",
			"err", ctx.Err())
	}
}

// loop is the cadence driver. It uses the injected tick channel in tests, else a
// real minute ticker. Each tick evaluates the whole long-running work set.
func (sc *scheduler) loop(ctx context.Context) {
	defer sc.wg.Done()
	tickC := sc.tickC
	if tickC == nil {
		t := time.NewTicker(tickInterval)
		defer t.Stop()
		tickC = t.C
	}
	sc.log.Info("scheduler started", "interval", tickInterval)
	for {
		select {
		case <-ctx.Done():
			sc.log.Info("scheduler stopped")
			return
		case <-tickC:
			sc.tick(ctx, sc.now())
		}
	}
}

// tick evaluates every long-running agent against the wall-clock minute now and
// launches the ones that are due, are not backed off, and have a free
// concurrency slot. It is separated from loop() so tests can invoke it directly.
func (sc *scheduler) tick(ctx context.Context, now time.Time) {
	agents, errs := sc.loadWorkSet(ctx, now)
	for _, err := range errs {
		// Per-org, non-fatal: the orgs that DID open still get their tick. A
		// silent skip here would look exactly like an agent that stopped being
		// scheduled, so every skipped org is named.
		sc.log.Warn("scheduler: list long-running failed", "err", err)
	}
	live := make(map[string]bool, len(agents))
	for _, a := range agents {
		key := stateKey(a.Org, a.Name)
		live[key] = true
		if sc.due(a, key, now) {
			sc.launch(ctx, a, key, now.UTC().Truncate(time.Minute))
		}
	}
	sc.pruneDeleted(live)
}

// loadWorkSet returns every scheduled long-running agent this replica owns
// without opening, migrating, or closing idle orgs on every minute tick.
//
// Active orgs (known to have >=1 scheduled agent or dirtied by a local or
// cross-replica write) are read through OrgStore.OpenOwned so their store
// handle stays warm in the cache with zero repeated locus.Use/Migrate churn.
// Orgs already scanned with zero scheduled agents are skipped until they are
// touched locally (Store write / OrgStore.AskedAt), notified from a peer
// replica (coord.Relay), or due for periodic reconciliation (reconcileInterval).
// Brand-new orgs and orgs previously owned by a peer replica have no scannedAt
// entry and are discovered immediately on the first tick this replica owns them.
func (sc *scheduler) loadWorkSet(ctx context.Context, now time.Time) ([]Agent, []error) {
	st := &sc.s.State
	type activeEntry struct {
		ns  namespace.Namespace
		gen uint64
	}
	sc.mu.Lock()
	active := make([]activeEntry, 0, len(sc.activeOrgs))
	for ns, gen := range sc.activeOrgs {
		active = append(active, activeEntry{ns: ns, gen: gen})
	}
	for ns, scan := range sc.scannedAt {
		if now.Sub(scan.tickAt) >= 2*reconcileInterval {
			delete(sc.scannedAt, ns)
		}
	}
	sc.mu.Unlock()

	sort.Slice(active, func(i, j int) bool {
		return active[i].ns.String() < active[j].ns.String()
	})

	var out []Agent
	var errs []error
	handled := make(map[namespace.Namespace]bool, len(active))

	for _, entry := range active {
		handled[entry.ns] = true
		wallStart := time.Now()
		sto, ok, err := st.openOwnedExisting(entry.ns)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok {
			sc.mu.Lock()
			if sc.activeOrgs[entry.ns] == entry.gen {
				delete(sc.activeOrgs, entry.ns)
				delete(sc.scannedAt, entry.ns)
			}
			sc.mu.Unlock()
			continue
		}
		rows, lerr := sto.ListLongRunning(ctx)
		if lerr != nil {
			errs = append(errs, lerr)
			continue
		}
		if len(rows) > 0 {
			out = append(out, rows...)
			continue
		}
		sc.mu.Lock()
		if sc.activeOrgs[entry.ns] == entry.gen {
			delete(sc.activeOrgs, entry.ns)
			sc.scannedAt[entry.ns] = orgScan{tickAt: now, wallAt: wallStart}
		}
		sc.mu.Unlock()
	}

	ferr := st.eachOwnedStoreWhere(func(ns namespace.Namespace) bool {
		if handled[ns] {
			return false
		}
		sc.mu.Lock()
		if _, isActive := sc.activeOrgs[ns]; isActive {
			sc.mu.Unlock()
			return true
		}
		scan, seen := sc.scannedAt[ns]
		sc.mu.Unlock()
		if !seen {
			return true
		}
		if now.Sub(scan.tickAt) >= reconcileInterval {
			return true
		}
		if asked := st.storeAskedAt(ns); !asked.IsZero() && asked.After(scan.wallAt) {
			return true
		}
		return false
	}, func(ns namespace.Namespace, sto *Store, err error) {
		if err != nil {
			errs = append(errs, err)
			return
		}
		if !st.stores.Owned(ns) {
			return // another replica schedules this org, or nobody can prove who does
		}
		wallStart := time.Now()
		sc.mu.Lock()
		beforeGen := sc.activeOrgs[ns]
		sc.mu.Unlock()
		rows, lerr := sto.ListLongRunning(ctx)
		if lerr != nil {
			errs = append(errs, lerr)
			return
		}
		if len(rows) > 0 {
			sc.mu.Lock()
			if sc.activeOrgs[ns] == 0 {
				sc.gen++
				sc.activeOrgs[ns] = sc.gen
			}
			delete(sc.scannedAt, ns)
			sc.mu.Unlock()
			out = append(out, rows...)
			return
		}
		sc.mu.Lock()
		if sc.activeOrgs[ns] == beforeGen {
			delete(sc.activeOrgs, ns)
			sc.scannedAt[ns] = orgScan{tickAt: now, wallAt: wallStart}
		}
		sc.mu.Unlock()
	})
	if ferr != nil {
		errs = append(errs, ferr)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Org != out[j].Org {
			return out[i].Org < out[j].Org
		}
		return out[i].Name < out[j].Name
	})
	return out, errs
}

// due decides, under a SINGLE lock acquisition, whether agent a should run this
// tick: it (re)compiles the cron on change, decrements a live backoff window,
// checks the cron against now and the per-agent concurrency slot, and — when it
// returns true — has already reserved the slot (inFlight++). All shared state
// (parsed cron, backoff, inFlight) is touched only while holding sc.mu, so there
// is no data race with the completion goroutine in launch().
func (sc *scheduler) due(a Agent, key string, now time.Time) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	st := sc.stateForLocked(key)

	// Recompile the cron only when the expression changed (edits via PATCH).
	if st.parsedExpr != a.Schedule {
		p, err := parseCron(a.Schedule)
		if err != nil {
			// Stored schedule is invalid (create/update validate, but a
			// hand-edited DB could carry garbage). Skip, don't crash.
			sc.log.Warn("scheduler: bad stored schedule, skipping",
				"org", a.Org, "agent", a.Name, "schedule", a.Schedule, "err", err)
			return false
		}
		st.parsed, st.parsedExpr = p, a.Schedule
	}

	if st.skipRemain > 0 { // in a backoff window — consume one tick.
		st.skipRemain--
		return false
	}
	if !st.parsed.matches(now) || st.inFlight >= maxConcurrentPerAgent {
		return false
	}
	st.inFlight++ // reserve the slot before launching.
	return true
}

// launch runs one scheduled invocation in its own goroutine, updating the
// agent's backoff/concurrency state on completion. The run is empty-input (a
// scheduled agent acts on its own instructions) and attributed to its service
// account when bound, else the synthetic scheduler actor.
func (sc *scheduler) launch(ctx context.Context, a Agent, key string, minute time.Time) {
	sc.wg.Go(func() {
		run, claimed := sc.claim(ctx, a, minute)
		if !claimed {
			sc.mu.Lock()
			sc.stateForLocked(key).inFlight--
			sc.mu.Unlock()
			return
		}
		runCtx, cancel := context.WithTimeout(withFiring(ctx, run), runTimeout)
		defer cancel()

		// Scheduled runs carry no HTTP request/IP; requestID/clientIP are empty. The
		// run is paid by residentPayer: the person who made the agent resident.
		r, gateErr := runAgent(sc.s, runCtx, a, "", nil, residentPayer(a), scheduledActor(a), "", "")

		ok := gateErr == nil && r.Status == "ok"
		sc.mu.Lock()
		st := sc.stateForLocked(key)
		st.inFlight--
		if ok {
			st.failstreakReset()
		} else {
			st.failstreakBump()
		}
		remain := st.skipRemain
		streak := st.failstreak
		sc.mu.Unlock()

		switch {
		case gateErr != nil:
			sc.log.Warn("scheduled run gated (not executed)",
				"org", a.Org, "agent", a.Name, "err", gateErr, "failstreak", streak, "backoffTicks", remain)
		case r.Status != "ok":
			sc.log.Warn("scheduled run errored",
				"org", a.Org, "agent", a.Name, "err", r.Error, "failstreak", streak, "backoffTicks", remain)
		default:
			sc.log.Info("scheduled run ok", "org", a.Org, "agent", a.Name, "durationMs", r.DurationMs)
		}
	})
}

// firingKey carries the run a due minute names to runAgent.
type firingKey struct{}

func withFiring(ctx context.Context, run string) context.Context {
	return context.WithValue(ctx, firingKey{}, run)
}

// firingOf is the run a due minute named, "" for a run no schedule started.
func firingOf(ctx context.Context) string {
	run, _ := ctx.Value(firingKey{}).(string)
	return run
}

// residentPayer is who pays for a resident agent's scheduled runs: the account
// stamped on it when it became long-running (Agent.Payer), the same one its
// resident hours bill (botRunning). An agent made resident before rows carried one
// is its org's own work, and its org's account pays, named on purpose.
func residentPayer(a Agent) account.Account {
	if p := account.Parse(a.Payer); !p.Zero() {
		return p // the account's own form, "<kind>:<subject>"
	}
	if a.Payer != "" {
		return account.PayerOf("", a.Payer) // a Subject, as Stamp writes it
	}
	return meter.PayerFor(a.Org, "")
}

// firingRun names the run one due minute of a's schedule makes. It is derived
// from the firing, so every pod that ticks that minute names the same run, and the
// run's fee, keyed on it, is taken once by the ledger.
func firingRun(a Agent, minute time.Time) string {
	sum := sha256.Sum256([]byte(a.Org + "\x00" + a.ID + "\x00" + strconv.FormatInt(minute.Unix(), 10)))
	return "run_" + hex.EncodeToString(sum[:16])
}

// claim takes one due minute of a's schedule for this pod, and names its run. The
// claim is a row in the org's own store, shipped fenced at the lease round
// (OrgStore.Sync) before the agent runs: a pod deposed by a handover has its ship
// refused, and a pod that ticks a minute already claimed — the new owner, or this
// pod after a restart — finds the claim on the copy it hydrated. A minute nobody
// can prove it owns does not run: the object store being down stops the run rather
// than doubling it.
func (sc *scheduler) claim(ctx context.Context, a Agent, minute time.Time) (string, bool) {
	st := &sc.s.State
	sto, err := st.storeFor(a.Org)
	if err != nil {
		sc.log.Warn("scheduler: store", "org", a.Org, "agent", a.Name, "err", err)
		return "", false
	}
	fresh, err := sto.ClaimFiring(ctx, a.ID, minute.Unix())
	if err != nil {
		sc.log.Warn("scheduler: claim", "org", a.Org, "agent", a.Name, "err", err)
		return "", false
	}
	if !fresh {
		return "", false // this minute already fired
	}
	ns, err := st.namespaceFor(a.Org)
	if err != nil {
		return "", false
	}
	if acked, err := st.stores.Sync(ns); err != nil || !acked {
		sc.log.Warn("scheduler: minute not run, this pod cannot prove it owns the org",
			"org", a.Org, "agent", a.Name, "acked", acked, "err", err)
		return "", false
	}
	return firingRun(a, minute), true
}

// stateForLocked returns (creating if needed) the runtime state for an agent
// key. The CALLER MUST hold sc.mu — every read/write of agentState fields is
// serialized by that one lock, so the scheduler has no data race between a tick
// deciding to run and a completion goroutine updating backoff/inFlight.
func (sc *scheduler) stateForLocked(key string) *agentState {
	st := sc.states[key]
	if st == nil {
		st = &agentState{}
		sc.states[key] = st
	}
	return st
}

// pruneDeleted drops runtime state for agents that no longer appear in the work
// set (deleted or switched to one-shot), but keeps any with a run still in
// flight so its completion bookkeeping lands on live state.
func (sc *scheduler) pruneDeleted(live map[string]bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for key, st := range sc.states {
		if !live[key] && st.inFlight == 0 {
			delete(sc.states, key)
		}
	}
}

// failstreakReset clears the failure streak and backoff after a success.
func (st *agentState) failstreakReset() { st.failstreak, st.skipRemain = 0, 0 }

// failstreakBump grows the failure streak and sets the next backoff window to
// 2^(streak-1) ticks, capped — 1,2,4,8,… minutes between retries.
func (st *agentState) failstreakBump() {
	st.failstreak++
	// guard the shift; 2^30 >> cap.
	skip := min(1<<uint(min(st.failstreak-1, 30)), maxBackoffTicks)
	st.skipRemain = skip
}

// stateKey namespaces runtime state by org+name. The NUL separator can never
// appear in either (nameRE + org validation forbid it), so keys are injective.
func stateKey(org, name string) string { return org + "\x00" + name }

// scheduledActor is the audit-trail Actor for a scheduled run. It is ALWAYS
// prefixed "scheduler" so a scheduled run can never masquerade as a validated
// interactive principal (org/sub). When the agent carries a service-account id
// it is appended as an UNVERIFIED hint (Red LOW-2): the id is client-supplied on
// create and not yet checked against IAM (that is the service-account keystone),
// so it must be clearly non-authoritative, not the bare "principal". Once IAM
// agent service accounts land, this becomes a verified identity.
func scheduledActor(a Agent) string {
	if sa := strings.TrimSpace(a.ServiceAccountID); sa != "" {
		return schedulerActor + ":" + a.Org + "/" + a.Name + " (sa:" + sa + " unverified)"
	}
	return schedulerActor + ":" + a.Org + "/" + a.Name
}
