package agents

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/coord/coordtest"
	luxlog "lux.network/log"
)

// TestSchedulerSteadyStateSkipsEmptyOrgsWithoutLRUThrash proves that when a
// deployment holds many orgs exceeding CLOUD_OPEN_STORES, steady-state minute
// ticks do not reopen or thrash the OrgStore cache for orgs with zero scheduled
// long-running agents, while active scheduled orgs continue firing every minute.
func TestSchedulerSteadyStateSkipsEmptyOrgsWithoutLRUThrash(t *testing.T) {
	t.Setenv("CLOUD_OPEN_STORES", "4")
	dir := t.TempDir()

	var opens atomic.Int32
	s := &cloud.Service[state]{
		Log: luxlog.NewNoOpLogger(),
		State: state{
			ai: &countingAI{},
		},
	}
	s.State.stores = cloud.NewOrgStore[*Store](cloud.Base{DataDir: dir}, "agents", func(db *sql.DB) (*Store, error) {
		opens.Add(1)
		return s.State.openStore(db)
	})
	t.Cleanup(func() { _ = s.State.stores.CloseAll() })

	ctx := context.Background()
	// Seed 1 active org with a scheduled long-running agent and 15 empty/one-shot orgs
	// (4x the CLOUD_OPEN_STORES=4 bound).
	if err := storeOf(t, &s.State, "active").Create(ctx, longRunning("active", "cron", "* * * * *")); err != nil {
		t.Fatalf("seed active: %v", err)
	}
	for i := range 15 {
		org := fmt.Sprintf("idle-%02d", i)
		if err := storeOf(t, &s.State, org).Create(ctx, mk(org, "one-shot")); err != nil {
			t.Fatalf("seed %s: %v", org, err)
		}
	}

	// Simulate a cold process restart (fresh OrgStore over the same data dir)
	// so none of the 16 orgs start warm in byNS.
	_ = s.State.stores.CloseAll()
	opens.Store(0)
	s.State.stores = cloud.NewOrgStore[*Store](cloud.Base{DataDir: dir}, "agents", func(db *sql.DB) (*Store, error) {
		opens.Add(1)
		return s.State.openStore(db)
	})
	t.Cleanup(func() { _ = s.State.stores.CloseAll() })

	ai := s.State.ai.(*countingAI)
	sc := newScheduler(s, luxlog.NewNoOpLogger())
	t.Cleanup(func() { sc.stop(context.Background()) })

	// Cold-start tick discovers all 16 orgs and runs the 1 active scheduled agent.
	base := at(t, "2026-07-01 12:00")
	sc.tick(ctx, base)
	sc.wg.Wait()
	if ai.count() != 1 {
		t.Fatalf("cold-start tick should fire active agent once, got %d", ai.count())
	}
	coldOpens := opens.Load()
	if coldOpens != 16 {
		t.Fatalf("cold-start tick opened %d stores, want 16", coldOpens)
	}

	// Run 10 consecutive steady-state ticks (minutes 12:01..12:10).
	// The 15 empty orgs must NOT be reopened; the 1 active org fires every minute.
	for m := 1; m <= 10; m++ {
		sc.tick(ctx, base.Add(time.Duration(m)*time.Minute))
		sc.wg.Wait()
		want := int32(m + 1)
		if ai.count() != want {
			t.Fatalf("minute +%d: ai count = %d, want %d", m, ai.count(), want)
		}
	}
	if extraOpens := opens.Load() - coldOpens; extraOpens != 0 {
		t.Fatalf("steady-state ticks triggered %d store re-opens (LRU thrash); want 0", extraOpens)
	}
}

// TestSchedulerDiscoversNewScheduleLocallyAndDemotesOnDelete proves that an org
// previously scanned as empty is immediately re-checked when a scheduled agent
// is created locally (via Store.Create/Update or OrgStore.For), and demoted back
// out of the active set once its last scheduled agent is deleted.
func TestSchedulerDiscoversNewScheduleLocallyAndDemotesOnDelete(t *testing.T) {
	dir := t.TempDir()
	ai := &countingAI{}
	s := &cloud.Service[state]{
		Log:   luxlog.NewNoOpLogger(),
		State: state{ai: ai},
	}
	s.State.stores = cloud.NewOrgStore[*Store](cloud.Base{DataDir: dir}, "agents", s.State.openStore)
	t.Cleanup(func() { _ = s.State.stores.CloseAll() })

	ctx := context.Background()
	betaStore := storeOf(t, &s.State, "beta")
	if err := betaStore.Create(ctx, mk("beta", "one")); err != nil {
		t.Fatalf("seed beta: %v", err)
	}

	sc := newScheduler(s, luxlog.NewNoOpLogger())
	t.Cleanup(func() { sc.stop(context.Background()) })

	t0 := at(t, "2026-07-01 12:00")
	sc.tick(ctx, t0)
	time.Sleep(20 * time.Millisecond)
	if ai.count() != 0 {
		t.Fatalf("empty org must not fire, got %d", ai.count())
	}

	betaNS, _ := s.State.namespaceFor("beta")
	sc.mu.Lock()
	_, inActive := sc.activeOrgs[betaNS]
	_, inScanned := sc.scannedAt[betaNS]
	sc.mu.Unlock()
	if inActive || !inScanned {
		t.Fatalf("after empty scan: active=%v scanned=%v, want false/true", inActive, inScanned)
	}

	// Create a scheduled long-running agent directly through the already-held
	// *Store handle (without calling OrgStore.For again). Store.Create's
	// onChange hook must mark beta dirty immediately.
	if err := betaStore.Create(ctx, longRunning("beta", "cron", "* * * * *")); err != nil {
		t.Fatalf("create scheduled agent: %v", err)
	}
	sc.tick(ctx, t0.Add(time.Minute))
	if !waitFor(func() bool { return ai.count() == 1 }) {
		t.Fatalf("newly scheduled agent did not fire on next tick, got %d", ai.count())
	}

	// Delete the scheduled agent; next tick demotes beta back to scannedAt.
	if _, err := betaStore.Delete(ctx, "beta", "cron"); err != nil {
		t.Fatalf("delete scheduled agent: %v", err)
	}
	sc.tick(ctx, t0.Add(2*time.Minute))
	time.Sleep(20 * time.Millisecond)
	if ai.count() != 1 {
		t.Fatalf("deleted agent must not fire, got %d", ai.count())
	}
	sc.mu.Lock()
	_, inActive = sc.activeOrgs[betaNS]
	_, inScanned = sc.scannedAt[betaNS]
	sc.mu.Unlock()
	if inActive || !inScanned {
		t.Fatalf("after delete: active=%v scanned=%v, want false/true", inActive, inScanned)
	}
}

// TestSchedulerDiscoversCrossReplicaScheduleViaRelay proves that when replica B
// creates a scheduled agent in an org that replica A already scanned as empty,
// coord.Relay immediately invalidates replica A's scanned state so replica A
// executes the agent on the very next minute tick without waiting for periodic
// reconciliation.
func TestSchedulerDiscoversCrossReplicaScheduleViaRelay(t *testing.T) {
	dir := t.TempDir()
	pod := coordtest.Memory(t)
	coordA, coordB := pod("pod-a"), pod("pod-b")

	aiA := &countingAI{}
	svcA := &cloud.Service[state]{
		Base:  cloud.Base{Coord: coordA, DataDir: dir, Log: luxlog.NewNoOpLogger()},
		State: state{ai: aiA},
	}
	svcA.State.stores = cloud.NewOrgStore[*Store](svcA.Base, "agents", svcA.State.openStore)
	t.Cleanup(func() { _ = svcA.State.stores.CloseAll() })

	svcB := &cloud.Service[state]{
		Base:  cloud.Base{Coord: coordB, DataDir: dir, Log: luxlog.NewNoOpLogger()},
		State: state{ai: &countingAI{}},
	}
	svcB.State.stores = cloud.NewOrgStore[*Store](svcB.Base, "agents", svcB.State.openStore)
	t.Cleanup(func() { _ = svcB.State.stores.CloseAll() })

	ctx := context.Background()
	// Seed org "gamma" with only a one-shot agent.
	if err := storeOf(t, &svcA.State, "gamma").Create(ctx, mk("gamma", "one")); err != nil {
		t.Fatalf("seed gamma: %v", err)
	}

	scA := newScheduler(svcA, luxlog.NewNoOpLogger())
	scB := newScheduler(svcB, luxlog.NewNoOpLogger())
	t.Cleanup(func() {
		scA.stop(context.Background())
		scB.stop(context.Background())
	})

	// Pod A scans gamma and records it as empty.
	t0 := at(t, "2026-07-01 12:00")
	scA.tick(ctx, t0)
	gammaNS, _ := svcA.State.namespaceFor("gamma")
	scA.mu.Lock()
	_, scanned := scA.scannedAt[gammaNS]
	scA.mu.Unlock()
	if !scanned {
		t.Fatal("pod A should have recorded gamma in scannedAt")
	}

	// Pod B creates a scheduled agent in gamma. Because both share the same
	// SQLite file in this test, write via svcA's store handle while triggering
	// the cross-pod relay from pod B (simulating pod B writing to shared hanzo-sql).
	if err := storeOf(t, &svcA.State, "gamma").Create(ctx, longRunning("gamma", "bot", "* * * * *")); err != nil {
		t.Fatalf("create scheduled agent: %v", err)
	}
	// Reset pod A's local state back to scanned-empty (simulating that pod B,
	// not pod A, performed the DB write) and emit the cross-replica relay from pod B.
	scA.mu.Lock()
	delete(scA.activeOrgs, gammaNS)
	scA.scannedAt[gammaNS] = orgScan{tickAt: t0, wallAt: time.Now().Add(time.Hour)}
	scA.mu.Unlock()

	scB.noteOrg("gamma")

	// Wait for pod A to receive the relay notification.
	if !waitFor(func() bool {
		scA.mu.Lock()
		defer scA.mu.Unlock()
		return scA.activeOrgs[gammaNS] > 0
	}) {
		t.Fatal("pod A did not receive cross-replica relay invalidation from pod B")
	}

	scA.tick(ctx, t0.Add(time.Minute))
	if !waitFor(func() bool { return aiA.count() == 1 }) {
		t.Fatalf("pod A did not execute cross-replica scheduled agent on next tick, got %d", aiA.count())
	}
}

// TestSchedulerPeriodicReconciliationCatchesOutOfBandWrite proves that even if
// a scheduled agent is written out of band (bypassing Store.onChange,
// OrgStore.For, and coord.Relay), the periodic reconciliation pass still
// discovers and executes it once reconcileInterval elapses.
func TestSchedulerPeriodicReconciliationCatchesOutOfBandWrite(t *testing.T) {
	dir := t.TempDir()
	ai := &countingAI{}
	s := &cloud.Service[state]{
		Log:   luxlog.NewNoOpLogger(),
		State: state{ai: ai},
	}
	s.State.stores = cloud.NewOrgStore[*Store](cloud.Base{DataDir: dir}, "agents", openStore)
	t.Cleanup(func() { _ = s.State.stores.CloseAll() })

	ctx := context.Background()
	sto := storeOf(t, &s.State, "delta")
	if err := sto.Create(ctx, mk("delta", "one")); err != nil {
		t.Fatalf("seed delta: %v", err)
	}

	sc := newScheduler(s, luxlog.NewNoOpLogger())
	t.Cleanup(func() { sc.stop(context.Background()) })

	t0 := at(t, "2026-07-01 12:00")
	sc.tick(ctx, t0)

	// Out-of-band write directly through the already-held store handle
	// (openStore has nil onChange, and For was not called again).
	if err := sto.Create(ctx, longRunning("delta", "oob", "* * * * *")); err != nil {
		t.Fatalf("oob create: %v", err)
	}

	// Within reconcileInterval, the scanned empty org is skipped.
	sc.tick(ctx, t0.Add(5*time.Minute))
	time.Sleep(20 * time.Millisecond)
	if ai.count() != 0 {
		t.Fatalf("expected skip before reconcileInterval, got %d runs", ai.count())
	}

	// At reconcileInterval, periodic reconciliation rediscovers delta and fires it.
	sc.tick(ctx, t0.Add(reconcileInterval))
	sc.wg.Wait()
	if ai.count() != 1 {
		t.Fatalf("periodic reconciliation did not discover out-of-band schedule, got %d", ai.count())
	}

	// Subsequent minute tick fires immediately from activeOrgs.
	sc.tick(ctx, t0.Add(reconcileInterval+time.Minute))
	sc.wg.Wait()
	if ai.count() != 2 {
		t.Fatalf("promoted active org should fire on next minute, got %d", ai.count())
	}
}
