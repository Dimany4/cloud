package cloud

import (
	"context"
	"database/sql"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/cloud/sdk/principal"
	"hanzo.ai/namespace"
)

type stubStore struct{}

func (*stubStore) Close() error { return nil }

// TestEachOwnedSkipsNonOwnedSQLNamespacesBeforeOpen proves that on hanzo-sql,
// EachOwned checks lease ownership BEFORE opening/migrating a store so peer
// replicas never re-run migrations or dial broker role pools for orgs they do
// not own.
func TestEachOwnedSkipsNonOwnedSQLNamespacesBeforeOpen(t *testing.T) {
	var opens atomic.Int32
	c := NewOrgStore(Base{DataDir: t.TempDir()}, "agents", func(*sql.DB) (*stubStore, error) {
		opens.Add(1)
		return &stubStore{}, nil
	})
	t.Cleanup(func() { _ = c.CloseAll() })

	mine := principal.MustOrgNamespace("org-owned", "")
	peer := principal.MustOrgNamespace("org-peer", "")
	peer2 := principal.MustOrgNamespace("org-peer-2", "")

	// Simulate hanzo-sql mode with 3 pending namespaces in memory:
	// - mine is open and leased by this replica
	// - peer and peer2 are denied (owned by peer replicas) and NOT open in byNS
	c.mu.Lock()
	c.sql = true
	c.sqlLoadedAt = time.Now()
	c.sqlSeen = map[namespace.Namespace]bool{mine: true, peer: true, peer2: true}
	c.pending = map[namespace.Namespace]bool{mine: true, peer: true, peer2: true}
	c.byNS[mine] = &stubStore{}
	c.mu.Unlock()

	c.leaseMu.Lock()
	c.leases = map[namespace.Namespace]time.Time{mine: time.Now().Add(time.Minute)}
	c.denied = map[namespace.Namespace]time.Time{
		peer:  time.Now().Add(time.Minute),
		peer2: time.Now().Add(time.Minute),
	}
	c.leaseMu.Unlock()

	var visited []string
	if err := c.EachOwned(func(ns namespace.Namespace, _ *stubStore, err error) {
		if err != nil {
			t.Errorf("EachOwned(%s): %v", ns, err)
		}
		visited = append(visited, ns.ID())
	}); err != nil {
		t.Fatalf("EachOwned: %v", err)
	}

	if len(visited) != 1 || visited[0] != "org-owned" {
		t.Fatalf("EachOwned visited %v; want [org-owned]", visited)
	}
	if opens.Load() != 0 {
		t.Fatalf("EachOwned called open %d times for non-owned namespaces; want 0", opens.Load())
	}
	// here() must recognize sqlSeen namespaces directly from memory.
	if !c.here(peer) {
		t.Fatal("here(peer) = false; want true from sqlSeen cache")
	}
}

// TestSweepOwnedSkipsNonOwnedSQLNamespacesBeforeOpen proves that on hanzo-sql,
// SweepOwned checks lease ownership BEFORE opening/migrating a store so peer
// replicas (such as apps/git.sweep) never open, migrate, and close schemas
// owned by peer replicas.
func TestSweepOwnedSkipsNonOwnedSQLNamespacesBeforeOpen(t *testing.T) {
	var opens atomic.Int32
	c := NewOrgStore(Base{DataDir: t.TempDir()}, "git", func(*sql.DB) (*stubStore, error) {
		opens.Add(1)
		return &stubStore{}, nil
	})
	t.Cleanup(func() { _ = c.CloseAll() })

	mine := principal.MustOrgNamespace("org-owned", "")
	peer := principal.MustOrgNamespace("org-peer", "")
	peer2 := principal.MustOrgNamespace("org-peer-2", "")

	c.mu.Lock()
	c.sql = true
	c.sqlLoadedAt = time.Now()
	c.sqlSeen = map[namespace.Namespace]bool{mine: true, peer: true, peer2: true}
	c.pending = map[namespace.Namespace]bool{mine: true, peer: true, peer2: true}
	c.byNS[mine] = &stubStore{}
	c.mu.Unlock()

	c.leaseMu.Lock()
	c.leases = map[namespace.Namespace]time.Time{mine: time.Now().Add(time.Minute)}
	c.denied = map[namespace.Namespace]time.Time{
		peer:  time.Now().Add(time.Minute),
		peer2: time.Now().Add(time.Minute),
	}
	c.leaseMu.Unlock()

	var visited []string
	if err := c.SweepOwned(context.Background(), func(ns namespace.Namespace, _ *stubStore, err error) {
		if err != nil {
			t.Errorf("SweepOwned(%s): %v", ns, err)
		}
		visited = append(visited, ns.ID())
	}); err != nil {
		t.Fatalf("SweepOwned: %v", err)
	}

	if len(visited) != 1 || visited[0] != "org-owned" {
		t.Fatalf("SweepOwned visited %v; want [org-owned]", visited)
	}
	if opens.Load() != 0 {
		t.Fatalf("SweepOwned called open %d times for non-owned namespaces; want 0", opens.Load())
	}
}

// TestEachOwnedWhereSkipsUnwantedBeforeOpen proves that EachOwnedWhere filters
// with want BEFORE ownership checks and store opens, so callers tracking active
// orgs incur zero I/O for idle orgs.
func TestEachOwnedWhereSkipsUnwantedBeforeOpen(t *testing.T) {
	var opens atomic.Int32
	c := NewOrgStore(Base{DataDir: t.TempDir()}, "agents", func(*sql.DB) (*stubStore, error) {
		opens.Add(1)
		return &stubStore{}, nil
	})
	t.Cleanup(func() { _ = c.CloseAll() })

	active := principal.MustOrgNamespace("org-active", "")
	idle := principal.MustOrgNamespace("org-idle", "")

	c.mu.Lock()
	c.sql = true
	c.sqlLoadedAt = time.Now()
	c.sqlSeen = map[namespace.Namespace]bool{active: true, idle: true}
	c.pending = map[namespace.Namespace]bool{active: true, idle: true}
	c.byNS[active] = &stubStore{}
	c.mu.Unlock()

	c.leaseMu.Lock()
	c.leases = map[namespace.Namespace]time.Time{
		active: time.Now().Add(time.Minute),
		idle:   time.Now().Add(time.Minute),
	}
	c.leaseMu.Unlock()

	var visited []string
	if err := c.EachOwnedWhere(func(ns namespace.Namespace) bool {
		return ns == active
	}, func(ns namespace.Namespace, _ *stubStore, err error) {
		if err != nil {
			t.Errorf("EachOwnedWhere(%s): %v", ns, err)
		}
		visited = append(visited, ns.ID())
	}); err != nil {
		t.Fatalf("EachOwnedWhere: %v", err)
	}

	if len(visited) != 1 || visited[0] != "org-active" {
		t.Fatalf("EachOwnedWhere visited %v; want [org-active]", visited)
	}
	if opens.Load() != 0 {
		t.Fatalf("EachOwnedWhere called open %d times for skipped idle org; want 0", opens.Load())
	}
}

// TestOpenOwnedSkipsPeerOwnedAndDoesNotBumpAskedAt proves OpenOwned never opens
// peer-owned SQL schemas or non-existent stores, caches warm handles, and does
// not advance AskedAt.
func TestOpenOwnedSkipsPeerOwnedAndDoesNotBumpAskedAt(t *testing.T) {
	var opens atomic.Int32
	dir := t.TempDir()
	c := NewOrgStore(Base{DataDir: dir}, "agents", func(db *sql.DB) (*sql.DB, error) {
		opens.Add(1)
		return db, nil
	})
	t.Cleanup(func() { _ = c.CloseAll() })

	// Non-existent org must not be materialized.
	ghost := principal.MustOrgNamespace("ghost", "")
	if st, ok, err := c.OpenOwned(ghost); err != nil || ok || st != nil {
		t.Fatalf("OpenOwned(ghost) = (%v, %v, %v); want (nil, false, nil)", st, ok, err)
	}
	if opens.Load() != 0 {
		t.Fatalf("OpenOwned(ghost) opened %d times; want 0", opens.Load())
	}

	// Existing org opened via OpenOwned on file-backed store caches without bumping AskedAt.
	real := principal.MustOrgNamespace("real", "")
	if _, err := c.For(real); err != nil {
		t.Fatal(err)
	}
	_ = c.CloseAll()

	opens.Store(0)
	c2 := NewOrgStore(Base{DataDir: dir}, "agents", func(db *sql.DB) (*sql.DB, error) {
		opens.Add(1)
		return db, nil
	})
	t.Cleanup(func() { _ = c2.CloseAll() })

	st1, ok, err := c2.OpenOwned(real)
	if err != nil || !ok || st1 == nil {
		t.Fatalf("OpenOwned(real) #1 = (%v, %v, %v); want non-nil, true, nil", st1, ok, err)
	}
	st2, ok, err := c2.OpenOwned(real)
	if err != nil || !ok || st2 != st1 {
		t.Fatalf("OpenOwned(real) #2 = (%v, %v, %v); want cached handle", st2, ok, err)
	}
	if opens.Load() != 1 {
		t.Fatalf("OpenOwned(real) opened %d times; want 1", opens.Load())
	}
	if !c2.AskedAt(real).IsZero() {
		t.Fatalf("OpenOwned bumped AskedAt to %v; want zero", c2.AskedAt(real))
	}

	// On hanzo-sql, OpenOwned must skip peer-owned schemas before opening.
	peer := principal.MustOrgNamespace("peer-sql", "")
	c2.mu.Lock()
	c2.sql = true
	c2.sqlSeen = map[namespace.Namespace]bool{peer: true}
	c2.mu.Unlock()
	c2.leaseMu.Lock()
	c2.denied = map[namespace.Namespace]time.Time{peer: time.Now().Add(time.Minute)}
	c2.leaseMu.Unlock()

	if st, ok, err := c2.OpenOwned(peer); err != nil || ok || st != nil {
		t.Fatalf("OpenOwned(peer-sql) = (%v, %v, %v); want (nil, false, nil)", st, ok, err)
	}
	if opens.Load() != 1 {
		t.Fatalf("OpenOwned(peer-sql) triggered an open (opens=%d); want 1", opens.Load())
	}
}
