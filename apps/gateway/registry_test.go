package gateway

import (
	"crypto/ed25519"
	"testing"
	"time"

	"hanzo.ai/cloud/apps/gateway/protocol"
)

func mkKey(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	priv, pub, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return priv, protocol.PublicKeyID(pub)
}

func mkAnnouncement(t *testing.T, gatewayID string, priv ed25519.PrivateKey, models ...string) *protocol.GatewayAnnouncement {
	t.Helper()
	a := &protocol.GatewayAnnouncement{
		GatewayID: gatewayID,
		Endpoint:  "https://gw.example.com",
		Models:    models,
		Prices:    map[string]int64{"enso": 1000},
		IssuedAt:  time.Now().Unix(),
		ExpiresAt: time.Now().Add(300).Unix(),
	}
	if err := a.Sign(priv); err != nil {
		t.Fatal(err)
	}
	return a
}

func mkWorker(t *testing.T, workerID string, priv ed25519.PrivateKey, gatewayID string, models ...string) *protocol.WorkerRecord {
	t.Helper()
	w := &protocol.WorkerRecord{
		WorkerID:  workerID,
		GatewayID: gatewayID,
		Endpoint:  "https://worker.example.com",
		Models:    models,
		Capacity:  10,
		IssuedAt:  time.Now().Unix(),
		ExpiresAt: time.Now().Add(300).Unix(),
	}
	if err := w.Sign(priv); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestRegistryAnnounceAndGateway(t *testing.T) {
	r := NewRegistry()
	priv, id := mkKey(t)
	a := mkAnnouncement(t, id, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}
	got, err := r.Gateway(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.GatewayID != id {
		t.Fatalf("wrong id %q", got.GatewayID)
	}
	if len(r.ListGateways()) != 1 {
		t.Fatal("expected 1 gateway")
	}
}

func TestRegistryExpiredAnnouncement(t *testing.T) {
	r := NewRegistry()
	priv, id := mkKey(t)
	a := mkAnnouncement(t, id, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}
	// Move the protocol clock past expiry. protocol.Verify uses protocol.Now.
	prevNow := protocol.Now
	protocol.Now = func() int64 { return time.Now().Add(time.Hour).Unix() }
	defer func() { protocol.Now = prevNow }()
	if _, err := r.Gateway(id); err == nil {
		t.Fatal("expected error for expired announcement")
	}
	if len(r.ListGateways()) != 0 {
		t.Fatal("expired announcement should not list")
	}
}

func TestRegistryRemoveGateway(t *testing.T) {
	r := NewRegistry()
	priv, gwID := mkKey(t)
	a := mkAnnouncement(t, gwID, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}
	priv2, workerID := mkKey(t)
	w := mkWorker(t, workerID, priv2, gwID, "enso")
	if err := r.RegisterWorker(w, gwID); err != nil {
		t.Fatal(err)
	}
	if len(r.WorkersFor(gwID)) != 1 {
		t.Fatal("expected 1 worker")
	}
	r.RemoveGateway(gwID)
	if _, err := r.Gateway(gwID); err == nil {
		t.Fatal("gateway should be removed")
	}
	if len(r.WorkersFor(gwID)) != 0 {
		t.Fatal("workers should be removed with gateway")
	}
}

func TestRegistryRegisterWorker(t *testing.T) {
	r := NewRegistry()
	priv, gwID := mkKey(t)
	a := mkAnnouncement(t, gwID, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}
	priv2, workerID := mkKey(t)
	w := mkWorker(t, workerID, priv2, gwID, "enso")
	if err := r.RegisterWorker(w, gwID); err != nil {
		t.Fatal(err)
	}
	// Wrong gateway id.
	priv3, otherID := mkKey(t)
	w2 := mkWorker(t, otherID, priv3, "other-gateway", "enso")
	if err := r.RegisterWorker(w2, gwID); err == nil {
		t.Fatal("expected error for mismatched gateway id")
	}
	// Duplicate.
	if err := r.RegisterWorker(w, gwID); err != ErrDuplicate {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}
}

func TestRegistryNonceReplay(t *testing.T) {
	r := NewRegistry()
	if err := r.ClaimNonce("nonce-1"); err != nil {
		t.Fatal(err)
	}
	if err := r.ClaimNonce("nonce-1"); err != ErrReplay {
		t.Fatalf("expected ErrReplay, got %v", err)
	}
}

func TestScheduleFailover(t *testing.T) {
	r := NewRegistry()
	priv, id := mkKey(t)
	a := mkAnnouncement(t, id, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}
	plan, err := r.Schedule("enso", FailoverResilient)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(plan.Candidates))
	}
	if plan.Candidates[0].ID != id {
		t.Fatalf("wrong candidate %q", plan.Candidates[0].ID)
	}
	// Unknown model.
	if _, err := r.Schedule("nonexistent", FailoverResilient); err != ErrNoRoute {
		t.Fatalf("expected ErrNoRoute, got %v", err)
	}
}

func TestScheduleLowestCost(t *testing.T) {
	r := NewRegistry()
	priv1, id1 := mkKey(t)
	priv2, id2 := mkKey(t)
	a1 := mkAnnouncement(t, id1, priv1, "enso")
	a1.Prices = map[string]int64{"enso": 2000}
	if err := a1.Sign(priv1); err != nil {
		t.Fatal(err)
	}
	a2 := mkAnnouncement(t, id2, priv2, "enso")
	a2.Prices = map[string]int64{"enso": 1000}
	if err := a2.Sign(priv2); err != nil {
		t.Fatal(err)
	}
	if err := r.Announce(a1); err != nil {
		t.Fatal(err)
	}
	if err := r.Announce(a2); err != nil {
		t.Fatal(err)
	}
	plan, err := r.Schedule("enso", LowestCost)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(plan.Candidates))
	}
	if plan.Candidates[0].ID != id2 {
		t.Fatalf("expected cheapest %q, got %q", id2, plan.Candidates[0].ID)
	}
}

func TestScheduleFailoverOrder(t *testing.T) {
	r := NewRegistry()
	priv1, id1 := mkKey(t)
	priv2, id2 := mkKey(t)
	a1 := mkAnnouncement(t, id1, priv1, "enso")
	a1.Prices = map[string]int64{"enso": 1000}
	if err := a1.Sign(priv1); err != nil {
		t.Fatal(err)
	}
	a2 := mkAnnouncement(t, id2, priv2, "enso")
	a2.Prices = map[string]int64{"enso": 1000}
	if err := a2.Sign(priv2); err != nil {
		t.Fatal(err)
	}
	if err := r.Announce(a1); err != nil {
		t.Fatal(err)
	}
	if err := r.Announce(a2); err != nil {
		t.Fatal(err)
	}
	plan, err := r.Schedule("enso", FailoverResilient)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d", len(plan.Candidates))
	}
	// Same price -> tie-break by ID.
	if plan.Candidates[0].ID > plan.Candidates[1].ID {
		t.Fatalf("candidates not sorted by ID: %q, %q", plan.Candidates[0].ID, plan.Candidates[1].ID)
	}
}
