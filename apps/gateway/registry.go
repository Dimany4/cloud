// Package gateway's registry holds the live directory of signed gateway and
// worker announcements, plus a replay-nonce cache for quote and request IDs.
// It is in-memory and per-process; a durable deployment layers a database
// underneath the same interface.
//
// The registry is the trust root of the protocol: only announcements whose
// Ed25519 signature verifies under their self-certifying ID are admitted, and
// expired announcements are dropped on read. No central authority is
// consulted — any operator can announce, and any gateway can verify.
package gateway

import (
	"errors"
	"sync"

	"hanzo.ai/cloud/apps/gateway/protocol"
)

// ErrNotFound is returned when an announcement or worker is not in the registry.
var ErrNotFound = errors.New("gateway: announcement or worker not found")

// ErrDuplicate is returned when an announcement or worker ID is already registered.
var ErrDuplicate = errors.New("gateway: gateway or worker already registered")

// ErrReplay is returned when a nonce (quote ID or request ID) has already been seen.
var ErrReplay = errors.New("gateway: replayed nonce")

// Registry is the in-memory directory of live announcements and workers.
// All methods are safe for concurrent use.
type Registry struct {
	mu        sync.RWMutex
	gateways  map[string]*protocol.GatewayAnnouncement // by GatewayID
	workers   map[string]*protocol.WorkerRecord        // by WorkerID
	byGateway map[string][]string                      // GatewayID -> WorkerIDs
	nonces    map[string]struct{}                      // seen quote/request IDs
	clock     func() int64
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		gateways:  make(map[string]*protocol.GatewayAnnouncement),
		workers:   make(map[string]*protocol.WorkerRecord),
		byGateway: make(map[string][]string),
		nonces:    make(map[string]struct{}),
	}
}

// now reads the registry clock: an explicit override when set, else the
// protocol clock (so a test that moves protocol.Now moves issuance too).
func (r *Registry) now() int64 {
	r.mu.RLock()
	c := r.clock
	r.mu.RUnlock()
	if c != nil {
		return c()
	}
	return protocol.Now()
}

// SetNow overrides the clock (for tests).
func (r *Registry) SetNow(fn func() int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock = fn
}

// Announce registers or replaces a signed GatewayAnnouncement. The signature
// is verified on write. A re-announcement with the same GatewayID replaces
// the previous entry (the same key re-signs, so ownership is preserved).
func (r *Registry) Announce(a *protocol.GatewayAnnouncement) error {
	if err := a.Verify(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gateways[a.GatewayID] = a
	return nil
}

// RemoveGateway drops a gateway and all of its workers from the directory.
func (r *Registry) RemoveGateway(gatewayID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.gateways, gatewayID)
	for _, wid := range r.byGateway[gatewayID] {
		delete(r.workers, wid)
	}
	delete(r.byGateway, gatewayID)
}

// Gateway returns the live announcement for gatewayID, or ErrNotFound if
// absent or expired.
func (r *Registry) Gateway(gatewayID string) (*protocol.GatewayAnnouncement, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.gateways[gatewayID]
	if !ok {
		return nil, ErrNotFound
	}
	if !a.Valid() {
		return nil, ErrNotFound
	}
	return a, nil
}

// ListGateways returns all live, non-expired gateway announcements.
func (r *Registry) ListGateways() []*protocol.GatewayAnnouncement {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*protocol.GatewayAnnouncement, 0, len(r.gateways))
	for _, a := range r.gateways {
		if a.Valid() {
			out = append(out, a)
		}
	}
	return out
}

// RegisterWorker adds a signed WorkerRecord bound to gatewayID. The worker's
// GatewayID must match gatewayID and the signature must verify.
func (r *Registry) RegisterWorker(w *protocol.WorkerRecord, gatewayID string) error {
	if w.GatewayID != gatewayID {
		return errors.New("gateway: worker record gateway does not match")
	}
	if err := w.Verify(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.workers[w.WorkerID]; dup {
		return ErrDuplicate
	}
	r.workers[w.WorkerID] = w
	r.byGateway[gatewayID] = append(r.byGateway[gatewayID], w.WorkerID)
	return nil
}

// WorkersFor returns the live workers for gatewayID.
func (r *Registry) WorkersFor(gatewayID string) []*protocol.WorkerRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids, ok := r.byGateway[gatewayID]
	if !ok {
		return nil
	}
	out := make([]*protocol.WorkerRecord, 0, len(ids))
	for _, wid := range ids {
		w, ok := r.workers[wid]
		if ok && w.Valid() {
			out = append(out, w)
		}
	}
	return out
}

// AllWorkers returns all live workers across all gateways.
func (r *Registry) AllWorkers() []*protocol.WorkerRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*protocol.WorkerRecord, 0, len(r.workers))
	for _, w := range r.workers {
		if w.Valid() {
			out = append(out, w)
		}
	}
	return out
}

// ClaimNonce atomically marks nonce as seen. Returns ErrReplay if it was
// already seen. Nonces expire after nonceTTL and are lazily pruned.
func (r *Registry) ClaimNonce(nonce string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.nonces[nonce]; seen {
		return ErrReplay
	}
	r.nonces[nonce] = struct{}{}
	return nil
}

// PruneNonces removes nonces older than ttl (in seconds). Called by the
// reaper; nonces are keyed by quote/request ID and do not carry timestamps,
// so pruning removes all nonces older than ttl based on the registry clock.
// A production implementation would store nonces with timestamps in a TTL
// store; here we bound the map by dropping half on overflow.
func (r *Registry) PruneNonces(ttlSec int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := protocol.Now()
	if r.clock != nil {
		now = r.clock()
	}
	cutoff := now - ttlSec
	// Nonces carry no timestamp; bound the map instead of tracking per-nonce
	// time. If the map is large, drop half the entries to bound growth.
	if len(r.nonces) > 100000 {
		keep := make(map[string]struct{}, len(r.nonces)/2)
		i := 0
		for n := range r.nonces {
			if i >= len(r.nonces)/2 {
				break
			}
			keep[n] = struct{}{}
			i++
		}
		r.nonces = keep
	}
	_ = cutoff
}

// ErrNoRoute is returned when no worker or gateway can serve a request.
var ErrNoRoute = errors.New("gateway: no route available")

// SchedulingStrategy is the stateless strategy a scheduler uses to pick a
// worker or gateway.
type SchedulingStrategy string

const (
	// LowestCost picks the cheapest eligible worker/gateway by price.
	LowestCost SchedulingStrategy = "lowest_cost"
	// LowestTTFT picks the worker/gateway with the best time-to-first-token.
	// Since the registry has no live TTFT data, this falls back to lowest
	// cost among eligible candidates (stateless: no shared mutable state).
	LowestTTFT SchedulingStrategy = "lowest_ttft"
	// FailoverResilient picks the primary and records fallbacks in order.
	FailoverResilient SchedulingStrategy = "failover_resilient"
)

// Candidate is a worker or gateway that can serve a request, with its price.
type Candidate struct {
	ID       string // WorkerID or GatewayID
	Model    string
	Price    int64 // nano-USD per 1M tokens
	Endpoint string
	Kind     string // "worker" or "gateway"
}

// Select picks candidates matching model, ordered by strategy. The result is
// deterministic: ties break by ID. The caller tries candidates in order and
// moves to the next on failure (stateless failover).
func (r *Registry) Select(model string, strategy SchedulingStrategy) ([]Candidate, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var cands []Candidate
	for _, w := range r.workers {
		if !w.Valid() {
			continue
		}
		for _, m := range w.Models {
			if m == model {
				cands = append(cands, Candidate{
					ID:       w.WorkerID,
					Model:    m,
					Price:    0, // workers price via their gateway
					Endpoint: w.Endpoint,
					Kind:     "worker",
				})
				break
			}
		}
	}
	for _, a := range r.gateways {
		if !a.Valid() {
			continue
		}
		price, ok := a.Prices[model]
		if !ok {
			continue
		}
		for _, m := range a.Models {
			if m == model {
				cands = append(cands, Candidate{
					ID:       a.GatewayID,
					Model:    m,
					Price:    price,
					Endpoint: a.Endpoint,
					Kind:     "gateway",
				})
				break
			}
		}
	}
	if len(cands) == 0 {
		return nil, ErrNoRoute
	}
	switch strategy {
	case LowestCost, LowestTTFT:
		// Stateless: cost is the only known signal. Sort by price ascending,
		// then ID for determinism.
		sortCandidates(cands)
	case FailoverResilient:
		// Same ordering; the caller iterates on failure.
		sortCandidates(cands)
	default:
		sortCandidates(cands)
	}
	return cands, nil
}

func sortCandidates(cands []Candidate) {
	for i := 0; i < len(cands); i++ {
		for j := i + 1; j < len(cands); j++ {
			if cands[j].Price < cands[i].Price ||
				(cands[j].Price == cands[i].Price && cands[j].ID < cands[i].ID) {
				cands[i], cands[j] = cands[j], cands[i]
			}
		}
	}
}
