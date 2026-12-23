// Package gateway's scheduler performs stateless multi-gateway scheduling:
// given a model and a strategy, it orders candidate gateways/workers by price
// (deterministic tie-break by ID), and the caller walks the list on failure
// (failover) without any shared mutable session state between gateways.
//
// Stateless means no two gateways need to agree on in-flight requests: each
// gateway independently signs quotes and receipts, and a client that receives
// a failed response picks the next candidate from the same ordered list. The
// order itself is the only shared fact, and it is derived from signed,
// verified announcements — no mutable coordinator required.
package gateway

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"hanzo.ai/cloud/apps/gateway/protocol"
)

// ErrNoCandidates is returned when no gateway or worker serves the model.
var ErrNoCandidates = errors.New("scheduler: no candidates for model")

// Plan is the output of Schedule: an ordered list of candidates to try, plus
// the strategy used. The client attempts candidates in order; on any failure
// it moves to the next. Because each candidate is independently signed and
// priced, no gateway can poison the order for another.
type Plan struct {
	Strategy   SchedulingStrategy
	Candidates []Candidate
}

// Schedule returns a deterministic execution plan for model using strategy.
// Candidates are sorted by price ascending (cheapest first), then ID for
// tie-breaking. With FailoverResilient the full ordered list is returned so
// the caller can walk it on failure. With LowestCost or LowestTTFT only the
// single best candidate is returned (no failover).
func (r *Registry) Schedule(model string, strategy SchedulingStrategy) (*Plan, error) {
	cands, err := r.Select(model, strategy)
	if err != nil {
		return nil, err
	}
	switch strategy {
	case LowestCost, LowestTTFT:
		// No failover: return only the best candidate.
		return &Plan{Strategy: strategy, Candidates: cands[:1]}, nil
	case FailoverResilient:
		return &Plan{Strategy: strategy, Candidates: cands}, nil
	default:
		return &Plan{Strategy: strategy, Candidates: cands[:1]}, nil
	}
}

// Quote produces a signed InferenceQuote for req, bound to the hash of
// req.RequestBody. The quote expires after ttlSec seconds from Now(). The
// gateway's private key signs it. Returns ErrExpired if the gateway's
// announcement is already expired, or ErrNotFound if the gateway is not in
// the registry.
func (r *Registry) Quote(req protocol.QuoteRequest, ttlSec int64, priv ed25519.PrivateKey) (*protocol.InferenceQuote, error) {
	r.mu.RLock()
	a, ok := r.gateways[req.GatewayID]
	r.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	if !a.Valid() {
		return nil, protocol.ErrExpired
	}
	price := req.Price
	if price == 0 {
		price = a.Prices[req.Model]
	}
	q := &protocol.InferenceQuote{
		QuoteID:     nonce("qt"),
		GatewayID:   req.GatewayID,
		Model:       req.Model,
		MaxTokens:   req.MaxTokens,
		Price:       price,
		RequestHash: protocol.RequestHashOf(req.RequestBody),
		IssuedAt:    r.now(),
		ExpiresAt:   r.now() + ttlSec,
	}
	if err := q.Sign(priv); err != nil {
		return nil, err
	}
	return q, nil
}

// InferenceQuoteSigned wraps a quote with the request body used to compute
// its request hash and the token counts observed during execution.
type InferenceQuoteSigned struct {
	protocol.InferenceQuote
	RequestBody      []byte
	PromptTokens     int
	CompletionTokens int
}

// ExecuteReceipt produces a signed ExecutionReceipt bound to the quote's hash
// and the request's hash. The output hash covers the response body. Cost is
// derived from the quote's price and the actual token counts. The gateway's
// private key signs it.
func (r *Registry) ExecuteReceipt(q *InferenceQuoteSigned, output []byte, priv ed25519.PrivateKey) (*protocol.ExecutionReceipt, error) {
	quoteHash, err := protocol.QuoteHashOf(&q.InferenceQuote)
	if err != nil {
		return nil, err
	}
	reqHash := protocol.RequestHashOf(q.RequestBody)
	outHash := sha256Of(output)
	cost := costNano(q.Price, q.PromptTokens, q.CompletionTokens)
	rec := &protocol.ExecutionReceipt{
		ReceiptID:        nonce("rc"),
		QuoteHash:        quoteHash,
		RequestHash:      reqHash,
		OutputHash:       outHash,
		Model:            q.Model,
		PromptTokens:     q.PromptTokens,
		CompletionTokens: q.CompletionTokens,
		TotalTokens:      q.PromptTokens + q.CompletionTokens,
		CostUSD:          cost,
		IssuedAt:         r.now(),
		GatewayID:        q.GatewayID,
	}
	if err := rec.Sign(priv); err != nil {
		return nil, err
	}
	return rec, nil
}

// VerifyReceipt checks rec against the signed quote q, ensuring the receipt's
// quote hash matches q, the request hash matches reqHash, and
// the receipt's signature is valid. Returns ErrMismatchedHash on any hash
// mismatch or ErrInvalidSignature on a bad signature.
func VerifyReceipt(rec *protocol.ExecutionReceipt, q *protocol.InferenceQuote, reqHash []byte) error {
	quoteHash, err := protocol.QuoteHashOf(q)
	if err != nil {
		return err
	}
	return rec.Verify(quoteHash, reqHash)
}

// costNano computes the nano-USD cost from a price-per-1M-token and token counts.
func costNano(price int64, prompt, completion int) int64 {
	total := int64(prompt + completion)
	if total == 0 || price == 0 {
		return 0
	}
	// price is nano-USD per 1M tokens; cost = price * tokens / 1_000_000
	return price * total / 1_000_000
}

// nonce returns a hex-encoded random nonce with the given prefix.
func nonce(prefix string) string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("scheduler: nonce: %v", err))
	}
	return prefix + hex.EncodeToString(b)
}

func sha256Of(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:]
}
