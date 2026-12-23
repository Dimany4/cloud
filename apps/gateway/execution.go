package gateway

// execution.go implements the execution half of the enso-gateway/v1 protocol:
// stateless scheduling, quote-bound execution through the canonical metered
// model API, signed execution receipts, idempotent replay and billing
// reconciliation.
//
// There is NO second inference endpoint here and NO second fee authority: an
// execution is bought through the existing in-process model API (client/ai →
// apps/ai plane op → hanzo.ai/ai → provider/family rows → sdk/meter), so the
// usage lands once in the existing ledger and the receipt reports exactly what
// the model API billed.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"

	"hanzo.ai/cloud/apps/gateway/protocol"
	"hanzo.ai/cloud/client"
	aipeer "hanzo.ai/cloud/client/ai"
	"hanzo.ai/cloud/sdk"
	"zap-proto.io/zip"
)

// loadSigningKey returns this gateway's Ed25519 signing key. Sources, in order:
// ENSO_GATEWAY_KEY (hex-encoded 32-byte seed), then the persisted file under
// the data directory (created 0600 on first start), then a fresh ephemeral key.
// An operator can always run a gateway from a seed or an exported key file, so
// no Hanzo-controlled service is needed to obtain an identity.
func loadSigningKey() ed25519.PrivateKey {
	if raw := os.Getenv("ENSO_GATEWAY_KEY"); raw != "" {
		if seed, err := hex.DecodeString(raw); err == nil && len(seed) == ed25519.SeedSize {
			return ed25519.NewKeyFromSeed(seed)
		}
	}
	dir := cloud.DataDir()
	if dir == "" {
		priv, _, err := protocol.GenerateKey()
		if err != nil {
			return nil
		}
		return priv
	}
	path := filepath.Join(dir, "gateway", "signing.key")
	if raw, err := os.ReadFile(path); err == nil {
		if seed, err := hex.DecodeString(string(bytesTrimSpace(raw))); err == nil && len(seed) == ed25519.SeedSize {
			return ed25519.NewKeyFromSeed(seed)
		}
	}
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return ed25519.NewKeyFromSeed(seed)
	}
	if err := os.WriteFile(path, []byte(hex.EncodeToString(seed)), 0o600); err != nil {
		return ed25519.NewKeyFromSeed(seed)
	}
	return ed25519.NewKeyFromSeed(seed)
}

// bytesTrimSpace trims ASCII whitespace from a file read.
func bytesTrimSpace(b []byte) []byte {
	start, end := 0, len(b)
	for start < end && (b[start] == ' ' || b[start] == '\n' || b[start] == '\r' || b[start] == '\t') {
		start++
	}
	for end > start && (b[end-1] == ' ' || b[end-1] == '\n' || b[end-1] == '\r' || b[end-1] == '\t') {
		end--
	}
	return b[start:end]
}

// aiChat is the canonical in-process model call (client/ai plane op). It is a
// var so tests can drive execution without a database-backed model API; in
// production it is the real client.AIChat that reaches apps/ai's metered path.
var aiChat = aipeer.AIChat

// ErrIdempotencyConflict is returned when an Idempotency-Key is reused with a
// different request body.
var ErrIdempotencyConflict = errors.New("gateway: idempotency key reused with a different request")

// Execution is the stored outcome of executing one quote. It is kept in the
// per-gateway ExecutionStore so a replayed quote or idempotency key returns the
// SAME body and receipt without a second provider call or a second debit.
type Execution struct {
	Org         string
	QuoteID     string
	ReceiptID   string
	RequestHash []byte
	Status      int
	Body        []byte
	Receipt     *protocol.ExecutionReceipt
	BilledNano  int64
	Replayed    int
}

type execEntry struct {
	done    chan struct{}
	idemKey string
	result  *Execution
	err     error
}

// ExecutionStore is the per-gateway idempotency and reconciliation record. It
// is in-memory and per-process; a durable deployment persists the same records
// under the gateway's data directory.
type ExecutionStore struct {
	mu        sync.Mutex
	byQuote   map[string]*execEntry
	byReceipt map[string]string // receipt id -> quote id
	byIdem    map[string]string // org|idempotency-key -> quote id
	results   map[string]*Execution
}

// NewExecutionStore creates an empty execution store.
func NewExecutionStore() *ExecutionStore {
	return &ExecutionStore{
		byQuote:   make(map[string]*execEntry),
		byReceipt: make(map[string]string),
		byIdem:    make(map[string]string),
		results:   make(map[string]*Execution),
	}
}

// begin resolves a quote or idempotency key to an existing execution (replay)
// or creates a fresh in-flight entry owned by the caller. When owner is true
// the caller MUST call complete with the outcome.
func (s *ExecutionStore) begin(org, idemKey, quoteID string, reqHash []byte) (result *Execution, entry *execEntry, owner bool, err error) {
	s.mu.Lock()
	if idemKey != "" {
		if qid, ok := s.byIdem[org+"|"+idemKey]; ok {
			if prev, exists := s.results[qid]; exists {
				if !bytesEq(prev.RequestHash, reqHash) {
					s.mu.Unlock()
					return nil, nil, false, ErrIdempotencyConflict
				}
				prev.Replayed++
				s.mu.Unlock()
				return prev, nil, false, nil
			}
			quoteID = qid
		}
	}
	if e, ok := s.byQuote[quoteID]; ok {
		s.mu.Unlock()
		<-e.done
		if e.err != nil {
			return nil, nil, false, e.err
		}
		if !bytesEq(e.result.RequestHash, reqHash) {
			return nil, nil, false, ErrIdempotencyConflict
		}
		return e.result, nil, false, nil
	}
	e := &execEntry{done: make(chan struct{}), idemKey: idemKey}
	s.byQuote[quoteID] = e
	if idemKey != "" {
		s.byIdem[org+"|"+idemKey] = quoteID
	}
	s.mu.Unlock()
	return nil, e, true, nil
}

// complete records the outcome of an owned execution and wakes any waiters.
// A transport-level error (err != nil) releases the entry so a retry is allowed;
// a settled outcome (including a provider refusal) is recorded for replay.
func (s *ExecutionStore) complete(e *execEntry, quoteID string, res *Execution, err error) {
	s.mu.Lock()
	e.result = res
	e.err = err
	if err != nil {
		delete(s.byQuote, quoteID)
		delete(s.results, quoteID)
		if e.idemKey != "" {
			for k, v := range s.byIdem {
				if v == quoteID {
					delete(s.byIdem, k)
				}
			}
		}
	} else if res != nil {
		s.results[quoteID] = res
		if res.ReceiptID != "" {
			s.byReceipt[res.ReceiptID] = quoteID
		}
	}
	s.mu.Unlock()
	close(e.done)
}

// byQuoteID returns the stored execution for a quote.
func (s *ExecutionStore) byQuoteID(quoteID string) (*Execution, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.results[quoteID]
	return e, ok
}

// byReceiptID returns the stored execution for a receipt id.
func (s *ExecutionStore) byReceiptID(receiptID string) (*Execution, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	qid, ok := s.byReceipt[receiptID]
	if !ok {
		return nil, false
	}
	e, ok := s.results[qid]
	return e, ok
}

// scheduleIn is the input of /v1/gateway/schedule.
type scheduleIn struct {
	Model    string `json:"model"`
	Strategy string `json:"strategy,omitempty"` // lowest_cost | lowest_ttft | failover_resilient
}

// scheduleOut is the output of /v1/gateway/schedule: the stateless execution
// plan, ordered by price then ID. A client walks Candidates in order, obtaining
// a FRESH quote from each candidate at attempt time so a slow primary cannot
// consume the lifetime of the backup quotes.
type scheduleOut struct {
	Strategy   string      `json:"strategy"`
	Candidates []Candidate `json:"candidates"`
}

// schedule returns a stateless execution plan for a model from the live signed
// directory. Public: no validated principal required. A model-specific cache
// miss is answered from the live registry on every call, so an expired
// advertisement disappears immediately without waiting for the whole directory
// to empty.
func (o ops) schedule(ctx context.Context, in *scheduleIn) (*scheduleOut, error) {
	if in == nil || in.Model == "" {
		return nil, zip.ErrBadRequest("model is required")
	}
	strategy := SchedulingStrategy(in.Strategy)
	if strategy == "" {
		strategy = FailoverResilient
	}
	plan, err := o.s.State.registry.Schedule(in.Model, strategy)
	if err != nil {
		return nil, zip.ErrBadRequest(err.Error())
	}
	return &scheduleOut{Strategy: string(plan.Strategy), Candidates: plan.Candidates}, nil
}

// executeIn is the input of /v1/gateway/execute.
type executeIn struct {
	Quote *protocol.InferenceQuote `json:"quote"`
	// Request is the OpenAI-compatible chat completion body the quote was
	// bound to. Its SHA-256 must equal Quote.RequestHash.
	Request json.RawMessage `json:"request"`
	// IdempotencyKey deduplicates execution across retries; the
	// Idempotency-Key header is used when this is empty.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// executeOut is the output of /v1/gateway/execute: the model API's status and
// OpenAI-compatible body verbatim, plus the signed execution receipt bound to
// the quote, request and output.
type executeOut struct {
	Status     int                        `json:"status"`
	Body       json.RawMessage            `json:"body,omitempty"`
	Receipt    *protocol.ExecutionReceipt `json:"receipt,omitempty"`
	BilledNano int64                      `json:"billed_nano,omitempty"`
	Replayed   bool                       `json:"replayed,omitempty"`
}

// execute fulfils a signed inference quote against the canonical metered model
// API. Requires a validated principal (a payer) because the call is billed to
// that principal through the existing ledger.
//
// Enforced before any provider is reached:
//   - quote signature, expiry, and RequestHash binding to Request;
//   - the quote belongs to THIS gateway (a gateway cannot fulfil another's quote);
//   - the request's completion ceiling does not exceed Quote.MaxTokens.
//
// Idempotent: the same quote (or Idempotency-Key) replays the recorded response
// and receipt without a second provider call or a second debit. A provider
// failure returns the model API's non-2xx status without a receipt so the client
// can fail over to the next candidate with a fresh quote.
func (o ops) execute(ctx context.Context, in *executeIn) (*executeOut, error) {
	if in == nil || in.Quote == nil || len(in.Request) == 0 {
		return nil, zip.ErrBadRequest("quote and request are required")
	}
	c, org, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	if o.s.State.signingKey == nil {
		return nil, zip.Errorf(503, "this gateway cannot execute quotes: no signing key")
	}
	ownID := protocol.PublicKeyID(o.s.State.signingKey.Public().(ed25519.PublicKey))
	if in.Quote.GatewayID != ownID {
		return nil, zip.ErrForbidden("quote is not issued by this gateway")
	}
	reqHash := protocol.RequestHashOf(in.Request)
	if err := in.Quote.Verify(reqHash); err != nil {
		if errors.Is(err, protocol.ErrExpired) {
			return nil, zip.ErrBadRequest("quote expired")
		}
		return nil, zip.ErrBadRequest(err.Error())
	}
	if in.Quote.MaxTokens <= 0 {
		return nil, zip.ErrBadRequest("quote has no max_tokens ceiling")
	}
	reqMax, hasMax := requestMaxTokens(in.Request)
	if hasMax && reqMax > in.Quote.MaxTokens {
		return nil, zip.ErrBadRequest(fmt.Sprintf("request max_tokens %d exceeds quote max_tokens %d", reqMax, in.Quote.MaxTokens))
	}

	idemKey := in.IdempotencyKey
	if idemKey == "" {
		idemKey = c.Header("Idempotency-Key")
	}
	prev, entry, owner, err := o.s.State.executions.begin(org, idemKey, in.Quote.QuoteID, reqHash)
	if err != nil {
		if errors.Is(err, ErrIdempotencyConflict) {
			return nil, zip.Errorf(http.StatusConflict, "%s", err.Error())
		}
		return nil, zip.Errorf(http.StatusBadGateway, "model API: %v", err)
	}
	if !owner {
		return &executeOut{
			Status:     prev.Status,
			Body:       prev.Body,
			Receipt:    prev.Receipt,
			BilledNano: prev.BilledNano,
			Replayed:   true,
		}, nil
	}

	res := &Execution{Org: org, QuoteID: in.Quote.QuoteID, RequestHash: reqHash}
	payload := in.Request
	if !hasMax {
		// The quote's ceiling is written only when the caller named none, so the
		// provider can never emit more than the quote covers (mirrors
		// hanzo.ai/ai outbound ceiling lowering).
		payload = withMaxTokens(in.Request, in.Quote.MaxTokens)
	}
	bought, callErr := aiChat(ctx, &client.ChatIn{Request: payload, ContentType: "application/json"})
	if callErr != nil {
		res.Status = http.StatusBadGateway
		o.s.State.executions.complete(entry, in.Quote.QuoteID, res, callErr)
		return nil, zip.Errorf(http.StatusBadGateway, "model API: %v", callErr)
	}
	res.Status = bought.Status
	res.Body = append([]byte(nil), bought.Body...)

	if bought.Status >= http.StatusBadRequest {
		// A provider/API refusal: no receipt, quote stays usable for a retry or
		// the client fails over to the next candidate.
		o.s.State.executions.complete(entry, in.Quote.QuoteID, res, nil)
		return &executeOut{Status: res.Status, Body: res.Body}, nil
	}

	prompt, completion, total := parseUsage(res.Body)
	if completion > in.Quote.MaxTokens {
		res.Status = http.StatusBadGateway
		o.s.State.executions.complete(entry, in.Quote.QuoteID, res,
			fmt.Errorf("provider returned %d completion tokens over quote max_tokens %d", completion, in.Quote.MaxTokens))
		return nil, zip.Errorf(http.StatusBadGateway, "provider exceeded quote max_tokens")
	}
	var billed int64
	if bought.Billed != nil {
		billed = *bought.Billed
	} else {
		billed = costNano(in.Quote.Price, prompt, completion)
	}
	res.BilledNano = billed
	rec, err := o.signReceipt(in.Quote, reqHash, res.Body, prompt, completion, total, billed)
	if err != nil {
		o.s.State.executions.complete(entry, in.Quote.QuoteID, res, err)
		return nil, zip.Errorf(http.StatusInternalServerError, "sign receipt: %v", err)
	}
	res.Receipt = rec
	res.ReceiptID = rec.ReceiptID
	o.s.State.executions.complete(entry, in.Quote.QuoteID, res, nil)
	return &executeOut{
		Status:     res.Status,
		Body:       res.Body,
		Receipt:    rec,
		BilledNano: billed,
	}, nil
}

// signReceipt builds and signs the execution receipt bound to the quote, the
// request hash, the output hash and the usage the model API reported.
func (o ops) signReceipt(q *protocol.InferenceQuote, reqHash, body []byte, prompt, completion, total int, billed int64) (*protocol.ExecutionReceipt, error) {
	quoteHash, err := protocol.QuoteHashOf(q)
	if err != nil {
		return nil, err
	}
	outSum := sha256.Sum256(body)
	rec := &protocol.ExecutionReceipt{
		ReceiptID:        nonce("rc"),
		QuoteHash:        quoteHash,
		RequestHash:      reqHash,
		OutputHash:       outSum[:],
		Model:            q.Model,
		PromptTokens:     prompt,
		CompletionTokens: completion,
		TotalTokens:      total,
		CostUSD:          billed,
		IssuedAt:         protocol.Now(),
		GatewayID:        q.GatewayID,
	}
	if err := rec.Sign(o.s.State.signingKey); err != nil {
		return nil, err
	}
	return rec, nil
}

// reconcileIn is the input of /v1/gateway/reconcile.
type reconcileIn struct {
	QuoteID string                     `json:"quote_id,omitempty"`
	Receipt *protocol.ExecutionReceipt `json:"receipt,omitempty"`
}

// reconcileOut is the output of /v1/gateway/reconcile.
type reconcileOut struct {
	Matched      bool   `json:"matched"`
	QuoteID      string `json:"quote_id,omitempty"`
	ReceiptID    string `json:"receipt_id,omitempty"`
	ExpectedNano int64  `json:"expected_nano"`
	RecordedNano int64  `json:"recorded_nano"`
	Replays      int    `json:"replays"`
	Reason       string `json:"reason,omitempty"`
}

// reconcile matches a signed execution receipt against the amount this gateway
// recorded as billed by the model API for that quote. Requires a validated
// principal and only reconciles the caller's own executions. Returns
// matched=false with a reason on any mismatch (bad signature, wrong quote,
// tampered cost, unknown execution).
func (o ops) reconcile(ctx context.Context, in *reconcileIn) (*reconcileOut, error) {
	if in == nil || in.Receipt == nil {
		return nil, zip.ErrBadRequest("receipt is required")
	}
	_, org, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	var ex *Execution
	if in.QuoteID != "" {
		ex, _ = o.s.State.executions.byQuoteID(in.QuoteID)
	} else {
		ex, _ = o.s.State.executions.byReceiptID(in.Receipt.ReceiptID)
	}
	if ex == nil {
		return &reconcileOut{Matched: false, Reason: "no recorded execution for receipt"}, nil
	}
	if ex.Org != org {
		return &reconcileOut{Matched: false, Reason: "execution belongs to another organization"}, nil
	}
	if err := ex.Receipt.Verify(ex.Receipt.QuoteHash, ex.Receipt.RequestHash); err != nil {
		return &reconcileOut{Matched: false, Reason: "recorded receipt does not verify: " + err.Error()}, nil
	}
	if in.Receipt.ReceiptID != ex.ReceiptID {
		return &reconcileOut{Matched: false, Reason: "receipt id does not match recorded execution"}, nil
	}
	if err := in.Receipt.Verify(ex.Receipt.QuoteHash, ex.Receipt.RequestHash); err != nil {
		return &reconcileOut{Matched: false, Reason: "submitted receipt does not verify: " + err.Error()}, nil
	}
	if in.Receipt.CostUSD != ex.BilledNano || in.Receipt.CostUSD != ex.Receipt.CostUSD {
		return &reconcileOut{
			Matched:      false,
			QuoteID:      ex.QuoteID,
			ReceiptID:    ex.ReceiptID,
			ExpectedNano: ex.BilledNano,
			RecordedNano: in.Receipt.CostUSD,
			Reason:       "receipt cost does not match the amount the model API billed",
		}, nil
	}
	if in.Receipt.TotalTokens != ex.Receipt.TotalTokens || in.Receipt.CompletionTokens != ex.Receipt.CompletionTokens {
		return &reconcileOut{
			Matched:      false,
			QuoteID:      ex.QuoteID,
			ReceiptID:    ex.ReceiptID,
			ExpectedNano: ex.BilledNano,
			RecordedNano: in.Receipt.CostUSD,
			Reason:       "receipt usage does not match the recorded execution",
		}, nil
	}
	return &reconcileOut{
		Matched:      true,
		QuoteID:      ex.QuoteID,
		ReceiptID:    ex.ReceiptID,
		ExpectedNano: ex.BilledNano,
		RecordedNano: in.Receipt.CostUSD,
		Replays:      ex.Replayed,
	}, nil
}

// requestMaxTokens reads max_tokens from an OpenAI-compatible request body.
func requestMaxTokens(body []byte) (int, bool) {
	var fields struct {
		MaxTokens           *int `json:"max_tokens"`
		MaxCompletionTokens *int `json:"max_completion_tokens"`
	}
	if err := json.Unmarshal(body, &fields); err != nil {
		return 0, false
	}
	if fields.MaxTokens != nil {
		return *fields.MaxTokens, true
	}
	if fields.MaxCompletionTokens != nil {
		return *fields.MaxCompletionTokens, true
	}
	return 0, false
}

// withMaxTokens returns body with max_tokens set to limit, leaving every other
// field untouched. Used only when the quote carries a ceiling and the caller
// named none.
func withMaxTokens(body []byte, limit int) []byte {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return body
	}
	if _, ok := fields["max_tokens"]; ok {
		return body
	}
	if _, ok := fields["max_completion_tokens"]; ok {
		return body
	}
	fields["max_tokens"] = json.RawMessage(fmt.Sprintf("%d", limit))
	out, err := json.Marshal(fields)
	if err != nil {
		return body
	}
	return out
}

// parseUsage reads the OpenAI usage block from a response body.
func parseUsage(body []byte) (prompt, completion, total int) {
	var resp struct {
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Usage == nil {
		return 0, 0, 0
	}
	p, c, t := resp.Usage.PromptTokens, resp.Usage.CompletionTokens, resp.Usage.TotalTokens
	if t == 0 {
		t = p + c
	}
	return p, c, t
}

func bytesEq(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
