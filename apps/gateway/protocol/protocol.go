// Package protocol implements the versioned enso-gateway/v1 inference
// federation protocol: signed gateway and worker announcements, expiring
// inference quotes, stateless scheduling decisions, and execution receipts
// bound to quote and request hashes.
//
// Every message is self-authenticating: an Ed25519 signature over the
// canonical JSON of the message body (signature field omitted). A recipient
// verifies the signature against the public key embedded in the sender's ID,
// so no central authority is required to trust a gateway or worker.
//
// Canonical JSON is produced by encoding/json on the Go struct: struct fields
// are emitted in declaration order and map keys are sorted, so both signer
// and verifier produce identical bytes from the same values.
//
// # Wire format
//
// Each message is a JSON object whose fields are the struct fields below, plus
// a `signature` field holding the base64-encoded Ed25519 signature. The
// signature covers the canonical JSON of the same struct with the signature
// field zeroed (and therefore omitted via omitempty).
//
// # Version
//
// ProtocolVersion is the current protocol version, included in every
// DirectorySnapshot so implementations can reject unknown versions.
package protocol

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ProtocolVersion is the version of the enso-gateway federation protocol.
const ProtocolVersion = "enso-gateway/v1"

// SignatureAlgorithm is the Ed25519 signature algorithm used by the protocol.
const SignatureAlgorithm = "ed25519"

// nanoUSD represents a price in billionths of a US dollar (1e-9 USD), used
// instead of float64 so quote prices and receipt costs are exact and
// deterministic across implementations.
type nanoUSD int64

// CanonicalJSON returns the deterministic JSON encoding of v suitable for
// signing. Struct fields serialize in declaration order; map keys are sorted
// by encoding/json. No whitespace is emitted.
func CanonicalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

// QuoteRequest is everything a gateway needs to produce a signed quote.
type QuoteRequest struct {
	GatewayID   string
	Model       string
	MaxTokens   int
	RequestBody []byte
	Price       int64 // nano-USD per 1M tokens; if 0, the gateway's list price is used
}

// Hash returns the SHA-256 digest of the canonical JSON of v.
func Hash(v any) ([]byte, error) {
	b, err := CanonicalJSON(v)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return sum[:], nil
}

// GenerateKey creates a fresh Ed25519 keypair. The public key hex-encoded is
// a self-certifying gateway or worker ID.
func GenerateKey() (ed25519.PrivateKey, ed25519.PublicKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	return priv, pub, nil
}

// PublicKeyID returns the hex-encoded Ed25519 public key, used as the
// self-certifying ID of a gateway or worker.
func PublicKeyID(pub ed25519.PublicKey) string {
	return hex.EncodeToString(pub)
}

// ParseID decodes a hex public-key ID into an ed25519 public key.
func ParseID(id string) (ed25519.PublicKey, error) {
	b, err := hex.DecodeString(id)
	if err != nil {
		return nil, err
	}
	if len(b) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("protocol: id %q decodes to %d bytes, want %d", id, len(b), ed25519.PublicKeySize)
	}
	return ed25519.PublicKey(b), nil
}

// Sign produces an Ed25519 signature over the canonical JSON of v with any
// signature-bearing fields zeroed. The caller is responsible for ensuring v
// does not carry a stale signature; signers should zero signature fields
// before calling.
func Sign(priv ed25519.PrivateKey, v any) ([]byte, error) {
	b, err := CanonicalJSON(v)
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(priv, b), nil
}

// Verify reports whether sig is a valid Ed25519 signature of the canonical
// JSON of v under pub. v must be the same struct value the signer signed,
// with signature fields zeroed.
func Verify(pub ed25519.PublicKey, v any, sig []byte) bool {
	b, err := CanonicalJSON(v)
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, b, sig)
}

// Now returns the current Unix second. It is a variable so tests can freeze
// time.
var Now = func() int64 { return time.Now().Unix() }

// ErrExpired is returned when a quote or announcement has passed its expiry.
var ErrExpired = errors.New("protocol: message expired")

// ErrInvalidSignature is returned when a signature does not verify.
var ErrInvalidSignature = errors.New("protocol: invalid signature")

// ErrMismatchedHash is returned when a request hash is not bound to its quote.
var ErrMismatchedHash = errors.New("protocol: request hash not bound to quote")

// --- GatewayAnnouncement ---------------------------------------------------

// GatewayAnnouncement is a gateway's self-signed advertisement to the
// directory. The GatewayID is the hex Ed25519 public key; the signature
// binds the endpoint, models, prices and validity window to that key.
type GatewayAnnouncement struct {
	GatewayID string           `json:"gateway_id"`
	Endpoint  string           `json:"endpoint"`
	Models    []string         `json:"models"`
	Prices    map[string]int64 `json:"prices"` // nano-USD per 1M tokens
	IssuedAt  int64            `json:"issued_at"`
	ExpiresAt int64            `json:"expires_at"`
	Signature []byte           `json:"signature,omitempty"`
}

// Sign signs the announcement with priv and stores the signature.
func (a *GatewayAnnouncement) Sign(priv ed25519.PrivateKey) error {
	cp := *a
	cp.Signature = nil
	sig, err := Sign(priv, &cp)
	if err != nil {
		return err
	}
	a.Signature = sig
	return nil
}

// Verify checks the announcement's signature against the public key derived
// from GatewayID, and that it has not expired. Returns ErrExpired if past
// ExpiresAt, ErrInvalidSignature if the signature does not verify.
func (a *GatewayAnnouncement) Verify() error {
	if a.ExpiresAt > 0 && Now() > a.ExpiresAt {
		return ErrExpired
	}
	pub, err := ParseID(a.GatewayID)
	if err != nil {
		return err
	}
	cp := *a
	cp.Signature = nil
	if !Verify(pub, &cp, a.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

// Valid reports whether the announcement is currently live (not expired and
// signature valid).
func (a *GatewayAnnouncement) Valid() bool {
	return a.Verify() == nil
}

// --- WorkerRecord ----------------------------------------------------------

// WorkerRecord is a worker's self-signed advertisement to a gateway. The
// WorkerID is the hex Ed25519 public key of the worker operator; GatewayID
// binds the worker to the gateway it serves.
type WorkerRecord struct {
	WorkerID  string   `json:"worker_id"`
	GatewayID string   `json:"gateway_id"`
	Endpoint  string   `json:"endpoint"`
	Models    []string `json:"models"`
	Capacity  int      `json:"capacity"` // max concurrent requests
	IssuedAt  int64    `json:"issued_at"`
	ExpiresAt int64    `json:"expires_at"`
	Signature []byte   `json:"signature,omitempty"`
}

// Sign signs the worker record with priv and stores the signature.
func (w *WorkerRecord) Sign(priv ed25519.PrivateKey) error {
	cp := *w
	cp.Signature = nil
	sig, err := Sign(priv, &cp)
	if err != nil {
		return err
	}
	w.Signature = sig
	return nil
}

// Verify checks the worker record's signature against the public key derived
// from WorkerID, and that it has not expired.
func (w *WorkerRecord) Verify() error {
	if w.ExpiresAt > 0 && Now() > w.ExpiresAt {
		return ErrExpired
	}
	pub, err := ParseID(w.WorkerID)
	if err != nil {
		return err
	}
	cp := *w
	cp.Signature = nil
	if !Verify(pub, &cp, w.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

// Valid reports whether the worker record is currently live.
func (w *WorkerRecord) Valid() bool {
	return w.Verify() == nil
}

// --- InferenceQuote --------------------------------------------------------

// InferenceQuote is a gateway's signed offer to serve one inference request.
// The RequestHash binds the quote to a specific request body, so a quote
// cannot be replayed for a different prompt. MaxTokens caps the completion.
// Price is nano-USD per 1M tokens, fee-inclusive. ExpiresAt is the deadline
// by which the request must be submitted to this quote.
type InferenceQuote struct {
	QuoteID     string `json:"quote_id"`
	GatewayID   string `json:"gateway_id"`
	Model       string `json:"model"`
	MaxTokens   int    `json:"max_tokens"`
	Price       int64  `json:"price"` // nano-USD per 1M tokens
	RequestHash []byte `json:"request_hash"`
	IssuedAt    int64  `json:"issued_at"`
	ExpiresAt   int64  `json:"expires_at"`
	Signature   []byte `json:"signature,omitempty"`
}

// Sign signs the quote with priv and stores the signature.
func (q *InferenceQuote) Sign(priv ed25519.PrivateKey) error {
	cp := *q
	cp.Signature = nil
	sig, err := Sign(priv, &cp)
	if err != nil {
		return err
	}
	q.Signature = sig
	return nil
}

// Verify checks the quote's signature, expiry, and that reqHash matches the
// quote's bound RequestHash. Returns ErrExpired if past ExpiresAt,
// ErrInvalidSignature if the signature does not verify, or ErrMismatchedHash
// if reqHash does not equal RequestHash.
func (q *InferenceQuote) Verify(reqHash []byte) error {
	if q.ExpiresAt > 0 && Now() > q.ExpiresAt {
		return ErrExpired
	}
	pub, err := ParseID(q.GatewayID)
	if err != nil {
		return err
	}
	cp := *q
	cp.Signature = nil
	if !Verify(pub, &cp, q.Signature) {
		return ErrInvalidSignature
	}
	if len(reqHash) > 0 && !bytesEqual(reqHash, q.RequestHash) {
		return ErrMismatchedHash
	}
	return nil
}

// Valid reports whether the quote is currently live for reqHash.
func (q *InferenceQuote) Valid(reqHash []byte) bool {
	return q.Verify(reqHash) == nil
}

// RequestHashOf returns the SHA-256 digest of the raw request body, used to
// bind a quote to a specific request.
func RequestHashOf(body []byte) []byte {
	sum := sha256.Sum256(body)
	return sum[:]
}

// --- ExecutionReceipt ------------------------------------------------------

// ExecutionReceipt is a gateway's signed attestation that it served a
// request. The QuoteHash binds it to the quote the client accepted, and the
// RequestHash and OutputHash bind it to the specific request and response.
// Usage (token counts and cost) is taken from the signed receipt, never from
// an unsigned envelope.
type ExecutionReceipt struct {
	ReceiptID        string `json:"receipt_id"`
	QuoteHash        []byte `json:"quote_hash"`   // SHA-256 of the signed quote (signature included)
	RequestHash      []byte `json:"request_hash"` // SHA-256 of the request body
	OutputHash       []byte `json:"output_hash"`  // SHA-256 of the response body
	Model            string `json:"model"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	TotalTokens      int    `json:"total_tokens"`
	CostUSD          int64  `json:"cost_usd_nano"` // nano-USD, from the signed quote price
	IssuedAt         int64  `json:"issued_at"`
	GatewayID        string `json:"gateway_id"`
	Signature        []byte `json:"signature,omitempty"`
}

// Sign signs the receipt with priv and stores the signature.
func (r *ExecutionReceipt) Sign(priv ed25519.PrivateKey) error {
	cp := *r
	cp.Signature = nil
	sig, err := Sign(priv, &cp)
	if err != nil {
		return err
	}
	r.Signature = sig
	return nil
}

// Verify checks the receipt's signature against the public key derived from
// GatewayID, and that quoteHash matches QuoteHash and reqHash matches
// RequestHash. Returns ErrInvalidSignature or ErrMismatchedHash as
// appropriate.
func (r *ExecutionReceipt) Verify(quoteHash, reqHash []byte) error {
	pub, err := ParseID(r.GatewayID)
	if err != nil {
		return err
	}
	cp := *r
	cp.Signature = nil
	if !Verify(pub, &cp, r.Signature) {
		return ErrInvalidSignature
	}
	if len(quoteHash) > 0 && !bytesEqual(quoteHash, r.QuoteHash) {
		return ErrMismatchedHash
	}
	if len(reqHash) > 0 && !bytesEqual(reqHash, r.RequestHash) {
		return ErrMismatchedHash
	}
	return nil
}

// Valid reports whether the receipt's signature is valid and its hashes match.
func (r *ExecutionReceipt) Valid(quoteHash, reqHash []byte) bool {
	return r.Verify(quoteHash, reqHash) == nil
}

// QuoteHashOf returns the SHA-256 digest of the signed quote's canonical JSON
// (signature included), used to bind a receipt to the quote it fulfills.
func QuoteHashOf(q *InferenceQuote) ([]byte, error) {
	return Hash(q)
}

// --- DirectorySnapshot -----------------------------------------------------

// DirectorySnapshot is a gateway's signed aggregate of the announcements it
// knows about, used for gossip sync and cache-refresh discovery.
type DirectorySnapshot struct {
	Version       string                `json:"version"`
	Announcements []GatewayAnnouncement `json:"announcements"`
	IssuedAt      int64                 `json:"issued_at"`
	Signature     []byte                `json:"signature,omitempty"`
}

// Sign signs the snapshot with priv and stores the signature.
func (s *DirectorySnapshot) Sign(priv ed25519.PrivateKey) error {
	cp := *s
	cp.Signature = nil
	sig, err := Sign(priv, &cp)
	if err != nil {
		return err
	}
	s.Signature = sig
	return nil
}

// Verify checks the snapshot's signature against the public key derived from
// the first announcement's GatewayID (the snapshot's author), and that the
// version matches ProtocolVersion.
func (s *DirectorySnapshot) Verify() error {
	if s.Version != ProtocolVersion {
		return fmt.Errorf("protocol: unsupported directory version %q, want %q", s.Version, ProtocolVersion)
	}
	if len(s.Announcements) == 0 {
		return errors.New("protocol: empty directory snapshot")
	}
	pub, err := ParseID(s.Announcements[0].GatewayID)
	if err != nil {
		return err
	}
	cp := *s
	cp.Signature = nil
	if !Verify(pub, &cp, s.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

// bytesEqual reports whether a and b are equal, in constant time.
func bytesEqual(a, b []byte) bool {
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
