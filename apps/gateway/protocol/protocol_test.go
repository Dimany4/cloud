package protocol

import (
	"crypto/ed25519"
	"testing"
	"time"
)

func TestGenerateKeyAndSignVerify(t *testing.T) {
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	if len(pub) != ed25519.PublicKeySize {
		t.Fatalf("bad pub key size %d", len(pub))
	}

	id := PublicKeyID(pub)
	if id == "" {
		t.Fatal("empty id")
	}
	pub2, err := ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	if string(pub2) != string(pub) {
		t.Fatal("round-trip id mismatch")
	}

	type msg struct {
		Foo string `json:"foo"`
		Bar int64  `json:"bar"`
	}
	m := &msg{Foo: "hello", Bar: 42}
	sig, err := Sign(priv, m)
	if err != nil {
		t.Fatal(err)
	}
	if !Verify(pub, m, sig) {
		t.Fatal("signature did not verify")
	}
	// Tamper: change a field, signature must fail.
	m2 := &msg{Foo: "tampered", Bar: 42}
	if Verify(pub, m2, sig) {
		t.Fatal("tampered message verified")
	}
}

func TestHash(t *testing.T) {
	type m struct {
		A string `json:"a"`
		B int    `json:"b"`
	}
	h1, err := Hash(&m{A: "x", B: 1})
	if err != nil {
		t.Fatal(err)
	}
	h2, err := Hash(&m{B: 1, A: "x"}) // different field order in source, same canonical JSON
	if err != nil {
		t.Fatal(err)
	}
	if string(h1) != string(h2) {
		t.Fatal("canonical hash not order-independent for structs")
	}
	if len(h1) != 32 {
		t.Fatalf("bad hash len %d", len(h1))
	}
}

func TestGatewayAnnouncement(t *testing.T) {
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := PublicKeyID(pub)

	a := &GatewayAnnouncement{
		GatewayID: id,
		Endpoint:  "https://gw.example.com",
		Models:    []string{"enso", "enso-ultra"},
		Prices:    map[string]int64{"enso": 1000},
		IssuedAt:  time.Now().Unix(),
		ExpiresAt: time.Now().Add(300).Unix(),
	}
	if err := a.Sign(priv); err != nil {
		t.Fatal(err)
	}
	if err := a.Verify(); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !a.Valid() {
		t.Fatal("not valid")
	}

	// Expired: expiry is checked before signature.
	old := *a
	old.ExpiresAt = time.Now().Add(-time.Second).Unix()
	if err := old.Verify(); err != ErrExpired {
		t.Fatalf("expected ErrExpired, got %v", err)
	}

	// Bad signature.
	bad := *a
	bad.Signature = append([]byte{}, bad.Signature...)
	bad.Signature[0] ^= 0xff
	if err := bad.Verify(); err != ErrInvalidSignature {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}
}

func TestInferenceQuoteBinding(t *testing.T) {
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := PublicKeyID(pub)

	body := []byte(`{"model":"enso","messages":[{"role":"user","content":"hi"}]}`)
	reqHash := RequestHashOf(body)

	q := &InferenceQuote{
		QuoteID:     "qt-1",
		GatewayID:   id,
		Model:       "enso",
		MaxTokens:   128,
		Price:       2000,
		RequestHash: reqHash,
		IssuedAt:    time.Now().Unix(),
		ExpiresAt:   time.Now().Add(300).Unix(),
	}
	if err := q.Sign(priv); err != nil {
		t.Fatal(err)
	}
	if err := q.Verify(reqHash); err != nil {
		t.Fatalf("verify: %v", err)
	}

	// Mismatched request hash.
	other := []byte(`{"model":"enso","messages":[{"role":"user","content":"bye"}]}`)
	if err := q.Verify(RequestHashOf(other)); err != ErrMismatchedHash {
		t.Fatalf("expected ErrMismatchedHash, got %v", err)
	}
}

func TestExecutionReceiptBinding(t *testing.T) {
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := PublicKeyID(pub)

	q := &InferenceQuote{
		QuoteID:     "qt-1",
		GatewayID:   id,
		Model:       "enso",
		MaxTokens:   128,
		Price:       2000,
		RequestHash: []byte("hash"),
		IssuedAt:    time.Now().Unix(),
		ExpiresAt:   time.Now().Add(300).Unix(),
	}
	if err := q.Sign(priv); err != nil {
		t.Fatal(err)
	}

	quoteHash, err := QuoteHashOf(q)
	if err != nil {
		t.Fatal(err)
	}

	r := &ExecutionReceipt{
		ReceiptID:        "rc-1",
		QuoteHash:        quoteHash,
		RequestHash:      []byte("hash"),
		OutputHash:       []byte("out"),
		Model:            "enso",
		PromptTokens:     5,
		CompletionTokens: 3,
		TotalTokens:      8,
		CostUSD:          16000,
		IssuedAt:         time.Now().Unix(),
		GatewayID:        id,
	}
	if err := r.Sign(priv); err != nil {
		t.Fatal(err)
	}
	if err := r.Verify(quoteHash, []byte("hash")); err != nil {
		t.Fatalf("verify: %v", err)
	}
	// Wrong quote hash.
	if err := r.Verify([]byte("wrong"), []byte("hash")); err != ErrMismatchedHash {
		t.Fatalf("expected ErrMismatchedHash, got %v", err)
	}
}
