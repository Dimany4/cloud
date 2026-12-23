package gateway

import (
	"testing"
	"time"

	"hanzo.ai/cloud/apps/gateway/protocol"
)

func TestQuoteAndExecuteReceipt(t *testing.T) {
	r := NewRegistry()
	priv, id := mkKey(t)
	a := mkAnnouncement(t, id, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}

	body := []byte(`{"model":"enso","messages":[{"role":"user","content":"hello"}]}`)
	q, err := r.Quote(protocol.QuoteRequest{
		GatewayID:   id,
		Model:       "enso",
		MaxTokens:   128,
		RequestBody: body,
		Price:       2000,
	}, 300, priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Verify(protocol.RequestHashOf(body)); err != nil {
		t.Fatalf("quote verify: %v", err)
	}

	signed := &InferenceQuoteSigned{
		InferenceQuote:   *q,
		RequestBody:      body,
		PromptTokens:     5,
		CompletionTokens: 3,
	}
	output := []byte(`{"id":"chatcmpl-1","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	rec, err := r.ExecuteReceipt(signed, output, priv)
	if err != nil {
		t.Fatal(err)
	}
	quoteHash, err2 := protocol.QuoteHashOf(q)
	if err2 != nil {
		t.Fatal(err2)
	}
	if err := rec.Verify(quoteHash, protocol.RequestHashOf(body)); err != nil {
		t.Fatalf("receipt verify: %v", err)
	}
	if rec.GatewayID != id {
		t.Fatalf("wrong gateway %q", rec.GatewayID)
	}
	if rec.TotalTokens != 8 {
		t.Fatalf("wrong total %d", rec.TotalTokens)
	}
	expectedCost := int64(2000 * 8 / 1_000_000)
	if rec.CostUSD != expectedCost {
		t.Fatalf("wrong cost %d, want %d", rec.CostUSD, expectedCost)
	}

	// Mismatched request hash on receipt: re-sign after tampering so the
	// signature is still valid but the hash binding is wrong.
	badRec := *rec
	badRec.RequestHash = []byte("tampered")
	if err := badRec.Sign(priv); err != nil {
		t.Fatal(err)
	}
	quoteHash, _ = protocol.QuoteHashOf(q)
	if err := badRec.Verify(quoteHash, protocol.RequestHashOf(body)); err != protocol.ErrMismatchedHash {
		t.Fatalf("expected ErrMismatchedHash, got %v", err)
	}
}

func TestQuoteExpired(t *testing.T) {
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
	_, err := r.Quote(protocol.QuoteRequest{
		GatewayID:   id,
		Model:       "enso",
		MaxTokens:   128,
		RequestBody: []byte("{}"),
		Price:       2000,
	}, 300, priv)
	if err != protocol.ErrExpired {
		t.Fatalf("expected ErrExpired, got %v", err)
	}
}

func TestVerifyReceipt(t *testing.T) {
	r := NewRegistry()
	priv, id := mkKey(t)
	a := mkAnnouncement(t, id, priv, "enso")
	if err := r.Announce(a); err != nil {
		t.Fatal(err)
	}

	body := []byte(`{"model":"enso"}`)
	q, err := r.Quote(protocol.QuoteRequest{
		GatewayID:   id,
		Model:       "enso",
		MaxTokens:   128,
		RequestBody: body,
		Price:       2000,
	}, 300, priv)
	if err != nil {
		t.Fatal(err)
	}
	signed := &InferenceQuoteSigned{
		InferenceQuote:   *q,
		RequestBody:      body,
		PromptTokens:     1,
		CompletionTokens: 1,
	}
	rec, err := r.ExecuteReceipt(signed, []byte("ok"), priv)
	if err != nil {
		t.Fatal(err)
	}
	reqHash := protocol.RequestHashOf(body)
	if err := VerifyReceipt(rec, q, reqHash); err != nil {
		t.Fatalf("VerifyReceipt: %v", err)
	}
	// Wrong request hash.
	if err := VerifyReceipt(rec, q, []byte("different")); err != protocol.ErrMismatchedHash {
		t.Fatalf("expected ErrMismatchedHash, got %v", err)
	}
}
