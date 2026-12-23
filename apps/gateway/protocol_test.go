package gateway

import (
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hanzo.ai/cloud/apps/gateway/edge"
	"hanzo.ai/cloud/apps/gateway/protocol"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/audit"
	"zap-proto.io/zip"
)

// mountProtocolApp builds /v1/gateway with a signing key so quote ops work.
// Returns the app, the gateway's private key, and its public-key ID.
func mountProtocolApp(t *testing.T) (*zip.App, ed25519.PrivateKey, string) {
	t.Helper()
	return mountProtocolAppKey(t, nil)
}

func mountProtocolAppKey(t *testing.T, key ed25519.PrivateKey) (*zip.App, ed25519.PrivateKey, string) {
	t.Helper()
	st, err := edge.New(t.TempDir(), "admin", edge.Policy{PerIPRPM: 100, WindowSec: 1})
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	trail, err := audit.Open(t.TempDir(), "audit", nil)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	t.Cleanup(func() { _ = trail.Close() })
	app := zip.New(zip.Config{})
	compose(app)
	priv := key
	if priv == nil {
		priv, _, err = protocol.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
	}
	gwID := protocol.PublicKeyID(priv.Public().(ed25519.PublicKey))
	if err := mount(app, cloud.Deps{Audit: trail}, st, nil, priv); err != nil {
		t.Fatalf("Use:  %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return app, priv, gwID
}

func announceBody(t *testing.T, priv ed25519.PrivateKey, id string, price int64, models ...string) string {
	return announceBodyTTL(t, priv, id, price, 300, models...)
}

func announceBodyTTL(t *testing.T, priv ed25519.PrivateKey, id string, price, ttl int64, models ...string) string {
	t.Helper()
	a := &protocol.GatewayAnnouncement{
		GatewayID: id,
		Endpoint:  "https://" + id[:8] + ".gateway.example.com",
		Models:    models,
		Prices:    map[string]int64{models[0]: price},
		IssuedAt:  timeNow(),
		ExpiresAt: timeNow() + ttl,
	}
	if err := a.Sign(priv); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(a)
	return string(b)
}

func postJSON(t *testing.T, app *zip.App, path, body string, hdr map[string]string) (int, string) {
	t.Helper()
	return call(t, app, http.MethodPost, path, body, hdr)
}

func TestProtocolHandler(t *testing.T) {
	app, _, _ := mountProtocolApp(t)
	req := httptest.NewRequest(http.MethodGet, "/v1/gateway/protocol", nil)
	res, err := app.Test(req, zip.TestConfig{Timeout: 30 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("GET /v1/gateway/protocol: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("protocol: %d", res.StatusCode)
	}
	var info struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(res.Body).Decode(&info); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if info.Version != protocol.ProtocolVersion {
		t.Fatalf("version = %q, want %q", info.Version, protocol.ProtocolVersion)
	}
}

func TestAnnounceHandler(t *testing.T) {
	app, _, _ := mountProtocolApp(t)
	annPriv, pub, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := protocol.PublicKeyID(pub)
	code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, annPriv, id, 1000, "enso"), nil)
	if code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	// Tampered announcement is refused.
	a := &protocol.GatewayAnnouncement{
		GatewayID: id, Endpoint: "https://evil.example.com", Models: []string{"enso"},
		Prices: map[string]int64{"enso": 1}, IssuedAt: timeNow(), ExpiresAt: timeNow() + 300,
	}
	if err := a.Sign(annPriv); err != nil {
		t.Fatal(err)
	}
	a.Endpoint = "https://tampered.example.com"
	b, _ := json.Marshal(a)
	if code, _ := postJSON(t, app, "/v1/gateway/announce", string(b), nil); code != http.StatusBadRequest {
		t.Fatalf("tampered announce: %d, want 400", code)
	}
}

func TestQuoteHandler(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	chatBody := `{"model":"enso","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	quoteReq := map[string]any{
		"gateway_id": gwID,
		"model":      "enso",
		"max_tokens": 16,
		"request":    json.RawMessage(chatBody),
	}
	quoteBody, _ := json.Marshal(quoteReq)
	code, body := postJSON(t, app, "/v1/gateway/quote", string(quoteBody), nil)
	if code != http.StatusOK {
		t.Fatalf("quote: %d %s", code, body)
	}
	var out struct {
		Quote *protocol.InferenceQuote `json:"quote"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Quote == nil {
		t.Fatal("no quote in response")
	}
	// The quote binds SHA-256 of the INFERENCE request, not of the quote envelope.
	if err := out.Quote.Verify(protocol.RequestHashOf([]byte(chatBody))); err != nil {
		t.Fatalf("quote verify against inference request: %v", err)
	}
	if err := out.Quote.Verify(protocol.RequestHashOf([]byte(`{"model":"other"}`))); err == nil {
		t.Fatal("quote verified against a different request body")
	}
}

func TestVerifyReceiptHandler(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	body := `{"model":"enso","messages":[{"role":"user","content":"hi"}]}`
	reqHash := protocol.RequestHashOf([]byte(body))
	q := &protocol.InferenceQuote{
		QuoteID:     "qt-1",
		GatewayID:   gwID,
		Model:       "enso",
		MaxTokens:   128,
		Price:       2000,
		RequestHash: reqHash,
		IssuedAt:    timeNow(),
		ExpiresAt:   timeNow() + 300,
	}
	if err := q.Sign(priv); err != nil {
		t.Fatal(err)
	}
	quoteHash, err := protocol.QuoteHashOf(q)
	if err != nil {
		t.Fatal(err)
	}
	rec := &protocol.ExecutionReceipt{
		ReceiptID:        "rc-1",
		QuoteHash:        quoteHash,
		RequestHash:      reqHash,
		OutputHash:       []byte("out"),
		Model:            "enso",
		PromptTokens:     5,
		CompletionTokens: 3,
		TotalTokens:      8,
		CostUSD:          16000,
		IssuedAt:         timeNow(),
		GatewayID:        gwID,
	}
	if err := rec.Sign(priv); err != nil {
		t.Fatal(err)
	}
	in := map[string]any{"receipt": rec, "quote": q, "request_hash": reqHash}
	inBody, _ := json.Marshal(in)
	code, resp := postJSON(t, app, "/v1/gateway/receipt/verify", string(inBody), nil)
	if code != http.StatusOK {
		t.Fatalf("verify-receipt: %d %s", code, resp)
	}
	var out struct {
		Valid  bool   `json:"valid"`
		Reason string `json:"reason,omitempty"`
	}
	if err := json.Unmarshal([]byte(resp), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !out.Valid {
		t.Fatalf("receipt should be valid, reason: %q", out.Reason)
	}
}

func TestDirectoryHandler(t *testing.T) {
	app, _, _ := mountProtocolApp(t)
	annPriv, pub, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := protocol.PublicKeyID(pub)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, annPriv, id, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/gateway/directory", nil)
	res, err := app.Test(req, zip.TestConfig{Timeout: 30 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("GET /v1/gateway/directory: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("directory: %d", res.StatusCode)
	}
	var out struct {
		Gateways []*protocol.GatewayAnnouncement `json:"gateways"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Gateways) != 1 {
		t.Fatalf("expected 1 gateway in directory, got %d", len(out.Gateways))
	}
}
