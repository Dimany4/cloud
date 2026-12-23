package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/cloud/apps/gateway/protocol"
	"hanzo.ai/cloud/client"
	"zap-proto.io/zip"
)

func timeNow() int64 { return time.Now().Unix() }

const testChatBody = `{"model":"enso","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`

const testOpenAIResp = `{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"enso","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`

// fakeAIChat installs a scripted model API call and returns the call counter
// and the last request body.
func fakeAIChat(t *testing.T, status int, body string, billed int64, failFirst bool) (*atomic.Int64, *atomic.Value) {
	t.Helper()
	var calls atomic.Int64
	var last atomic.Value
	prev := aiChat
	aiChat = func(ctx context.Context, in *client.ChatIn) (*client.Chat, error) {
		n := calls.Add(1)
		last.Store(append([]byte(nil), in.Request...))
		if failFirst && n == 1 {
			return &client.Chat{Status: http.StatusServiceUnavailable, Body: []byte(`{"error":{"message":"upstream down"}}`)}, nil
		}
		return &client.Chat{Status: status, Body: []byte(body), Billed: &billed}, nil
	}
	t.Cleanup(func() { aiChat = prev })
	return &calls, &last
}

// quoteViaHTTP asks app for a signed quote bound to reqBody.
func quoteViaHTTP(t *testing.T, app *zip.App, gwID, model string, maxTokens int, reqBody string) *protocol.InferenceQuote {
	t.Helper()
	quoteReq := map[string]any{
		"gateway_id": gwID,
		"model":      model,
		"max_tokens": maxTokens,
		"request":    json.RawMessage(reqBody),
	}
	qb, _ := json.Marshal(quoteReq)
	code, body := postJSON(t, app, "/v1/gateway/quote", string(qb), nil)
	if code != http.StatusOK {
		t.Fatalf("quote: %d %s", code, body)
	}
	var out struct {
		Quote *protocol.InferenceQuote `json:"quote"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil || out.Quote == nil {
		t.Fatalf("decode quote: %v (%s)", err, body)
	}
	return out.Quote
}

func TestExecuteQuoteAndReconcile(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 2_000_000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	calls, last := fakeAIChat(t, http.StatusOK, testOpenAIResp, 16000, false)

	q := quoteViaHTTP(t, app, gwID, "enso", 16, testChatBody)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("execute: %d %s", code, resp)
	}
	var out executeOut
	if err := json.Unmarshal([]byte(resp), &out); err != nil {
		t.Fatalf("decode execute: %v", err)
	}
	if out.Status != http.StatusOK {
		t.Fatalf("execute status = %d, body = %s", out.Status, out.Body)
	}
	if out.Receipt == nil {
		t.Fatalf("execute returned no receipt: %s", resp)
	}
	if out.Replayed {
		t.Fatal("first execute reported replayed")
	}
	if out.BilledNano != 16000 {
		t.Fatalf("billed = %d, want 16000", out.BilledNano)
	}
	reqHash := protocol.RequestHashOf([]byte(testChatBody))
	if err := VerifyReceipt(out.Receipt, q, reqHash); err != nil {
		t.Fatalf("receipt verify: %v", err)
	}
	if out.Receipt.CompletionTokens != 3 || out.Receipt.PromptTokens != 5 || out.Receipt.TotalTokens != 8 {
		t.Fatalf("receipt usage = %+v", out.Receipt)
	}
	if calls.Load() != 1 {
		t.Fatalf("model API called %d times, want 1", calls.Load())
	}
	if got := string(last.Load().([]byte)); got != testChatBody {
		t.Fatalf("model API got %q, want original body", got)
	}

	// Replay by quote: same response, same receipt, NO second model call.
	code, resp = postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("replay execute: %d %s", code, resp)
	}
	var replay executeOut
	if err := json.Unmarshal([]byte(resp), &replay); err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if !replay.Replayed {
		t.Fatal("replay did not report Replayed")
	}
	if replay.Receipt == nil || replay.Receipt.ReceiptID != out.Receipt.ReceiptID {
		t.Fatalf("replay receipt differs: %+v", replay.Receipt)
	}
	if calls.Load() != 1 {
		t.Fatalf("replay called the model API again: %d calls", calls.Load())
	}

	// Reconcile: matched for the owning org.
	recBody, _ := json.Marshal(map[string]any{"quote_id": q.QuoteID, "receipt": out.Receipt})
	code, resp = postJSON(t, app, "/v1/gateway/reconcile", string(recBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("reconcile: %d %s", code, resp)
	}
	var rc reconcileOut
	if err := json.Unmarshal([]byte(resp), &rc); err != nil {
		t.Fatalf("decode reconcile: %v", err)
	}
	if !rc.Matched || rc.ExpectedNano != 16000 || rc.RecordedNano != 16000 {
		t.Fatalf("reconcile = %+v, want matched 16000", rc)
	}

	// Another org cannot reconcile this execution.
	code, resp = postJSON(t, app, "/v1/gateway/reconcile", string(recBody), member("other"))
	if code != http.StatusOK {
		t.Fatalf("reconcile other org: %d %s", code, resp)
	}
	_ = json.Unmarshal([]byte(resp), &rc)
	if rc.Matched {
		t.Fatal("another org reconciled someone else's execution")
	}

	// Tampered cost (re-signed by the gateway key) does not reconcile.
	tampered := *out.Receipt
	tampered.CostUSD = 1
	if err := tampered.Sign(priv); err != nil {
		t.Fatal(err)
	}
	tamBody, _ := json.Marshal(map[string]any{"receipt": tampered})
	code, resp = postJSON(t, app, "/v1/gateway/reconcile", string(tamBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("reconcile tampered: %d %s", code, resp)
	}
	_ = json.Unmarshal([]byte(resp), &rc)
	if rc.Matched {
		t.Fatal("tampered receipt cost reconciled")
	}
}

func TestExecuteInjectsQuoteCeilingWhenRequestNamesNone(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	calls, last := fakeAIChat(t, http.StatusOK, testOpenAIResp, 55, false)
	bodyNoMax := `{"model":"enso","messages":[{"role":"user","content":"hello"}]}`
	q := quoteViaHTTP(t, app, gwID, "enso", 12, bodyNoMax)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(bodyNoMax)})
	code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("execute: %d %s", code, resp)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}
	var sent map[string]any
	if err := json.Unmarshal(last.Load().([]byte), &sent); err != nil {
		t.Fatalf("provider body: %v", err)
	}
	if got, ok := sent["max_tokens"].(float64); !ok || int(got) != 12 {
		t.Fatalf("provider body max_tokens = %v, want 12 (from quote)", sent["max_tokens"])
	}
	// The binding stays on the caller's ORIGINAL body, not the rewritten one.
	var out executeOut
	if err := json.Unmarshal([]byte(resp), &out); err != nil || out.Receipt == nil {
		t.Fatalf("decode: %v (%s)", err, resp)
	}
	if err := VerifyReceipt(out.Receipt, q, protocol.RequestHashOf([]byte(bodyNoMax))); err != nil {
		t.Fatalf("receipt bind: %v", err)
	}
}

func TestExecuteEnforcesQuoteCeiling(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 0, false)
	q := quoteViaHTTP(t, app, gwID, "enso", 8, testChatBody)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	if code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme")); code != http.StatusBadRequest {
		t.Fatalf("request over quote ceiling: %d %s, want 400", code, resp)
	}
}

func TestExecuteRejectsExpiredQuote(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 0, false)
	q := quoteViaHTTP(t, app, gwID, "enso", 16, testChatBody)
	prevNow := protocol.Now
	protocol.Now = func() int64 { return timeNow() + 3600 }
	defer func() { protocol.Now = prevNow }()
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	if code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme")); code != http.StatusBadRequest {
		t.Fatalf("expired quote: %d %s, want 400", code, resp)
	}
}

func TestExecuteRejectsForeignQuote(t *testing.T) {
	app1, priv1, gw1 := mountProtocolAppKey(t, nil)
	app2, _, _ := mountProtocolAppKey(t, nil)
	if code, body := postJSON(t, app1, "/v1/gateway/announce", announceBody(t, priv1, gw1, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce1: %d %s", code, body)
	}
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 0, false)
	q := quoteViaHTTP(t, app1, gw1, "enso", 16, testChatBody)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	if code, resp := postJSON(t, app2, "/v1/gateway/execute", string(execBody), member("acme")); code != http.StatusForbidden {
		t.Fatalf("foreign quote: %d %s, want 403", code, resp)
	}
}

func TestExecuteIdempotencyKeyConflict(t *testing.T) {
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 100, false)
	q1 := quoteViaHTTP(t, app, gwID, "enso", 16, testChatBody)
	hdr := member("acme")
	hdr["Idempotency-Key"] = "idem-1"
	exec1, _ := json.Marshal(map[string]any{"quote": q1, "request": json.RawMessage(testChatBody)})
	if code, resp := postJSON(t, app, "/v1/gateway/execute", string(exec1), hdr); code != http.StatusOK {
		t.Fatalf("first execute: %d %s", code, resp)
	}
	// Same Idempotency-Key, DIFFERENT request body: 409 conflict.
	otherBody := `{"model":"enso","messages":[{"role":"user","content":"different"}],"max_tokens":16}`
	q2 := quoteViaHTTP(t, app, gwID, "enso", 16, otherBody)
	exec2, _ := json.Marshal(map[string]any{"quote": q2, "request": json.RawMessage(otherBody)})
	if code, resp := postJSON(t, app, "/v1/gateway/execute", string(exec2), hdr); code != http.StatusConflict {
		t.Fatalf("idempotency conflict: %d %s, want 409", code, resp)
	}
}

func TestScheduleFailoverAndCommunityOnly(t *testing.T) {
	// Two independent gateways: hanzo (cheaper) and community (pricier).
	hanzoApp, hanzoPriv, hanzoID := mountProtocolAppKey(t, nil)
	communityApp, communityPriv, communityID := mountProtocolAppKey(t, nil)

	// Both announcements live in the shared (gossiped) directory on hanzoApp:
	// hanzo short-lived (expires within the hour), community long-lived.
	if code, body := postJSON(t, hanzoApp, "/v1/gateway/announce", announceBodyTTL(t, hanzoPriv, hanzoID, 1000, 300, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce hanzo: %d %s", code, body)
	}
	if code, body := postJSON(t, hanzoApp, "/v1/gateway/announce", announceBodyTTL(t, communityPriv, communityID, 2000, 7200, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce community: %d %s", code, body)
	}
	// The community gateway announces itself on its own registry too.
	if code, body := postJSON(t, communityApp, "/v1/gateway/announce", announceBodyTTL(t, communityPriv, communityID, 2000, 7200, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce community (own): %d %s", code, body)
	}
	schedBody := `{"model":"enso","strategy":"failover_resilient"}`
	code, resp := postJSON(t, hanzoApp, "/v1/gateway/schedule", schedBody, nil)
	if code != http.StatusOK {
		t.Fatalf("schedule: %d %s", code, resp)
	}
	var plan scheduleOut
	if err := json.Unmarshal([]byte(resp), &plan); err != nil {
		t.Fatalf("decode schedule: %v", err)
	}
	if len(plan.Candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d: %s", len(plan.Candidates), resp)
	}
	if plan.Candidates[0].ID != hanzoID || plan.Candidates[1].ID != communityID {
		t.Fatalf("candidate order = %q, %q; want hanzo then community", plan.Candidates[0].ID, plan.Candidates[1].ID)
	}

	// Disable EVERY Hanzo-operated gateway: advance the clock past its expiry.
	prevNow := protocol.Now
	protocol.Now = func() int64 { return timeNow() + 3600 }
	defer func() { protocol.Now = prevNow }()
	code, resp = postJSON(t, hanzoApp, "/v1/gateway/schedule", schedBody, nil)
	if code != http.StatusOK {
		t.Fatalf("schedule after hanzo disabled: %d %s", code, resp)
	}
	var plan2 scheduleOut
	if err := json.Unmarshal([]byte(resp), &plan2); err != nil {
		t.Fatalf("decode schedule2: %v", err)
	}
	if len(plan2.Candidates) != 1 || plan2.Candidates[0].ID != communityID {
		t.Fatalf("with hanzo disabled candidates = %+v, want only community %q", plan2.Candidates, communityID)
	}

	// The community gateway serves the request with its own FRESH quote after
	// the clock moved: quote issued now, expiry now+300 is valid at now.
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 500, false)
	q := quoteViaHTTP(t, communityApp, communityID, "enso", 16, testChatBody)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	code, resp = postJSON(t, communityApp, "/v1/gateway/execute", string(execBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("community execute: %d %s", code, resp)
	}
	var out executeOut
	if err := json.Unmarshal([]byte(resp), &out); err != nil || out.Receipt == nil {
		t.Fatalf("community execute: %v %s", err, resp)
	}
	if string(out.Body) != testOpenAIResp {
		t.Fatalf("community body differs from model API: %s", out.Body)
	}
	if err := VerifyReceipt(out.Receipt, q, protocol.RequestHashOf([]byte(testChatBody))); err != nil {
		t.Fatalf("community receipt: %v", err)
	}
}

func TestFailoverRefreshesQuoteAfterProviderFailure(t *testing.T) {
	// Primary gateway's provider fails; the client fails over to the backup with
	// a FRESH quote (old quote is not reused).
	primaryApp, primaryPriv, primaryID := mountProtocolAppKey(t, nil)
	backupApp, backupPriv, backupID := mountProtocolAppKey(t, nil)
	if code, body := postJSON(t, primaryApp, "/v1/gateway/announce", announceBody(t, primaryPriv, primaryID, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce primary: %d %s", code, body)
	}
	if code, body := postJSON(t, backupApp, "/v1/gateway/announce", announceBody(t, backupPriv, backupID, 2000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce backup: %d %s", code, body)
	}
	calls, _ := fakeAIChat(t, http.StatusOK, testOpenAIResp, 77, true) // first call 503

	q1 := quoteViaHTTP(t, primaryApp, primaryID, "enso", 16, testChatBody)
	exec1, _ := json.Marshal(map[string]any{"quote": q1, "request": json.RawMessage(testChatBody)})
	code, resp := postJSON(t, primaryApp, "/v1/gateway/execute", string(exec1), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("primary execute transport: %d %s", code, resp)
	}
	var out1 executeOut
	if err := json.Unmarshal([]byte(resp), &out1); err != nil {
		t.Fatal(err)
	}
	if out1.Status != http.StatusServiceUnavailable || out1.Receipt != nil {
		t.Fatalf("failed primary returned status=%d receipt=%v, want 503 and no receipt", out1.Status, out1.Receipt)
	}

	// Fail over: fresh quote from the backup gateway.
	q2 := quoteViaHTTP(t, backupApp, backupID, "enso", 16, testChatBody)
	exec2, _ := json.Marshal(map[string]any{"quote": q2, "request": json.RawMessage(testChatBody)})
	code, resp = postJSON(t, backupApp, "/v1/gateway/execute", string(exec2), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("backup execute: %d %s", code, resp)
	}
	var out2 executeOut
	if err := json.Unmarshal([]byte(resp), &out2); err != nil || out2.Receipt == nil {
		t.Fatalf("backup execute: %v %s", err, resp)
	}
	if err := VerifyReceipt(out2.Receipt, q2, protocol.RequestHashOf([]byte(testChatBody))); err != nil {
		t.Fatalf("backup receipt: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("model API calls = %d, want 2 (failed primary + backup)", calls.Load())
	}
}

func TestTwoGatewaysServeIdenticalRequests(t *testing.T) {
	// Two independent gateways with separate keys and registries serve the same
	// OpenAI-compatible request; both return the identical model response body
	// and each receipt verifies against its own quote.
	gwA, privA, idA := mountProtocolAppKey(t, nil)
	gwB, privB, idB := mountProtocolAppKey(t, nil)
	if code, body := postJSON(t, gwA, "/v1/gateway/announce", announceBody(t, privA, idA, 1000, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce A: %d %s", code, body)
	}
	if code, body := postJSON(t, gwB, "/v1/gateway/announce", announceBody(t, privB, idB, 1500, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce B: %d %s", code, body)
	}
	fakeAIChat(t, http.StatusOK, testOpenAIResp, 42, false)

	exec := func(app *zip.App, gwID string) executeOut {
		q := quoteViaHTTP(t, app, gwID, "enso", 16, testChatBody)
		execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
		code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme"))
		if code != http.StatusOK {
			t.Fatalf("execute %s: %d %s", gwID, code, resp)
		}
		var out executeOut
		if err := json.Unmarshal([]byte(resp), &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if out.Receipt == nil {
			t.Fatalf("no receipt: %s", resp)
		}
		if err := VerifyReceipt(out.Receipt, q, protocol.RequestHashOf([]byte(testChatBody))); err != nil {
			t.Fatalf("receipt: %v", err)
		}
		return out
	}
	a := exec(gwA, idA)
	b := exec(gwB, idB)
	if string(a.Body) != string(b.Body) {
		t.Fatalf("identical request produced different bodies:\nA: %s\nB: %s", a.Body, b.Body)
	}
	if a.Receipt.GatewayID != idA || b.Receipt.GatewayID != idB {
		t.Fatalf("receipts not bound to their own gateway: %q, %q", a.Receipt.GatewayID, b.Receipt.GatewayID)
	}
	if a.Receipt.ReceiptID == b.Receipt.ReceiptID {
		t.Fatal("two independent gateways produced the same receipt id")
	}
}
