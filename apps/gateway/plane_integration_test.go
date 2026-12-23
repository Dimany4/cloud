package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"hanzo.ai/cloud/apps/gateway/protocol"
	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/kit"
	"zap-proto.io/zip"
)

// TestExecuteThroughRealPlaneClient drives execute through the REAL client/ai
// plane client (no fake aiChat), against an "ai" peer served on the canonical
// plane socket. It proves the gateway executes through the existing in-process
// model API surface, not a private provider client.
func TestExecuteThroughRealPlaneClient(t *testing.T) {
	t.Setenv("ZIP_RUNTIME_DIR", kit.Sockets(t))
	cloud.ResetPlane()
	t.Cleanup(cloud.ResetPlane)

	var gotBody []byte
	var gotOrg, gotUser string
	cloud.Plane().Post("/ai/chat",
		func(ctx context.Context, in *client.ChatIn) (*client.Chat, error) {
			gotBody = append([]byte(nil), in.Request...)
			gotOrg = cloud.Who(ctx).Org
			gotUser = cloud.Who(ctx).User
			billed := int64(321)
			return &client.Chat{Status: http.StatusOK, Body: []byte(testOpenAIResp), Billed: &billed}, nil
		},
		zip.WithOperationID(client.AIChat))
	stop, err := cloud.ServePlane("ai", nil)
	if err != nil {
		if runtime.GOOS == "windows" && strings.Contains(err.Error(), "refusing plaintext ZAP listener") {
			// The canonical plane socket is a unix-domain socket; Windows
			// refuses plaintext ZAP on a non-loopback path. The socket path is
			// exercised on unix CI; the in-process fakes cover this host.
			t.Skipf("plane unix socket unsupported on Windows: %v", err)
		}
		t.Fatalf("ServePlane(ai): %v", err)
	}
	t.Cleanup(func() { _ = stop(); cloud.ResetPlane() })

	// No fakeAIChat: the default aiChat == client/ai.AIChat is used.
	app, priv, gwID := mountProtocolApp(t)
	if code, body := postJSON(t, app, "/v1/gateway/announce", announceBody(t, priv, gwID, 100, "enso"), nil); code != http.StatusOK {
		t.Fatalf("announce: %d %s", code, body)
	}
	q := quoteViaHTTP(t, app, gwID, "enso", 16, testChatBody)
	execBody, _ := json.Marshal(map[string]any{"quote": q, "request": json.RawMessage(testChatBody)})
	code, resp := postJSON(t, app, "/v1/gateway/execute", string(execBody), member("acme"))
	if code != http.StatusOK {
		t.Fatalf("execute via plane: %d %s", code, resp)
	}
	var out executeOut
	if err := json.Unmarshal([]byte(resp), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Status != http.StatusOK || out.Receipt == nil || out.BilledNano != 321 {
		t.Fatalf("execute = %+v", out)
	}
	if string(gotBody) != testChatBody {
		t.Fatalf("ai peer got %q, want original request", gotBody)
	}
	if gotOrg != "acme" || gotUser != "m-acme" {
		t.Fatalf("ai peer saw caller org=%q user=%q, want acme/m-acme", gotOrg, gotUser)
	}
	if err := VerifyReceipt(out.Receipt, q, protocol.RequestHashOf([]byte(testChatBody))); err != nil {
		t.Fatalf("receipt: %v", err)
	}
}
