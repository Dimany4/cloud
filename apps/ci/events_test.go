package ci

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	upstream "hanzo.ai/ci"
	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/forge"
	"hanzo.ai/cloud/internal/sqltest"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/namespace"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

func signBody(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func postJSON(t *testing.T, app *zip.App, path string, body []byte, headers map[string]string) (int, string) {
	t.Helper()
	rq := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	rq.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		rq.Header.Set(k, v)
	}
	resp, err := app.Test(rq, zip.TestConfig{Timeout: 0})
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestDurableRunCompletedWebhookHMACIdempotencyReplayAndConflict(t *testing.T) {
	dir := t.TempDir()
	base := cloud.Base{DataDir: dir, Log: luxlog.New("test")}
	const secret = "test-webhook-hmac-secret"
	now := time.Date(2026, 12, 12, 7, 0, 0, 0, time.UTC)

	var (
		mu      sync.Mutex
		emitted []*client.ProductEvent
		orgs    []string
	)
	st := state{
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    func() time.Time { return now },
		webhookSecret: func(context.Context) (string, error) {
			return secret, nil
		},
		emitEvent: func(ctx context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
			org, _ := cloud.Tenant(ctx)
			mu.Lock()
			emitted = append(emitted, ev)
			orgs = append(orgs, org)
			mu.Unlock()
			return &client.ProductEventDelivered{Matched: 2}, nil
		},
	}
	app := testCIApp(t, st)

	payload, _ := json.Marshal(RunCompletedEventIn{
		RunID:      20579,
		Attempt:    1,
		Repo:       "hanzoai/cloud",
		Ref:        "main",
		SHA:        "abcdef0123456789abcdef0123456789abcdef01",
		Workflow:   "cicd.yml",
		Status:     "completed",
		Conclusion: "success",
		Actor:      "z",
	})

	// 1. Unauthenticated (no HMAC, no principal) -> 401
	code, _ := postJSON(t, app, "/v1/ci/events/run-completed", payload, nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated event ingress, got %d", code)
	}

	// 2. Bad HMAC signature -> 401
	code, _ = postJSON(t, app, "/v1/ci/events/run-completed", payload, map[string]string{
		"X-Hub-Signature-256": "sha256=deadbeef",
	})
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad HMAC signature, got %d", code)
	}

	// 3. Expired replay timestamp -> 401
	code, _ = postJSON(t, app, "/v1/ci/events/run-completed", payload, map[string]string{
		"X-Hub-Signature-256": signBody(secret, payload),
		"X-Hanzo-Timestamp":   strconv.FormatInt(now.Add(-10*time.Minute).Unix(), 10),
	})
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for stale webhook timestamp, got %d", code)
	}

	// 4. Valid HMAC + fresh timestamp -> 200, durably recorded & delivered to Hanzo Auto
	validHeaders := map[string]string{
		"X-Hub-Signature-256": signBody(secret, payload),
		"X-Hanzo-Timestamp":   strconv.FormatInt(now.Unix(), 10),
	}
	code, body := postJSON(t, app, "/v1/ci/events/run-completed", payload, validHeaders)
	if code != http.StatusOK {
		t.Fatalf("valid HMAC webhook = %d: %s", code, body)
	}
	var r1 RunCompletedReceipt
	if err := json.Unmarshal([]byte(body), &r1); err != nil {
		t.Fatalf("decode receipt: %v", err)
	}
	wantKey := "20579:1:abcdef0123456789abcdef0123456789abcdef01"
	if r1.IdempotencyKey != wantKey || r1.Duplicate || r1.DeliveryState != "delivered" || r1.MatchedFlows != 2 || r1.Provenance != "webhook:hmac" || r1.Org != "hanzo" {
		t.Fatalf("unexpected first receipt: %+v", r1)
	}

	// 5. Exact duplicate replay -> 200 duplicate=true and ZERO second emission
	code, body = postJSON(t, app, "/v1/ci/events/run-completed", payload, validHeaders)
	if code != http.StatusOK {
		t.Fatalf("duplicate replay = %d: %s", code, body)
	}
	var r2 RunCompletedReceipt
	if err := json.Unmarshal([]byte(body), &r2); err != nil {
		t.Fatalf("decode duplicate receipt: %v", err)
	}
	if !r2.Duplicate || r2.DeliveryState != "delivered" {
		t.Fatalf("expected duplicate=true delivered, got %+v", r2)
	}
	mu.Lock()
	if len(emitted) != 1 || emitted[0].Source != EventSourceCI || emitted[0].Name != EventNameRunCompleted || emitted[0].Key != wantKey || orgs[0] != "hanzo" {
		t.Fatalf("expected exactly 1 emitted ProductEvent for hanzo, got count=%d ev=%+v orgs=%v", len(emitted), emitted, orgs)
	}
	mu.Unlock()

	// 6. Conflicting conclusion for same run_id:attempt:sha -> 409 Conflict
	tampered, _ := json.Marshal(RunCompletedEventIn{
		RunID:      20579,
		Attempt:    1,
		Repo:       "hanzoai/cloud",
		SHA:        "abcdef0123456789abcdef0123456789abcdef01",
		Conclusion: "failure",
	})
	code, _ = postJSON(t, app, "/v1/ci/events/run-completed", tampered, map[string]string{
		"X-Hub-Signature-256": signBody(secret, tampered),
	})
	if code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on tampered replay, got %d", code)
	}

	// 7. GET /v1/ci/events returns the persisted event for hanzo, and not for acme
	code, body = get(t, app, "/v1/ci/events", map[string]string{"X-User-Id": "u-1", "X-Org-Id": "hanzo"})
	if code != http.StatusOK {
		t.Fatalf("GET /v1/ci/events = %d: %s", code, body)
	}
	var listOut RunEventsResponse
	if err := json.Unmarshal([]byte(body), &listOut); err != nil {
		t.Fatalf("decode events list: %v", err)
	}
	if listOut.Delivered != 1 || listOut.Pending != 0 || len(listOut.Events) != 1 || listOut.Events[0].IdempotencyKey != wantKey {
		t.Fatalf("unexpected events list: %+v", listOut)
	}
}

func TestDurableRunCompletedSurvivesRestartAndRecoversPendingDelivery(t *testing.T) {
	dir := t.TempDir()
	base := cloud.Base{DataDir: dir, Log: luxlog.New("test")}

	// Phase 1: Auto peer is temporarily unavailable during ingress.
	st1 := state{
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(context.Context, *client.ProductEvent) (*client.ProductEventDelivered, error) {
			return nil, errors.New("auto peer restarting")
		},
	}
	app1 := testCIApp(t, st1)
	payload, _ := json.Marshal(RunCompletedEventIn{
		RunID:      30001,
		Attempt:    1,
		Repo:       "hanzo-inc/cloud",
		Ref:        "main",
		SHA:        "1234567890abcdef1234567890abcdef12345678",
		Workflow:   "release.yml",
		Status:     "completed",
		Conclusion: "success",
	})
	code, body := postJSON(t, app1, "/v1/ci/events/run-completed", payload, map[string]string{
		"X-User-Id": "u-builder",
		"X-Org-Id":  "hanzo",
	})
	if code != http.StatusOK {
		t.Fatalf("principal ingress = %d: %s", code, body)
	}
	var rec RunCompletedReceipt
	if err := json.Unmarshal([]byte(body), &rec); err != nil {
		t.Fatalf("decode receipt: %v", err)
	}
	if rec.DeliveryState != "pending" || rec.LastError == "" {
		t.Fatalf("expected pending state on transient peer error, got %+v", rec)
	}

	// Cross-tenant principal spoofing must be refused 403.
	code, _ = postJSON(t, app1, "/v1/ci/events/run-completed", payload, map[string]string{
		"X-User-Id": "u-attacker",
		"X-Org-Id":  "acme",
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-tenant principal ingress, got %d", code)
	}

	// Close first process's store cleanly to simulate process restart, then open
	// a fresh OrgStore against the exact same DataDir.
	if st, err := st1.storeFor("hanzo"); err == nil {
		_ = st.Close()
	}
	var delivered atomic.Int32
	st2 := state{
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(_ context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
			if ev.Key != "30001:1:1234567890abcdef1234567890abcdef12345678" {
				t.Errorf("unexpected key on recovery: %s", ev.Key)
			}
			delivered.Add(1)
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	if stCheck, err := st2.storeFor("hanzo"); err != nil {
		t.Fatalf("st2.storeFor(hanzo): %v", err)
	} else if rows, err := stCheck.listPending(t.Context(), 10); err != nil {
		t.Fatalf("st2.listPending: %v", err)
	} else if len(rows) != 1 {
		t.Fatalf("expected 1 persisted pending row across restart, got %d", len(rows))
	}
	n := st2.recoverPending(t.Context(), "hanzo")
	if n != 1 || delivered.Load() != 1 {
		t.Fatalf("expected 1 recovered pending event after restart, got n=%d delivered=%d", n, delivered.Load())
	}
	// Second recovery pass must be a no-op (zero duplicate emissions).
	if n2 := st2.recoverPending(t.Context(), "hanzo"); n2 != 0 || delivered.Load() != 1 {
		t.Fatalf("expected 0 on second recovery pass, got n2=%d delivered=%d", n2, delivered.Load())
	}
}

func TestPollerObservationEmitsCompletedRunsOnceAndDeduplicates(t *testing.T) {
	dir := t.TempDir()
	base := cloud.Base{DataDir: dir, Log: luxlog.New("test")}
	snapHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(upstream.Executions{
			Executions: []upstream.Execution{
				{
					ID: 40001, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml",
					Status: "completed", Conclusion: "success", Branch: "main",
					SHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				},
				{
					ID: 40002, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml",
					Status: "in_progress", Conclusion: "", Branch: "main",
					SHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				},
			},
			FetchedAt: time.Now().UTC(),
		})
	})

	var count atomic.Int32
	st := state{
		h:      snapHandler,
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(_ context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
			count.Add(1)
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	if n := st.observeCompletedRuns(t.Context()); n != 1 || count.Load() != 1 {
		t.Fatalf("first observeCompletedRuns: n=%d count=%d, want 1/1", n, count.Load())
	}
	if n := st.observeCompletedRuns(t.Context()); n != 0 || count.Load() != 1 {
		t.Fatalf("second observeCompletedRuns should deduplicate: n=%d count=%d, want 0/1", n, count.Load())
	}
}

// A cancelled run the poller sees is read from the Forge once, before its event
// is first recorded, and the event carries what superseded it, so Auto and the
// release qualification tell a superseded run from a plain cancel. A run already
// recorded is not read again; a run that is not cancelled is never read.
func TestPollerCarriesWhatSupersededACancelledRun(t *testing.T) {
	base := cloud.Base{DataDir: t.TempDir(), Log: luxlog.New("test")}
	var reads atomic.Int32
	fc := newMockForgeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != forge.API+"/repos/hanzoai/cloud/actions/runs/40003" {
			http.NotFound(w, r)
			return
		}
		reads.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 40003, "event": "push", "status": "completed", "conclusion": "cancelled", "superseded_by": 40009})
	})
	snap := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(upstream.Executions{
			Executions: []upstream.Execution{
				{ID: 40001, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Status: "completed", Conclusion: "success", Branch: "main", SHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
				{ID: 40003, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Status: "completed", Conclusion: "cancelled", Branch: "main", SHA: "cccccccccccccccccccccccccccccccccccccccc"},
			},
			FetchedAt: time.Now().UTC(),
		})
	})
	var (
		mu       sync.Mutex
		payloads = map[int64]map[string]any{}
	)
	st := state{
		h:         snap,
		stores:    cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:       time.Now,
		dialForge: func(context.Context) (*forge.Client, error) { return fc, nil },
		emitEvent: func(_ context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
			var p map[string]any
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			mu.Lock()
			payloads[int64(p["runId"].(float64))] = p
			mu.Unlock()
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	if n := st.observeCompletedRuns(t.Context()); n != 2 {
		t.Fatalf("observeCompletedRuns = %d, want 2", n)
	}
	if n := st.observeCompletedRuns(t.Context()); n != 0 || reads.Load() != 1 {
		t.Fatalf("second pass: emitted %d, forge read %d times; want 0 and 1", n, reads.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if by := payloads[40003]["supersededBy"]; by != float64(40009) {
		t.Fatalf("the superseded run's event carries supersededBy %v, want 40009", by)
	}
	if by := payloads[40001]["supersededBy"]; by != float64(0) {
		t.Fatalf("the green run's event carries supersededBy %v, want 0", by)
	}
	es, err := st.storeFor("hanzo")
	if err != nil {
		t.Fatal(err)
	}
	recs, err := es.runsOnCommit(t.Context(), "hanzoai/cloud", "cccccccccccccccccccccccccccccccccccccccc")
	if err != nil || len(recs) != 1 || recs[0].SupersededBy != 40009 {
		t.Fatalf("recorded = %+v, %v; want run 40003 superseded by 40009", recs, err)
	}
}

// A store recorded before superseded_by existed gains the column on open, every
// run it holds superseded by nothing, and records it from then on.
func TestAnEventStoreFromBeforeGainsSupersededBy(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, open sqltest.Open) {
		db := open(namespace.System(), "ci")
		if _, err := db.ExecContext(t.Context(), `
CREATE TABLE ci_run_events (
	idempotency_key TEXT PRIMARY KEY,
	org             TEXT NOT NULL,
	repo            TEXT NOT NULL,
	run_id          INTEGER NOT NULL,
	attempt         INTEGER NOT NULL,
	sha             TEXT NOT NULL,
	ref             TEXT NOT NULL DEFAULT '',
	workflow        TEXT NOT NULL DEFAULT '',
	status          TEXT NOT NULL DEFAULT 'completed',
	conclusion      TEXT NOT NULL,
	provenance      TEXT NOT NULL,
	payload_json    TEXT NOT NULL,
	delivery_state  TEXT NOT NULL DEFAULT 'pending',
	matched_flows   INTEGER NOT NULL DEFAULT 0,
	attempts        INTEGER NOT NULL DEFAULT 0,
	last_error      TEXT NOT NULL DEFAULT '',
	created_at      INTEGER NOT NULL,
	delivered_at    INTEGER NOT NULL DEFAULT 0
)`); err != nil {
			t.Fatalf("old schema: %v", err)
		}
		const sha = "dddddddddddddddddddddddddddddddddddddddd"
		if _, err := db.ExecContext(t.Context(), `INSERT INTO ci_run_events
			(idempotency_key, org, repo, run_id, attempt, sha, conclusion, provenance, payload_json, created_at)
			VALUES ('7:1:`+sha+`', 'hanzo', 'hanzoai/cloud', 7, 1, '`+sha+`', 'cancelled', 'poller:forge', '{}', 1)`); err != nil {
			t.Fatalf("old row: %v", err)
		}
		es, err := openEventStore(db)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := openEventStore(db); err != nil {
			t.Fatalf("open again: %v", err)
		}
		if _, _, _, err := es.record(t.Context(), RunEventRecord{IdempotencyKey: "8:1:" + sha, Org: "hanzo", Repo: "hanzoai/cloud",
			RunID: 8, Attempt: 1, SHA: sha, Conclusion: "cancelled", SupersededBy: 9, Provenance: "poller:forge", CreatedAt: time.Unix(2, 0)}, "{}"); err != nil {
			t.Fatalf("record: %v", err)
		}
		recs, err := es.runsOnCommit(t.Context(), "hanzoai/cloud", sha)
		if err != nil || len(recs) != 2 || recs[0].RunID != 8 || recs[0].SupersededBy != 9 || recs[1].SupersededBy != 0 {
			t.Fatalf("runs = %+v, %v; want run 8 superseded by 9 and run 7 by nothing", recs, err)
		}
	})
}

const redSHA = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

func redState(t *testing.T, runs *atomic.Value, fc *forge.Client) state {
	t.Helper()
	base := cloud.Base{DataDir: t.TempDir(), Log: luxlog.New("test")}
	snap := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(upstream.Executions{Executions: runs.Load().([]upstream.Execution), FetchedAt: time.Now().UTC()})
	})
	return state{
		h:         snap,
		stores:    cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:       time.Now,
		dialForge: func(context.Context) (*forge.Client, error) { return fc, nil },
		emitEvent: func(context.Context, *client.ProductEvent) (*client.ProductEventDelivered, error) {
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
}

// A release commit: its main push run went red (a flake), its tag run green.
// The main run is re-run to green. The snapshot names no attempt, so the poller
// reads the re-run from the Forge, which answers its attempt, and records it
// under that attempt: the newest attempt of the main run qualifies the commit.
func TestRedRerunNeverHealsQualification(t *testing.T) {
	fc := newMockForgeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != forge.API+"/repos/hanzoai/cloud/actions/runs/50001" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 50001, "run_attempt": 2, "event": "push", "status": "completed", "conclusion": "success", "head_sha": redSHA})
	})
	var runs atomic.Value
	runs.Store([]upstream.Execution{
		{ID: 50001, Number: 1, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "failure", Branch: "main", SHA: redSHA},
		{ID: 50002, Number: 2, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "success", Branch: "", SHA: redSHA},
	})
	st := redState(t, &runs, fc)
	st.observeCompletedRuns(t.Context())
	es, err := st.storeFor("hanzo")
	if err != nil {
		t.Fatal(err)
	}
	recs, _ := es.runsOnCommit(t.Context(), "hanzoai/cloud", redSHA)
	if ok, _ := qualifiedRuns(recs); ok {
		t.Fatalf("a red main run qualified the commit: %+v", recs)
	}

	// The main run re-run to green (attempt 2 of run 50001).
	runs.Store([]upstream.Execution{
		{ID: 50001, Number: 1, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "success", Branch: "main", SHA: redSHA},
		{ID: 50002, Number: 2, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "success", Branch: "", SHA: redSHA},
	})
	st.observeCompletedRuns(t.Context())
	recs, _ = es.runsOnCommit(t.Context(), "hanzoai/cloud", redSHA)
	ok, latest := qualifiedRuns(recs)
	if !ok {
		t.Errorf("re-run to green, commit still not qualified: %+v", latest)
	}
	if n := st.observeCompletedRuns(t.Context()); n != 0 {
		t.Fatalf("a third pass recorded %d events; the re-run is recorded once", n)
	}
}

// The Forge is down for the read of a cancelled run: the run is held, and
// recorded with what superseded it once the Forge answers.
func TestRedHeldCancelledRunLandsAfterOutage(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	var reads atomic.Int32
	fc := newMockForgeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if down.Load() {
			http.Error(w, "down", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 50003, "event": "push", "status": "completed", "conclusion": "cancelled", "superseded_by": 50004})
	})
	var runs atomic.Value
	runs.Store([]upstream.Execution{
		{ID: 50003, Number: 3, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "cancelled", Branch: "main", SHA: redSHA},
	})
	st := redState(t, &runs, fc)
	for range 3 {
		if n := st.observeCompletedRuns(t.Context()); n != 0 {
			t.Fatalf("recorded during the outage: %d", n)
		}
	}
	down.Store(false)
	if n := st.observeCompletedRuns(t.Context()); n != 1 {
		t.Fatalf("after the outage: emitted %d, want 1", n)
	}
	es, _ := st.storeFor("hanzo")
	recs, _ := es.runsOnCommit(t.Context(), "hanzoai/cloud", redSHA)
	if len(recs) != 1 || recs[0].SupersededBy != 50004 {
		t.Fatalf("recorded %+v", recs)
	}
	t.Logf("forge reads: %d", reads.Load())
}

// Auto is down when a superseded run is first recorded; the next poll
// redelivers it. What Auto receives must still say what superseded it.
func TestRedRedeliveryKeepsSupersededBy(t *testing.T) {
	fc := newMockForgeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != forge.API+"/repos/hanzoai/cloud/actions/runs/50005" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 50005, "run_attempt": 1, "event": "push", "status": "completed", "conclusion": "cancelled", "superseded_by": 50006})
	})
	var runs atomic.Value
	runs.Store([]upstream.Execution{
		{ID: 50005, Number: 5, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Event: "push", Status: "completed", Conclusion: "cancelled", Branch: "main", SHA: redSHA},
	})
	st := redState(t, &runs, fc)
	var up atomic.Bool
	var got []map[string]any
	st.emitEvent = func(_ context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
		if !up.Load() {
			return nil, errors.New("auto down")
		}
		var p map[string]any
		_ = json.Unmarshal(ev.Payload, &p)
		got = append(got, p)
		return &client.ProductEventDelivered{Matched: 1}, nil
	}
	st.observeCompletedRuns(t.Context())
	up.Store(true)
	st.observeCompletedRuns(t.Context())
	if len(got) != 1 {
		t.Fatalf("deliveries = %d", len(got))
	}
	if by := got[0]["supersededBy"]; by != float64(50006) {
		t.Errorf("redelivered supersededBy = %v, want 50006", by)
	}
}

func TestObserveCompletedRunsBatchesColdLookupAndSkipsDelivered(t *testing.T) {
	dir := t.TempDir()
	base := cloud.Base{DataDir: dir, Log: luxlog.New("test")}

	const totalRuns = 120
	execs := make([]upstream.Execution, totalRuns)
	for i := range totalRuns {
		execs[i] = upstream.Execution{
			ID:         int64(60000 + i),
			Org:        "hanzoai",
			Repo:       "cloud",
			Workflow:   "cicd.yml",
			Status:     "completed",
			Conclusion: "success",
			Branch:     "main",
			SHA:        fmt.Sprintf("%040x", i+1),
		}
	}
	snapBytes, err := json.Marshal(upstream.Executions{
		Executions: execs,
		FetchedAt:  time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	snapHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(snapBytes)
	})

	var emissions atomic.Int32
	st := state{
		h:      snapHandler,
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(_ context.Context, _ *client.ProductEvent) (*client.ProductEventDelivered, error) {
			emissions.Add(1)
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}

	// Pass 1: all 120 completed runs are recorded, delivered, and cached.
	if n := st.observeCompletedRuns(t.Context()); n != totalRuns || emissions.Load() != totalRuns {
		t.Fatalf("first pass: n=%d emissions=%d, want %d/%d", n, emissions.Load(), totalRuns, totalRuns)
	}

	// Pass 2 (warm cache): must hit ZERO SQL queries. Nil out es.db temporarily
	// so any unexpected DB access panics immediately.
	es, err := st.storeFor("hanzo")
	if err != nil {
		t.Fatal(err)
	}
	origDB := es.db
	es.db = nil
	if n := st.observeCompletedRuns(t.Context()); n != 0 || emissions.Load() != totalRuns {
		es.db = origDB
		t.Fatalf("warm pass: n=%d emissions=%d, want 0/%d", n, emissions.Load(), totalRuns)
	}
	es.db = origDB
	_ = es.Close()

	// Cold restart against the same DataDir: batched lookup must classify all
	// 120 runs as already delivered without calling publishRunCompleted/emitEvent,
	// and populate the delivered cache so the subsequent pass touches zero SQL.
	stCold := state{
		h:      snapHandler,
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(_ context.Context, _ *client.ProductEvent) (*client.ProductEventDelivered, error) {
			emissions.Add(1)
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	if n := stCold.observeCompletedRuns(t.Context()); n != 0 || emissions.Load() != totalRuns {
		t.Fatalf("cold pass: n=%d emissions=%d, want 0/%d", n, emissions.Load(), totalRuns)
	}
	esCold, err := stCold.storeFor("hanzo")
	if err != nil {
		t.Fatal(err)
	}
	coldDB := esCold.db
	esCold.db = nil
	if n := stCold.observeCompletedRuns(t.Context()); n != 0 {
		esCold.db = coldDB
		t.Fatalf("post-cold warm pass: n=%d, want 0", n)
	}
	esCold.db = coldDB
	_ = esCold.Close()
}

func TestObserveCompletedRunsConcurrentRace(t *testing.T) {
	base := cloud.Base{DataDir: t.TempDir(), Log: luxlog.New("test")}
	snapBytes, _ := json.Marshal(upstream.Executions{
		Executions: []upstream.Execution{
			{ID: 70001, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Status: "completed", Conclusion: "success", Branch: "main", SHA: "1111111111111111111111111111111111111111"},
			{ID: 70002, Org: "hanzoai", Repo: "cloud", Workflow: "cicd.yml", Status: "completed", Conclusion: "failure", Branch: "main", SHA: "2222222222222222222222222222222222222222"},
		},
		FetchedAt: time.Now().UTC(),
	})
	st := state{
		h: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(snapBytes)
		}),
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(context.Context, *client.ProductEvent) (*client.ProductEventDelivered, error) {
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				st.observeCompletedRuns(t.Context())
				st.recoverPending(t.Context(), "hanzo")
			}
		}()
	}
	wg.Wait()
}

func BenchmarkObserveCompletedRunsSteadyState(b *testing.B) {
	base := cloud.Base{DataDir: b.TempDir(), Log: luxlog.New("bench")}
	const totalRuns = 120
	execs := make([]upstream.Execution, totalRuns)
	for i := range totalRuns {
		execs[i] = upstream.Execution{
			ID:         int64(80000 + i),
			Org:        "hanzoai",
			Repo:       "cloud",
			Workflow:   "cicd.yml",
			Status:     "completed",
			Conclusion: "success",
			Branch:     "main",
			SHA:        fmt.Sprintf("%040x", i+1),
		}
	}
	snapBytes, _ := json.Marshal(upstream.Executions{
		Executions: execs,
		FetchedAt:  time.Now().UTC(),
	})
	st := state{
		h: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(snapBytes)
		}),
		stores: cloud.NewOrgStore[*eventStore](base, "ci", openEventStore),
		now:    time.Now,
		emitEvent: func(context.Context, *client.ProductEvent) (*client.ProductEventDelivered, error) {
			return &client.ProductEventDelivered{Matched: 1}, nil
		},
	}
	ctx := context.Background()
	if n := st.observeCompletedRuns(ctx); n != totalRuns {
		b.Fatalf("warmup emitted %d, want %d", n, totalRuns)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if n := st.observeCompletedRuns(ctx); n != 0 {
			b.Fatalf("steady state emitted %d, want 0", n)
		}
	}
}
