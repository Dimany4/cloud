package flow

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"hanzo.ai/cloud/client"
	tasks "hanzo.ai/tasks/pkg/tasks"
	"zap-proto.io/zip"
)

const (
	testDevA = "dev_0123456789abcdef0123456789abcdef"
	testDevB = "src_fedcba9876543210fedcba9876543210"
)

func TestFlowRunAlgebraicTypes(t *testing.T) {
	// Target parsing: accepts any/shared/empty and dev_/src_ IDs; rejects raw hostnames.
	for in, want := range map[string]string{
		"":                        "",
		"any":                     "",
		"shared":                  "",
		"gpu-jobs":                "",
		testDevA:                  testDevA,
		"gpu:" + testDevA:         testDevA,
		"device:" + testDevB:      testDevB,
		strings.ToUpper(testDevA): testDevA,
	} {
		got, err := parseFlowRunTarget(in)
		if err != nil || got != want {
			t.Errorf("parseFlowRunTarget(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}
	for _, bad := range []string{"dgx", "isis", "dev_short", "gpu:isis", "dev_" + strings.Repeat("z", 32)} {
		if _, err := parseFlowRunTarget(bad); err == nil {
			t.Errorf("parseFlowRunTarget(%q) succeeded, want 400 rejecting mutable hostnames / malformed IDs", bad)
		}
	}

	// Priority bounds and deterministic task queue derivation.
	if q := flowRunTaskQueue("", 0); q != "gpu-jobs" {
		t.Fatalf("queue(any, 0) = %q, want gpu-jobs", q)
	}
	if q := flowRunTaskQueue(testDevA, 0); q != "gpu:"+testDevA {
		t.Fatalf("queue(devA, 0) = %q, want gpu:%s", q, testDevA)
	}
	if q := flowRunTaskQueue(testDevA, 1); q != "queue:"+testDevA+".p1" {
		t.Fatalf("queue(devA, 1) = %q, want queue:%s.p1", q, testDevA)
	}
	if q := flowRunTaskQueue("", 3); q != "queue:any.p3" {
		t.Fatalf("queue(any, 3) = %q, want queue:any.p3", q)
	}
	for _, badP := range []int{-1, 5, 99} {
		if _, err := parseFlowRunPriority(badP); err == nil {
			t.Errorf("parseFlowRunPriority(%d) succeeded, want error", badP)
		}
	}

	// Round-trip target/priority extraction.
	if tgt, prio := extractRunTargetAndPriority("queue:" + testDevA + ".p2"); tgt != testDevA || prio != 2 {
		t.Fatalf("extractRunTargetAndPriority = (%q, %d), want (%q, 2)", tgt, prio, testDevA)
	}
	if tgt, prio := extractRunTargetAndPriority("queue:any.p4"); tgt != "" || prio != 4 {
		t.Fatalf("extractRunTargetAndPriority(any.p4) = (%q, %d), want (\"\", 4)", tgt, prio)
	}

	// Closed status enum + stall detection.
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if st := normalizeFlowRunStatus("ACTIVITY_TASK_STATE_SCHEDULED", "", now); st != FlowRunQueued {
		t.Fatalf("scheduled -> %q, want queued", st)
	}
	if st := normalizeFlowRunStatus("ACTIVITY_TASK_STATE_STARTED", now.Add(time.Minute).Format(time.RFC3339), now); st != FlowRunRunning {
		t.Fatalf("started(live lease) -> %q, want running", st)
	}
	if st := normalizeFlowRunStatus("ACTIVITY_TASK_STATE_STARTED", now.Add(-time.Minute).Format(time.RFC3339), now); st != FlowRunStalled {
		t.Fatalf("started(expired lease) -> %q, want stalled", st)
	}
	if _, err := parseFlowRunStatus("bogus"); err == nil {
		t.Fatal("parseFlowRunStatus(bogus) succeeded, want error")
	}

	// flowRunInput accepts both strings (DAG trigger) and structured JSON objects (async run).
	var inStr flowRunInput
	if err := json.Unmarshal([]byte(`"hello world"`), &inStr); err != nil || inStr.String() != "hello world" {
		t.Fatalf("string input = (%q, %v), want hello world", inStr.String(), err)
	}
	var inObj flowRunInput
	if err := json.Unmarshal([]byte(`{"cmd":["echo","ok"]}`), &inObj); err != nil || string(inObj.RawJSON()) != `{"cmd":["echo","ok"]}` {
		t.Fatalf("object input = (%s, %v)", string(inObj.RawJSON()), err)
	}
}

func TestUnifiedFlowRunsRoundTripAndGuards(t *testing.T) {
	app := harness(t)

	origVerify := flowRunVerifyDevice
	origCheck := flowRunCheckReservation
	origEnq := flowRunEnqueue
	origList := flowRunListActivities
	origGet := flowRunGetActivity
	origCancel := flowRunCancelActivity
	t.Cleanup(func() {
		flowRunVerifyDevice = origVerify
		flowRunCheckReservation = origCheck
		flowRunEnqueue = origEnq
		flowRunListActivities = origList
		flowRunGetActivity = origGet
		flowRunCancelActivity = origCancel
	})

	var lastEnq *client.EnqueueIn
	var lastCancel *client.CancelIn
	reservedTarget := ""

	flowRunVerifyDevice = func(_ context.Context, _, id string) error {
		if id != testDevA {
			return zip.ErrBadRequest("unknown device")
		}
		return nil
	}
	flowRunCheckReservation = func(_ context.Context, _ string, in *client.FleetReservationCheckIn) (*client.FleetReservationCheckOut, error) {
		if reservedTarget != "" && in.Target == reservedTarget && in.ReservationID != "res-ok" {
			return &client.FleetReservationCheckOut{
				Reserved:            true,
				BlockingIDs:         []string{"res-busy"},
				Targets:             []string{in.Target},
				EarliestAvailableAt: "2026-12-20T13:00:00Z",
				RetryAfterSeconds:   120,
			}, nil
		}
		return &client.FleetReservationCheckOut{Reserved: false}, nil
	}
	flowRunEnqueue = func(_ context.Context, _ string, in *client.EnqueueIn) (*client.Activity, error) {
		lastEnq = in
		row, _ := json.Marshal(tasks.StandaloneActivity{
			Execution: tasks.ExecutionRef{WorkflowId: in.ID, RunId: in.ID},
			Type:      tasks.TypeRef{Name: in.Type},
			TaskQueue: in.Queue,
			Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
			StartTime: "2026-12-20T12:00:00Z",
		})
		return &client.Activity{Row: row}, nil
	}
	flowRunListActivities = func(_ context.Context, _ string, _ *client.ActivitiesIn) (*client.Activities, error) {
		rows, _ := json.Marshal([]tasks.StandaloneActivity{
			{
				Execution: tasks.ExecutionRef{WorkflowId: "run-a", RunId: "run-a"},
				Type:      tasks.TypeRef{Name: "hanzod.run"},
				TaskQueue: "queue:" + testDevA + ".p1",
				Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
				StartTime: "2026-12-20T12:01:00Z",
			},
			{
				Execution: tasks.ExecutionRef{WorkflowId: "run-b", RunId: "run-b"},
				Type:      tasks.TypeRef{Name: "research.bench"},
				TaskQueue: "gpu-jobs",
				Status:    "ACTIVITY_TASK_STATE_COMPLETED",
				StartTime: "2026-12-20T11:59:00Z",
				CloseTime: "2026-12-20T12:00:00Z",
			},
		})
		return &client.Activities{Rows: rows}, nil
	}
	flowRunGetActivity = func(_ context.Context, _ string, in *client.ActivityIn) (*client.Activity, error) {
		typ := "hanzod.run"
		if in.ID == "eval-1" {
			typ = "eval.run"
		}
		row, _ := json.Marshal(tasks.StandaloneActivity{
			Execution: tasks.ExecutionRef{WorkflowId: in.ID, RunId: in.ID},
			Type:      tasks.TypeRef{Name: typ},
			TaskQueue: "gpu:" + testDevA,
			Identity:  testDevA,
			Status:    "ACTIVITY_TASK_STATE_COMPLETED",
			Attempt:   1,
			Result:    map[string]any{"exit_code": 0, "secret": "hidden-on-eval"},
		})
		return &client.Activity{Row: row}, nil
	}
	flowRunCancelActivity = func(_ context.Context, _ string, in *client.CancelIn) error {
		lastCancel = in
		return nil
	}

	// 1. Unauthenticated requests are refused 401.
	for _, probe := range []struct{ m, p, b string }{
		{http.MethodGet, "/v1/flows/runs", ""},
		{http.MethodPost, "/v1/flows/runs", `{"type":"hanzod.run"}`},
		{http.MethodGet, "/v1/flows/runs/run-a", ""},
		{http.MethodPost, "/v1/flows/runs/run-a/cancel", `{}`},
	} {
		code, _ := do(t, app, probe.m, probe.p, "", "acme", probe.b)
		if code != http.StatusUnauthorized {
			t.Fatalf("%s %s without auth = %d, want 401", probe.m, probe.p, code)
		}
	}

	// 2. Sealed eval.* submission is refused 422; mutable hostname target is refused 400.
	if code, _ := do(t, app, http.MethodPost, "/v1/flows/runs", "u1", "acme", `{"type":"eval.run","target":"`+testDevA+`"}`); code != http.StatusUnprocessableEntity {
		t.Fatalf("eval.run submit = %d, want 422", code)
	}
	if code, _ := do(t, app, http.MethodPost, "/v1/flows/runs", "u1", "acme", `{"type":"hanzod.run","target":"isis"}`); code != http.StatusBadRequest {
		t.Fatalf("hostname target submit = %d, want 400", code)
	}

	// 3. Exclusive reservation blocks contending submit (409), permits holder's reservation_id (200).
	reservedTarget = testDevA
	if code, body := do(t, app, http.MethodPost, "/v1/flows/runs", "u1", "acme", `{"id":"run-1","type":"hanzod.run","target":"`+testDevA+`","priority":1,"input":{"cmd":"true"}}`); code != http.StatusConflict || !strings.Contains(body, "res-busy") {
		t.Fatalf("reserved target submit = %d %s, want 409 with res-busy", code, body)
	}
	code, body := do(t, app, http.MethodPost, "/v1/flows/runs", "u1", "acme", `{"id":"run-1","type":"hanzod.run","target":"`+testDevA+`","priority":1,"reservation_id":"res-ok","input":{"cmd":"true"}}`)
	if code != http.StatusOK {
		t.Fatalf("authorized reserved submit = %d %s, want 200", code, body)
	}
	if lastEnq == nil || lastEnq.Queue != "queue:"+testDevA+".p1" || lastEnq.Namespace != "gpu-jobs" || string(lastEnq.Input) != `{"cmd":"true"}` {
		t.Fatalf("unexpected enqueue call: %+v", lastEnq)
	}

	// 4. Org-wide GET /v1/flows/runs (no ?flow=) lists async runs filtered by target and status.
	code, body = do(t, app, http.MethodGet, "/v1/flows/runs?target="+testDevA+"&status=queued", "u1", "acme", "")
	if code != http.StatusOK || !strings.Contains(body, `"id":"run-a"`) || strings.Contains(body, `"id":"run-b"`) {
		t.Fatalf("filtered list = %d %s", code, body)
	}

	// 5. GET /v1/flows/runs/:id returns result for normal runs and redacts result for sealed eval.* runs.
	code, body = do(t, app, http.MethodGet, "/v1/flows/runs/run-a", "u1", "acme", "")
	if code != http.StatusOK || !strings.Contains(body, `"exit_code":0`) {
		t.Fatalf("get normal run = %d %s", code, body)
	}
	code, body = do(t, app, http.MethodGet, "/v1/flows/runs/eval-1", "u1", "acme", "")
	if code != http.StatusOK || strings.Contains(body, "hidden-on-eval") {
		t.Fatalf("get eval run leaked result: %d %s", code, body)
	}

	// 6. POST /v1/flows/runs/:id/cancel forwards to the single durable engine.
	code, body = do(t, app, http.MethodPost, "/v1/flows/runs/run-a/cancel", "u1", "acme", `{"reason":"superseded"}`)
	if code != http.StatusOK || !strings.Contains(body, `"status":"canceled"`) || lastCancel == nil || lastCancel.ID != "run-a" || lastCancel.Reason != "superseded" {
		t.Fatalf("cancel run = %d %s cancel=%+v", code, body, lastCancel)
	}
}
