package compute

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/plane"
	tasks "hanzo.ai/tasks/pkg/tasks"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

const (
	multiGPUDevID = "dev_11111111111111111111111111111111"
	legacyGPUDev  = "dev_22222222222222222222222222222222"
	cpuOnlyDevID  = "dev_33333333333333333333333333333333"
	offlineDevID  = "dev_44444444444444444444444444444444"
)

func floatPtr(v float64) *float64 { return &v }

// stubOrgDevices replaces both orgDevices and deviceOf for the duration of a test,
// keyed strictly by org so cross-org isolation is exercised honestly.
func stubOrgDevices(t *testing.T, byOrg map[string][]client.HostDevice) {
	t.Helper()
	origList := orgDevices
	origOne := deviceOf
	orgDevices = func(_ context.Context, org string) ([]client.HostDevice, error) {
		return slices.Clone(byOrg[org]), nil
	}
	deviceOf = func(_ context.Context, org, id string) (client.HostDevice, error) {
		for _, d := range byOrg[org] {
			if d.ID == id {
				return d, nil
			}
		}
		return client.HostDevice{}, zip.ErrBadRequest("no machine of this org has that device id")
	}
	t.Cleanup(func() {
		orgDevices = origList
		deviceOf = origOne
	})
}

// mockWorkflowPeer runs an in-process ZAP peer for workflow ops (activities, enqueue,
// activity, cancel) keyed by (org, namespace, id) so multi-tenant & compat flows run
// over the real plane client.
type mockWorkflowPeer struct {
	mu       sync.Mutex
	jobs     map[string]map[string]map[string]tasks.StandaloneActivity // org -> ns -> id -> act
	enqueues []client.EnqueueIn
	cancels  []client.CancelIn
}

func startMockWorkflowPeer(t *testing.T) *mockWorkflowPeer {
	t.Helper()
	return startWorkflowPages(t, nil)
}

func workflowSocket(t *testing.T) {
	t.Helper()
	sockDir, err := os.MkdirTemp("", "gpuswf")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	t.Setenv("ZIP_RUNTIME_DIR", sockDir)
	plane.Unbind()
	t.Cleanup(plane.Unbind)
}

func startWorkflowPages(t *testing.T, list func(*client.ActivitiesIn) (*client.Activities, error)) *mockWorkflowPeer {
	t.Helper()
	workflowSocket(t)

	m := &mockWorkflowPeer{
		jobs: map[string]map[string]map[string]tasks.StandaloneActivity{},
	}

	peer := zip.New(zip.Config{Logger: luxlog.New("test")})
	peer.Post("/workflow/activities", func(ctx context.Context, in *client.ActivitiesIn) (*client.Activities, error) {
		if list != nil {
			return list(in)
		}
		org := cloud.Who(ctx).Org
		m.mu.Lock()
		defer m.mu.Unlock()
		var rows []tasks.StandaloneActivity
		if byNS, ok := m.jobs[org]; ok {
			for _, a := range byNS[in.Namespace] {
				rows = append(rows, a)
			}
		}
		raw, _ := json.Marshal(rows)
		return &client.Activities{Rows: raw}, nil
	}, zip.WithOperationID(client.WorkflowActivities))

	peer.Post("/workflow/enqueue", func(ctx context.Context, in *client.EnqueueIn) (*client.Activity, error) {
		org := cloud.Who(ctx).Org
		m.mu.Lock()
		defer m.mu.Unlock()
		m.enqueues = append(m.enqueues, *in)
		if m.jobs[org] == nil {
			m.jobs[org] = map[string]map[string]tasks.StandaloneActivity{}
		}
		if m.jobs[org][in.Namespace] == nil {
			m.jobs[org][in.Namespace] = map[string]tasks.StandaloneActivity{}
		}
		if existing, ok := m.jobs[org][in.Namespace][in.ID]; ok {
			b, _ := json.Marshal(existing)
			return &client.Activity{Row: b}, nil
		}
		var decoded any
		_ = json.Unmarshal(in.Input, &decoded)
		act := tasks.StandaloneActivity{
			Execution: tasks.ExecutionRef{WorkflowId: in.ID, RunId: in.ID},
			Type:      tasks.TypeRef{Name: in.Type},
			TaskQueue: in.Queue,
			Input:     decoded,
			Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
			Attempt:   1,
			StartTime: time.Now().UTC().Format(time.RFC3339),
		}
		m.jobs[org][in.Namespace][in.ID] = act
		b, _ := json.Marshal(act)
		return &client.Activity{Row: b}, nil
	}, zip.WithOperationID(client.WorkflowEnqueue))

	peer.Post("/workflow/activity", func(ctx context.Context, in *client.ActivityIn) (*client.Activity, error) {
		org := cloud.Who(ctx).Org
		m.mu.Lock()
		defer m.mu.Unlock()
		if byNS, ok := m.jobs[org]; ok {
			if a, ok := byNS[in.Namespace][in.ID]; ok {
				b, _ := json.Marshal(a)
				return &client.Activity{Row: b}, nil
			}
		}
		return nil, zip.ErrNotFound("activity: no such activity")
	}, zip.WithOperationID(client.WorkflowActivity))

	peer.Post("/workflow/cancel", func(ctx context.Context, in *client.CancelIn) (*client.Unit, error) {
		org := cloud.Who(ctx).Org
		m.mu.Lock()
		defer m.mu.Unlock()
		m.cancels = append(m.cancels, *in)
		if byNS, ok := m.jobs[org]; ok {
			if a, ok := byNS[in.Namespace][in.ID]; ok {
				a.Status = "ACTIVITY_TASK_STATE_CANCELED"
				byNS[in.Namespace][in.ID] = a
				return &client.Unit{}, nil
			}
		}
		return nil, zip.ErrNotFound("cancel: no such activity")
	}, zip.WithOperationID(client.WorkflowCancel))

	sock := zip.SocketPath("workflow")
	go func() { _ = peer.Listen(sock) }()
	t.Cleanup(func() { _ = peer.Shutdown() })
	for range 300 {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return m
}

func (m *mockWorkflowPeer) seed(org, ns string, a tasks.StandaloneActivity) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.jobs[org] == nil {
		m.jobs[org] = map[string]map[string]tasks.StandaloneActivity{}
	}
	if m.jobs[org][ns] == nil {
		m.jobs[org][ns] = map[string]tasks.StandaloneActivity{}
	}
	m.jobs[org][ns][a.Execution.WorkflowId] = a
}

func doGPUAs(t *testing.T, app *zip.App, method, path, org, user string, body any) (int, []byte) {
	t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rd)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if org != "" {
		req.Header.Set("X-Org-Id", org)
		req.Header.Set("X-User-Id", user)
		req.Header.Set("X-User-Owner", org)
	}
	resp, err := app.Test(req, zip.TestConfig{Timeout: 10 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

// TestListAndFilterMultiGPUDevices verifies that a 4-GPU device emits 4 independently
// addressable GPUs linked to device_id, a legacy single-GPU device synthesizes index 0,
// a CPU-only device emits 0 GPUs, cloud GPU machines fold in cleanly, and query filters
// (?device_id=, ?backend=, ?idle=true, ?min_memory_gb=) all compose accurately.
func TestListAndFilterMultiGPUDevices(t *testing.T) {
	wf := startMockWorkflowPeer(t)
	now := time.Now().UTC()
	// Seed a running job pinned to GPU index 2 on the 4-GPU device, and a queued job on index 1.
	wf.seed("acme", gpuNamespace, tasks.StandaloneActivity{
		Execution:   tasks.ExecutionRef{WorkflowId: "job-busy-gpu2", RunId: "job-busy-gpu2"},
		Type:        tasks.TypeRef{Name: "research.bench"},
		TaskQueue:   "gpu:" + multiGPUDevID,
		Identity:    multiGPUDevID,
		Input:       map[string]any{"name": "bench-gpu2", "gpu_index": 2},
		Status:      "ACTIVITY_TASK_STATE_STARTED",
		StartTime:   now.Add(-time.Minute).Format(time.RFC3339),
		LeaseExpiry: now.Add(time.Hour).Format(time.RFC3339),
	})
	wf.seed("acme", gpuNamespace, tasks.StandaloneActivity{
		Execution: tasks.ExecutionRef{WorkflowId: "job-queued-gpu1", RunId: "job-queued-gpu1"},
		Type:      tasks.TypeRef{Name: "studio.render"},
		TaskQueue: "gpu:" + multiGPUDevID,
		Input:     map[string]any{"gpu_index": 1},
		Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
		StartTime: now.Format(time.RFC3339),
	})

	stubOrgDevices(t, map[string][]client.HostDevice{
		"acme": {
			{
				ID:               multiGPUDevID,
				Name:             "hgx-4",
				Owner:            "app:acme/grid",
				Fleet:            true,
				State:            "online",
				ExecutionClasses: []string{"cuda", "train", "inference"},
				GPUs: []client.HostGPU{
					{Index: 0, Name: "NVIDIA H100 80GB", Backend: "cuda", MemoryGB: 80, UtilizationPct: floatPtr(4.5)},
					{Index: 1, Name: "NVIDIA H100 80GB", Backend: "cuda", MemoryGB: 80, UtilizationPct: floatPtr(0.0)},
					{Index: 2, Name: "NVIDIA RTX 4090", Backend: "cuda", MemoryGB: 24, UtilizationPct: floatPtr(92.0)},
					{Index: 3, Name: "NVIDIA RTX 4090", Backend: "cuda", MemoryGB: 24, UtilizationPct: floatPtr(1.0)},
				},
			},
			{
				ID:               legacyGPUDev,
				Name:             "halo",
				Owner:            "app:acme/grid",
				Fleet:            true,
				State:            "online",
				ExecutionClasses: []string{"rocm", "inference"},
				Accelerator:      "AMD Strix Halo",
				MemoryGB:         128,
			},
			{
				ID:               cpuOnlyDevID,
				Name:             "build-box",
				Owner:            "u-alice",
				State:            "online",
				ExecutionClasses: []string{"cpu"},
				MemoryGB:         64,
			},
			{
				ID:          offlineDevID,
				Name:        "sleepy-gpu",
				Owner:       "app:acme/grid",
				Fleet:       true,
				State:       "offline",
				Accelerator: "NVIDIA GB10",
				MemoryGB:    128,
			},
		},
		"other": {
			{
				ID:          "dev_99999999999999999999999999999999",
				Name:        "other-gpu",
				Owner:       "app:other/grid",
				Fleet:       true,
				State:       "online",
				Accelerator: "NVIDIA B200",
				MemoryGB:    192,
			},
		},
	})

	fv := &fakeVisor{
		machinesByOwner: map[string][]map[string]any{
			"acme": {
				{"owner": "acme", "name": "cloud-h100", "id": "m-1", "size": "gpu-h100x2-160gb", "state": "running", "provider": "digitalocean"},
			},
		},
	}
	app := mountApp(t, fv)

	// 1. Unfiltered GET /v1/gpus: 4 (hgx-4) + 1 (legacy halo) + 0 (cpu-only) + 1 (offline) + 2 (cloud-h100) = 8 GPUs.
	code, body := doGPUAs(t, app, http.MethodGet, "/v1/gpus", "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/gpus = %d: %s", code, body)
	}
	var all orgGPUList
	if err := json.Unmarshal(body, &all); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if bytes.Contains(body, []byte(`"degraded"`)) {
		t.Fatalf("healthy inventory reported as degraded: %s", body)
	}
	if len(all.GPUs) != 8 {
		t.Fatalf("want 8 GPUs (4 multi + 1 legacy + 0 cpu + 1 offline + 2 cloud), got %d: %+v", len(all.GPUs), all.GPUs)
	}
	for _, g := range all.GPUs {
		if g.DeviceID == cpuOnlyDevID {
			t.Fatalf("CPU-only device must emit 0 GPUs, found %+v", g)
		}
		if g.DeviceID == "dev_99999999999999999999999999999999" {
			t.Fatalf("cross-org GPU leaked into acme: %+v", g)
		}
	}

	// 2. Filter ?device_id=<multiGPUDevID>: returns 4 independently addressable GPUs.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus?device_id="+multiGPUDevID, "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("filter device_id = %d: %s", code, body)
	}
	var devOnly orgGPUList
	_ = json.Unmarshal(body, &devOnly)
	if len(devOnly.GPUs) != 4 {
		t.Fatalf("want 4 GPUs on %s, got %d", multiGPUDevID, len(devOnly.GPUs))
	}
	for i, g := range devOnly.GPUs {
		wantID := multiGPUDevID + ":" + string(rune('0'+i))
		if g.ID != wantID || g.DeviceID != multiGPUDevID || g.Index != i {
			t.Fatalf("gpu[%d] = %+v, want id=%s device_id=%s index=%d", i, g, wantID, multiGPUDevID, i)
		}
	}
	if devOnly.GPUs[2].Status != "busy" || devOnly.GPUs[2].ActiveJobID != "job-busy-gpu2" {
		t.Fatalf("gpu:2 should be busy with job-busy-gpu2, got %+v", devOnly.GPUs[2])
	}
	if devOnly.GPUs[1].Queued != 1 || devOnly.GPUs[1].Status != "idle" {
		t.Fatalf("gpu:1 should have queued=1 and status=idle, got %+v", devOnly.GPUs[1])
	}
	if devOnly.GPUs[0].Status != "idle" || devOnly.GPUs[3].Status != "idle" {
		t.Fatalf("gpu:0 and gpu:3 should stay idle, got %+v / %+v", devOnly.GPUs[0], devOnly.GPUs[3])
	}

	// 3. Filter ?device_id=<multiGPUDevID>&idle=true: excludes busy gpu:2, returns 3 GPUs.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus?device_id="+multiGPUDevID+"&idle=true", "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("filter idle = %d: %s", code, body)
	}
	var idleOnly orgGPUList
	_ = json.Unmarshal(body, &idleOnly)
	if len(idleOnly.GPUs) != 3 {
		t.Fatalf("want 3 idle GPUs on multi-GPU device, got %d: %+v", len(idleOnly.GPUs), idleOnly.GPUs)
	}
	for _, g := range idleOnly.GPUs {
		if g.Index == 2 {
			t.Fatalf("busy gpu:2 must be excluded by ?idle=true")
		}
	}

	// 4. Filter ?backend=rocm: returns only legacy single-GPU device synthesized at index 0.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus?backend=rocm", "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("filter backend=rocm = %d: %s", code, body)
	}
	var rocmOnly orgGPUList
	_ = json.Unmarshal(body, &rocmOnly)
	if len(rocmOnly.GPUs) != 1 || rocmOnly.GPUs[0].ID != legacyGPUDev+":0" || rocmOnly.GPUs[0].Index != 0 || rocmOnly.GPUs[0].MemoryGB != 128 {
		t.Fatalf("backend=rocm want legacy device index 0 (128GB), got %+v", rocmOnly.GPUs)
	}

	// 5. Filter ?device_id=<multiGPUDevID>&min_memory_gb=80: returns the 2x 80GB H100s, excluding 24GB 4090s.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus?device_id="+multiGPUDevID+"&min_memory_gb=80", "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("filter min_memory_gb = %d: %s", code, body)
	}
	var bigMem orgGPUList
	_ = json.Unmarshal(body, &bigMem)
	if len(bigMem.GPUs) != 2 {
		t.Fatalf("want 2 GPUs >=80GB on multi-GPU device, got %d: %+v", len(bigMem.GPUs), bigMem.GPUs)
	}

	// 6. GET /v1/gpus/:id returns detail with device link, active job, and telemetry.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/"+multiGPUDevID+":2", "acme", "u-alice", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/gpus/:id = %d: %s", code, body)
	}
	var detail gpuDetail
	if err := json.Unmarshal(body, &detail); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	if detail.ID != multiGPUDevID+":2" || detail.Device == nil || detail.Device.ID != multiGPUDevID || detail.ActiveJob == nil || detail.ActiveJob.ID != "job-busy-gpu2" || detail.UtilizationPct == nil || *detail.UtilizationPct != 92.0 {
		t.Fatalf("unexpected gpuDetail: %+v", detail)
	}

	// 7. Cross-org caller gets 404 on acme's GPU detail.
	if code, _ := doGPUAs(t, app, http.MethodGet, "/v1/gpus/"+multiGPUDevID+":2", "other", "u-eve", nil); code != http.StatusNotFound {
		t.Fatalf("cross-org GET /v1/gpus/:id want 404, got %d", code)
	}
}

func TestGPUQueuePages(t *testing.T) {
	// Workflow filters rows by access after paging, so even an empty page can
	// have a successor. A duplicate in the old namespace must lose to gpu.
	startWorkflowPages(t, func(in *client.ActivitiesIn) (*client.Activities, error) {
		if in.Cursor == "" {
			return &client.Activities{Rows: []byte("[]"), Next: "more"}, nil
		}
		if in.Cursor != "more" {
			return nil, zip.ErrBadRequest("unexpected cursor")
		}
		rows := []tasks.StandaloneActivity{{
			Execution: tasks.ExecutionRef{WorkflowId: "same", RunId: "one"},
			Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
		}}
		if in.Namespace == legacyGPUNamespace {
			rows = append(rows, tasks.StandaloneActivity{
				Execution: tasks.ExecutionRef{WorkflowId: "old", RunId: "one"},
				Status:    "ACTIVITY_TASK_STATE_STARTED",
			})
		}
		raw, err := json.Marshal(rows)
		return &client.Activities{Rows: raw}, err
	})
	app := mountApp(t, &fakeVisor{})
	for _, path := range []string{"/v1/gpus/queue", "/v1/compute/fleet/jobs"} {
		code, body := do(t, app, http.MethodGet, path, "acme", nil)
		var got jobList
		if code != http.StatusOK || json.Unmarshal(body, &got) != nil || len(got.Jobs) != 2 ||
			got.Jobs[0].ID != "same" || got.Jobs[0].Namespace != gpuNamespace ||
			got.Jobs[1].ID != "old" || got.Jobs[1].Namespace != legacyGPUNamespace {
			t.Errorf("%s lost or duplicated a visible job: %d %s", path, code, body)
		}
	}
}

func TestGPUQueueIncomplete(t *testing.T) {
	for _, tc := range []struct{ name, ns, cursor string }{
		{"missing engine", gpuNamespace, ""},
		{"legacy failure", legacyGPUNamespace, ""},
		{"second page", gpuNamespace, "more"},
		{"malformed page", legacyGPUNamespace, "more"},
		{"invalid row", gpuNamespace, "more"},
		{"cursor cycle", gpuNamespace, "more"},
		{"page limit", legacyGPUNamespace, "more"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startWorkflowPages(t, func(in *client.ActivitiesIn) (*client.Activities, error) {
				page := &client.Activities{Rows: []byte(`[{"execution":{"workflowId":"partial"},"status":"ACTIVITY_TASK_STATE_SCHEDULED"}]`)}
				if in.Namespace != tc.ns {
					return page, nil
				}
				if in.Cursor == "" && tc.cursor != "" {
					page.Next = tc.cursor
					return page, nil
				}
				switch tc.name {
				case "malformed page":
					page.Rows = []byte("{")
				case "invalid row":
					page.Rows = []byte("[{}]")
				case "cursor cycle":
					page.Next = in.Cursor
				case "page limit":
					page.Next = in.Cursor + "x"
				default:
					return nil, zip.ErrInternal("private backend detail")
				}
				return page, nil
			})
			app := mountApp(t, &fakeVisor{})
			for _, path := range []string{"/v1/gpus/queue", "/v1/compute/fleet/jobs"} {
				code, body := do(t, app, http.MethodGet, path, "acme", nil)
				if code != http.StatusServiceUnavailable || !strings.Contains(string(body), "queue unavailable") ||
					bytes.Contains(body, []byte("private backend detail")) || bytes.Contains(body, []byte(`"jobs"`)) {
					t.Errorf("%s must reject incomplete results: %d %s", path, code, body)
				}
			}
		})
	}
}

func TestGPUInventoryWithoutQueue(t *testing.T) {
	startWorkflowPages(t, func(in *client.ActivitiesIn) (*client.Activities, error) {
		switch in.Namespace {
		case legacyGPUNamespace:
			return nil, zip.ErrInternal("private backend detail")
		case fleetNamespace:
			raw, err := json.Marshal([]tasks.StandaloneActivity{{
				Execution:         tasks.ExecutionRef{WorkflowId: "node"},
				Status:            "ACTIVITY_TASK_STATE_SCHEDULED",
				LastHeartbeatTime: time.Now().UTC().Format(time.RFC3339),
				Input:             fleetRegistration{Hostname: "node", Busy: true, GPUs: []byoGPU{{Name: "GPU"}}},
			}})
			return &client.Activities{Rows: raw}, err
		}
		return &client.Activities{Rows: []byte("[]")}, nil
	})
	stubOrgDevices(t, map[string][]client.HostDevice{"acme": {
		{ID: multiGPUDevID, State: "online", Accelerator: "GPU"},
		{ID: offlineDevID, State: "offline", Accelerator: "GPU"},
	}})
	app := mountApp(t, &fakeVisor{})
	for _, path := range []string{"/v1/gpus", "/v1/gpus?idle=true", "/v1/gpus/" + multiGPUDevID, "/v1/compute/fleet"} {
		code, body := do(t, app, http.MethodGet, path, "acme", nil)
		var got struct {
			Degraded []sourceFailure
			GPUs     []GPU
			Units    []fleetUnit
			Status   string
		}
		if code != http.StatusOK || json.Unmarshal(body, &got) != nil || len(got.Degraded) != 1 ||
			got.Degraded[0].Source != "queue" || got.Degraded[0].Reason == "" || strings.Contains(string(body), "private backend detail") {
			t.Errorf("%s must show unavailable queue: %d %s", path, code, body)
			continue
		}
		switch path {
		case "/v1/gpus":
			if len(got.GPUs) != 3 || got.GPUs[0].Status != "unknown" || got.GPUs[1].Status != "offline" || got.GPUs[2].Status != "busy" {
				t.Errorf("lost inventory or reported false availability: %s", body)
			}
		case "/v1/gpus?idle=true":
			if got.GPUs == nil || len(got.GPUs) != 0 {
				t.Errorf("unknown GPU advertised as idle: %s", body)
			}
		case "/v1/compute/fleet":
			if len(got.Units) != 1 || got.Units[0].Unit != "node" {
				t.Errorf("lost fleet unit: %s", body)
			}
		default:
			if got.Status != "unknown" {
				t.Errorf("misleading GPU status: %s", body)
			}
		}
	}
}

// TestGPURunQueueCancelAndLegacyCompat verifies:
// - POST /v1/gpus/run submits onto canonical "gpu" namespace across workload types
// - POST /v1/gpus/:id/run pins to device queue "gpu:<device_id>" with gpu_index in input
// - GET /v1/gpus/queue folds canonical "gpu" + legacy "gpu-jobs" cleanly and filters by ?gpu=, ?device_id=, ?status=
// - GET /v1/gpus/queue/:id & DELETE /v1/gpus/queue/:id work for BOTH canonical "gpu" and legacy "gpu-jobs"
func TestGPURunQueueCancelAndLegacyCompat(t *testing.T) {
	wf := startMockWorkflowPeer(t)
	stubOrgDevices(t, map[string][]client.HostDevice{
		"acme": {
			{ID: multiGPUDevID, Name: "hgx-4", Owner: "app:acme/grid", Fleet: true, State: "online"},
		},
	})
	app := mountApp(t, &fakeVisor{})

	// Seed a legacy in-flight job on "gpu-jobs" (from an un-upgraded hanzod/0.6.13 worker).
	wf.seed("acme", legacyGPUNamespace, tasks.StandaloneActivity{
		Execution: tasks.ExecutionRef{WorkflowId: "legacy-job-1", RunId: "legacy-job-1"},
		Type:      tasks.TypeRef{Name: "studio.render"},
		TaskQueue: "gpu-jobs",
		Status:    "ACTIVITY_TASK_STATE_SCHEDULED",
		StartTime: time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339),
	})

	// 1. Submit shared-lane jobs across workload types via POST /v1/gpus/run.
	for _, typ := range []string{"research.bench", "engine.serve", "studio.render", "fn.run", "hanzod.run"} {
		jobID := "run-" + strings.ReplaceAll(typ, ".", "-")
		code, body := doGPUAs(t, app, http.MethodPost, "/v1/gpus/run", "acme", "u-bob", map[string]any{
			"id":    jobID,
			"type":  typ,
			"input": map[string]any{"name": jobID, "command": "echo " + jobID},
		})
		if code != http.StatusOK {
			t.Fatalf("POST /v1/gpus/run (%s) = %d: %s", typ, code, body)
		}
		var sub jobSubmitted
		_ = json.Unmarshal(body, &sub)
		if sub.ID != jobID || sub.Type != typ || sub.Status != "queued" || sub.GPU != "" {
			t.Fatalf("submit (%s) = %+v", typ, sub)
		}
	}

	// Verify all 5 shared submissions went onto canonical namespace "gpu" and queue "gpu".
	if len(wf.enqueues) != 5 {
		t.Fatalf("want 5 enqueues, got %d", len(wf.enqueues))
	}
	for _, enq := range wf.enqueues {
		if enq.Namespace != gpuNamespace || enq.Queue != gpuNamespace {
			t.Fatalf("shared run enqueued on ns=%q queue=%q, want %q/%q", enq.Namespace, enq.Queue, gpuNamespace, gpuNamespace)
		}
	}

	// 2. Submit pinned GPU job via POST /v1/gpus/<device_id>:3/run.
	code, body := doGPUAs(t, app, http.MethodPost, "/v1/gpus/"+multiGPUDevID+":3/run", "acme", "u-bob", map[string]any{
		"job_id": "pinned-gpu3",
		"type":   "engine.serve",
		"input":  map[string]any{"model": "zen-4"},
	})
	if code != http.StatusOK {
		t.Fatalf("POST /v1/gpus/:id/run = %d: %s", code, body)
	}
	last := wf.enqueues[len(wf.enqueues)-1]
	if last.Namespace != gpuNamespace || last.Queue != "gpu:"+multiGPUDevID || last.Type != "engine.serve" {
		t.Fatalf("pinned enqueue = %+v, want ns=gpu queue=gpu:%s type=engine.serve", last, multiGPUDevID)
	}
	var pinnedIn map[string]any
	_ = json.Unmarshal(last.Input, &pinnedIn)
	if pinnedIn["gpu_index"] != float64(3) || pinnedIn["model"] != "zen-4" {
		t.Fatalf("pinned input = %v, want gpu_index=3 and model=zen-4", pinnedIn)
	}

	// 3. GET /v1/gpus/queue folds BOTH canonical "gpu" (6) + legacy "gpu-jobs" (1) = 7 jobs.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/queue", "acme", "u-bob", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/gpus/queue = %d: %s", code, body)
	}
	var q jobList
	_ = json.Unmarshal(body, &q)
	if len(q.Jobs) != 7 {
		t.Fatalf("want 7 jobs (6 canonical + 1 legacy), got %d", len(q.Jobs))
	}
	namespaces := map[string]int{}
	for _, j := range q.Jobs {
		namespaces[j.Namespace]++
	}
	if namespaces["gpu"] != 6 || namespaces["gpu-jobs"] != 1 {
		t.Fatalf("namespace fold = %v, want gpu=6 gpu-jobs=1", namespaces)
	}

	// 4. Filter queue by ?device_id=<multiGPUDevID> returns only pinned-gpu3.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/queue?device_id="+multiGPUDevID, "acme", "u-bob", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/gpus/queue?device_id = %d: %s", code, body)
	}
	var filtered jobList
	_ = json.Unmarshal(body, &filtered)
	if len(filtered.Jobs) != 1 || filtered.Jobs[0].ID != "pinned-gpu3" {
		t.Fatalf("device_id filter = %+v, want [pinned-gpu3]", filtered.Jobs)
	}

	// 5. GET /v1/gpus/queue/:id finds legacy job via 404 fallback.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/queue/legacy-job-1", "acme", "u-bob", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/gpus/queue/legacy-job-1 = %d: %s", code, body)
	}
	var leg gpuJob
	_ = json.Unmarshal(body, &leg)
	if leg.ID != "legacy-job-1" || leg.Namespace != legacyGPUNamespace {
		t.Fatalf("legacy job read = %+v", leg)
	}

	// 6. DELETE /v1/gpus/queue/:id cancels canonical job AND legacy job.
	code, body = doGPUAs(t, app, http.MethodDelete, "/v1/gpus/queue/pinned-gpu3", "acme", "u-bob", nil)
	if code != http.StatusOK {
		t.Fatalf("DELETE /v1/gpus/queue/pinned-gpu3 = %d: %s", code, body)
	}
	code, body = doGPUAs(t, app, http.MethodDelete, "/v1/gpus/queue/legacy-job-1", "acme", "u-bob", nil)
	if code != http.StatusOK {
		t.Fatalf("DELETE /v1/gpus/queue/legacy-job-1 = %d: %s", code, body)
	}
	// Verify both are now canceled.
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/queue?status=canceled", "acme", "u-bob", nil)
	var canceledList jobList
	_ = json.Unmarshal(body, &canceledList)
	if code != http.StatusOK || len(canceledList.Jobs) != 2 {
		t.Fatalf("canceled jobs = %d %+v, want 2", code, canceledList.Jobs)
	}

	// 7. Cross-org caller sees empty queue and cannot cancel acme's jobs (404).
	code, body = doGPUAs(t, app, http.MethodGet, "/v1/gpus/queue", "other", "u-eve", nil)
	var otherQ jobList
	if code != http.StatusOK || json.Unmarshal(body, &otherQ) != nil || otherQ.Jobs == nil || len(otherQ.Jobs) != 0 {
		t.Fatalf("cross-org queue want empty, got %d %+v", code, otherQ.Jobs)
	}
	if code, _ := doGPUAs(t, app, http.MethodDelete, "/v1/gpus/queue/run-research-bench", "other", "u-eve", nil); code != http.StatusNotFound {
		t.Fatalf("cross-org DELETE want 404, got %d", code)
	}
}

// TestGPUsRequireTenantFailClosed verifies every /v1/gpus route refuses unauthenticated callers with 401.
func TestGPUsRequireTenantFailClosed(t *testing.T) {
	app := mountApp(t, &fakeVisor{})
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/v1/gpus", nil},
		{http.MethodGet, "/v1/gpus/" + multiGPUDevID + ":0", nil},
		{http.MethodGet, "/v1/gpus/queue", nil},
		{http.MethodGet, "/v1/gpus/queue/job-1", nil},
		{http.MethodPost, "/v1/gpus/run", map[string]any{"type": "research.bench"}},
		{http.MethodPost, "/v1/gpus/" + multiGPUDevID + ":0/run", map[string]any{"type": "research.bench"}},
		{http.MethodDelete, "/v1/gpus/queue/job-1", nil},
		{http.MethodPost, "/v1/gpus/queue/job-1/cancel", nil},
	} {
		if code, body := doGPUAs(t, app, tc.method, tc.path, "", "", tc.body); code != http.StatusUnauthorized {
			t.Errorf("unauthenticated %s %s want 401, got %d: %s", tc.method, tc.path, code, body)
		}
	}
}

func doGPURawAs(t *testing.T, app *zip.App, method, path, org, user string, rawJSON string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(rawJSON))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Org-Id", org)
	req.Header.Set("X-User-Id", user)
	req.Header.Set("X-User-Owner", org)
	resp, err := app.Test(req, zip.TestConfig{Timeout: 10 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

// TestCLIToCloudToHanzodCrossBoundaryContract feeds the EXACT verbatim JSON emitted
// by hanzoai/cli's `build_run_body` through POST /v1/gpus/run and POST /v1/gpus/:id/run
// and asserts that the enqueued activity on namespace "gpu" carries the exact field names
// and JSON types decoded by hanzoai/node's `daemon/src/tasks_worker/claim.rs`:
//   - input.command: string (Value::as_str)
//   - input.required_backend: uppercase string ("CUDA" / "METAL" / "ROCM")
//   - input.memory_gb: whole-GiB integer (Value::as_u64)
//   - input.when_idle_only: bool (Value::as_bool)
//
// Also verifies top-level convenience folding (so flat callers never silently lose
// command/backend/memory_gb/when_idle) and fail-closed 422 on commandless runs.
func TestCLIToCloudToHanzodCrossBoundaryContract(t *testing.T) {
	wf := startMockWorkflowPeer(t)
	stubOrgDevices(t, map[string][]client.HostDevice{
		"acme": {
			{ID: multiGPUDevID, Name: "hgx-4", Owner: "app:acme/grid", Fleet: true, State: "online"},
		},
	})
	app := mountApp(t, &fakeVisor{})

	decodeStrictInt := func(t *testing.T, raw json.RawMessage) map[string]any {
		t.Helper()
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var out map[string]any
		if err := dec.Decode(&out); err != nil {
			t.Fatalf("decode enqueued input %s: %v", string(raw), err)
		}
		return out
	}

	// 1. Minimal verbatim CLI output (`hanzo gpu run -- nvidia-smi`)
	minimalCLI := `{"type":"hanzod.run","input":{"command":"nvidia-smi"}}`
	if code, body := doGPURawAs(t, app, http.MethodPost, "/v1/gpus/run", "acme", "u-bob", minimalCLI); code != http.StatusOK {
		t.Fatalf("minimal CLI payload = %d: %s", code, body)
	}
	enq := wf.enqueues[len(wf.enqueues)-1]
	if enq.Namespace != "gpu" || enq.Queue != "gpu" || enq.Type != "hanzod.run" {
		t.Fatalf("minimal enqueue meta = %+v", enq)
	}
	in1 := decodeStrictInt(t, enq.Input)
	if in1["command"] != "nvidia-smi" {
		t.Fatalf("minimal input.command = %#v, want \"nvidia-smi\"", in1["command"])
	}
	if _, hasIdle := in1["when_idle_only"]; hasIdle {
		t.Fatalf("minimal input must not fabricate when_idle_only: %v", in1)
	}

	// 2. Full verbatim CLI output with --gpu, --backend cuda, --memory-gb 80, --when-idle
	fullCLI := `{"type":"hanzod.run","gpu":"` + multiGPUDevID + `:2","when_idle_only":true,"input":{"command":"python3 train.py --fp16 --note 'hello world'","required_backend":"CUDA","memory_gb":80,"when_idle_only":true}}`
	if code, body := doGPURawAs(t, app, http.MethodPost, "/v1/gpus/run", "acme", "u-bob", fullCLI); code != http.StatusOK {
		t.Fatalf("full CLI payload = %d: %s", code, body)
	}
	enq = wf.enqueues[len(wf.enqueues)-1]
	if enq.Namespace != "gpu" || enq.Queue != "gpu:"+multiGPUDevID || enq.Type != "hanzod.run" {
		t.Fatalf("full enqueue meta = %+v", enq)
	}
	in2 := decodeStrictInt(t, enq.Input)
	if in2["command"] != "python3 train.py --fp16 --note 'hello world'" {
		t.Fatalf("full input.command = %#v", in2["command"])
	}
	if in2["required_backend"] != "CUDA" {
		t.Fatalf("full input.required_backend = %#v, want \"CUDA\"", in2["required_backend"])
	}
	if n, ok := in2["memory_gb"].(json.Number); !ok || n.String() != "80" {
		t.Fatalf("full input.memory_gb = %#v, want integer 80", in2["memory_gb"])
	}
	if in2["when_idle_only"] != true {
		t.Fatalf("full input.when_idle_only = %#v, want true", in2["when_idle_only"])
	}
	if idx, ok := in2["gpu_index"].(json.Number); !ok || idx.String() != "2" {
		t.Fatalf("full input.gpu_index = %#v, want integer 2", in2["gpu_index"])
	}

	// 3. Targeted route POST /v1/gpus/<device_id>:1/run with verbatim CLI output (--backend rocm --memory-gb 24.5 -> 25)
	targetedCLI := `{"type":"hanzod.run","gpu":"` + multiGPUDevID + `:1","input":{"command":"rocminfo","required_backend":"ROCM","memory_gb":25}}`
	if code, body := doGPURawAs(t, app, http.MethodPost, "/v1/gpus/"+multiGPUDevID+":1/run", "acme", "u-bob", targetedCLI); code != http.StatusOK {
		t.Fatalf("targeted CLI payload = %d: %s", code, body)
	}
	enq = wf.enqueues[len(wf.enqueues)-1]
	if enq.Namespace != "gpu" || enq.Queue != "gpu:"+multiGPUDevID || enq.Type != "hanzod.run" {
		t.Fatalf("targeted enqueue meta = %+v", enq)
	}
	in3 := decodeStrictInt(t, enq.Input)
	if in3["command"] != "rocminfo" || in3["required_backend"] != "ROCM" {
		t.Fatalf("targeted input = %v", in3)
	}
	if n, ok := in3["memory_gb"].(json.Number); !ok || n.String() != "25" {
		t.Fatalf("targeted input.memory_gb = %#v, want integer 25", in3["memory_gb"])
	}
	if idx, ok := in3["gpu_index"].(json.Number); !ok || idx.String() != "1" {
		t.Fatalf("targeted input.gpu_index = %#v, want integer 1", in3["gpu_index"])
	}

	// 4. Top-level convenience fields fold cleanly into input (zero silent drops).
	flatCaller := `{"type":"hanzod.run","command":["python3","eval.py","--tag","a b"],"backend":"metal","memory_gb":24.5,"when_idle":true,"input":{"benchmark":"gsm8k","split":"test"}}`
	if code, body := doGPURawAs(t, app, http.MethodPost, "/v1/gpus/run", "acme", "u-bob", flatCaller); code != http.StatusOK {
		t.Fatalf("flat convenience payload = %d: %s", code, body)
	}
	enq = wf.enqueues[len(wf.enqueues)-1]
	in4 := decodeStrictInt(t, enq.Input)
	if in4["command"] != "python3 eval.py --tag 'a b'" {
		t.Fatalf("folded command = %#v", in4["command"])
	}
	if in4["required_backend"] != "METAL" {
		t.Fatalf("folded required_backend = %#v, want \"METAL\"", in4["required_backend"])
	}
	if n, ok := in4["memory_gb"].(json.Number); !ok || n.String() != "25" {
		t.Fatalf("folded memory_gb = %#v, want ceiling integer 25", in4["memory_gb"])
	}
	if in4["when_idle_only"] != true {
		t.Fatalf("folded when_idle_only = %#v, want true", in4["when_idle_only"])
	}
	if in4["benchmark"] != "gsm8k" || in4["split"] != "test" {
		t.Fatalf("existing input fields must be preserved verbatim: %v", in4)
	}

	// 5. input.script satisfies command requirement (matches hanzod claim.rs:1506).
	withScript := `{"type":"research.bench","input":{"script":"nvidia-smi && echo ok"}}`
	if code, body := doGPURawAs(t, app, http.MethodPost, "/v1/gpus/run", "acme", "u-bob", withScript); code != http.StatusOK {
		t.Fatalf("script payload = %d: %s", code, body)
	}

	// 6. Fail closed (422) on commandless hanzod.run / research.bench — never enqueue a no-op job!
	beforeRejects := len(wf.enqueues)
	for _, tc := range []struct {
		name string
		path string
		body string
	}{
		{"hanzod.run empty body", "/v1/gpus/run", `{"type":"hanzod.run"}`},
		{"hanzod.run blank command", "/v1/gpus/run", `{"type":"hanzod.run","input":{"command":"   "}}`},
		{"hanzod.run empty argv", "/v1/gpus/run", `{"type":"hanzod.run","command":[]}`},
		{"research.bench missing command", "/v1/gpus/run", `{"type":"research.bench","input":{"name":"noop"}}`},
		{"default type missing command", "/v1/gpus/run", `{}`},
		{"targeted hanzod.run missing command", "/v1/gpus/" + multiGPUDevID + ":0/run", `{"type":"hanzod.run","input":{"memory_gb":8}}`},
	} {
		code, body := doGPURawAs(t, app, http.MethodPost, tc.path, "acme", "u-bob", tc.body)
		if code != http.StatusUnprocessableEntity {
			t.Errorf("%s: got %d (%s), want 422", tc.name, code, body)
		}
	}
	if len(wf.enqueues) != beforeRejects {
		t.Fatalf("commandless jobs must never enqueue: enqueues grew from %d to %d", beforeRejects, len(wf.enqueues))
	}
}
