package compute

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"hanzo.ai/cloud/sdk"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

// fakeVisor is a stand-in for the real Visor Beego service. It speaks the same
// {status,msg,data} envelope and, crucially, scopes every read by the
// ?owner query — so a test can prove cloud forwards the VALIDATED principal's org
// (not a client-forgeable field) as the tenant key. It records the last owner it
// saw for assertions.
type fakeVisor struct {
	lastOwner string
	// nodesSpeakTheOldEnvelope makes /v1/k8s/nodes answer the pre-typed
	// {status,msg,data} shape — an un-upgraded Visor, which is the deploy skew
	// this endpoint has actually been in.
	nodesSpeakTheOldEnvelope bool
	// machinesByOwner is the per-tenant REGISTRY inventory (source=registry).
	machinesByOwner map[string][]map[string]any
	// liveByOwner is the per-tenant LIVE house-account inventory (source=live) —
	// the other half of the union Visor answers under /v1/machines.
	liveByOwner map[string][]map[string]any
	// nodesByOwner is the per-tenant DOKS worker NODES list (/v1/k8s/nodes →
	// visor's TYPED ListNodes op) — the THIRD machine source managedMachines unions.
	nodesByOwner map[string][]map[string]any
	poolsByOwner map[string][]map[string]any
}

// envelope200 answers the way one of Visor's UNTYPED controller routes does:
// the payload wrapped in {status,msg,data}.
func envelope200(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "msg": "", "data": data})
}

// op200 answers the way one of Visor's TYPED ops does: the declared Out, with
// nothing wrapped around it. The two spellings sit side by side because Visor's
// surface really does have both, and a fake that spoke only one would let cloud
// read the wrong wire and still pass.
func op200(w http.ResponseWriter, out any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// nodesOut renders visor's controllers.Nodes: the key is ALWAYS present, so an
// org with none gets [] rather than null — the property cloud reads to tell an
// empty fleet from an upstream that does not serve the op.
func nodesOut(nodes []map[string]any) map[string]any {
	if nodes == nil {
		nodes = []map[string]any{}
	}
	return map[string]any{"nodes": nodes}
}

// union is what Visor's one collection answers: registry rows first (they win a
// collision), then any live row the registry does not already name.
func (f *fakeVisor) union(owner string) []map[string]any {
	var out []map[string]any
	seen := map[string]bool{}
	for _, m := range f.machinesByOwner[owner] {
		c := map[string]any{"source": "registry"}
		maps.Copy(c, m)
		out = append(out, c)
		seen[owner+"/"+m["name"].(string)] = true
	}
	for _, m := range f.liveByOwner[owner] {
		if seen[owner+"/"+m["name"].(string)] {
			continue
		}
		c := map[string]any{"source": "live"}
		maps.Copy(c, m)
		out = append(out, c)
	}
	return out
}

func (f *fakeVisor) launch(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	quote := map[string]any{"size": body["size"], "region": body["region"], "priceHourly": 1.57, "currency": "usd"}
	if dry, _ := body["dryRun"].(bool); dry {
		envelope200(w, quote)
		return
	}
	machine := map[string]any{
		"owner": f.lastOwner, "name": body["name"], "id": "drop-123",
		"size": body["size"], "region": body["region"], "state": "provisioning",
	}
	envelope200(w, map[string]any{"machine": machine, "quote": quote})
}

func (f *fakeVisor) server(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	// ONE machines collection, exactly as Visor now serves it: the org's OWN
	// registry rows and the house-account live rows in one answer, each tagged
	// with the source it came from, deduped by (owner, name) with the registry
	// winning. The fake unions because the SERVER unions — a fake that still
	// answered two addresses would let cloud pass a test no real Visor could.
	mux.HandleFunc("/v1/machines", func(w http.ResponseWriter, r *http.Request) {
		owner := r.URL.Query().Get("owner")
		f.lastOwner = owner
		if r.Method == http.MethodPost {
			f.launch(w, r)
			return
		}
		envelope200(w, f.union(owner))
	})
	// One machine, named by its owner and its name.
	mux.HandleFunc("/v1/machines/{owner}/{name}", func(w http.ResponseWriter, r *http.Request) {
		owner, name := r.PathValue("owner"), r.PathValue("name")
		f.lastOwner = owner
		if r.Method == http.MethodDelete {
			envelope200(w, true)
			return
		}
		for _, m := range f.union(owner) {
			if m["name"] == name {
				envelope200(w, m)
				return
			}
		}
		envelope200(w, map[string]any{}) // not found -> empty machine
	})
	mux.HandleFunc("/v1/pools", func(w http.ResponseWriter, r *http.Request) {
		f.lastOwner = r.URL.Query().Get("owner")
		envelope200(w, f.poolsByOwner[f.lastOwner])
	})
	mux.HandleFunc("/v1/k8s/nodes", func(w http.ResponseWriter, r *http.Request) {
		owner := r.URL.Query().Get("owner")
		f.lastOwner = owner
		if f.nodesSpeakTheOldEnvelope {
			envelope200(w, f.nodesByOwner[owner])
			return
		}
		op200(w, nodesOut(f.nodesByOwner[owner]))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// mountApp mounts the visor surface against the fake upstream.
func mountApp(t *testing.T, f *fakeVisor) *zip.App {
	t.Helper()
	return mountAt(t, f.server(t).URL)
}

// mountAt is mountApp against any upstream, for a test whose subject is the
// REQUEST cloud sends rather than the answer it gets back.
func mountAt(t *testing.T, upstream string) *zip.App {
	t.Helper()
	if os.Getenv("CLOUD_DATA_DIR") == "" {
		t.Setenv("CLOUD_DATA_DIR", t.TempDir())
	}
	t.Setenv("COMPUTE_URL", upstream)
	t.Setenv("COMPUTE_CLIENT_ID", "")     // force bearer-forward path (fake ignores auth)
	t.Setenv("COMPUTE_CLIENT_SECRET", "") //
	app := zip.New(zip.Config{Logger: luxlog.New("test")})
	// The one provider of Serve's pipeline these routes depend on: a typed op reads
	// its tenant and its request off the context, and Bridge is what puts them
	// there. Without it every typed route answers 403, exactly as it would in
	// production if the middleware were missing.
	app.Use(cloud.Bridge())
	if err := Use(app, cloud.Deps{}); err != nil {
		t.Fatalf("Use:  %v", err)
	}
	return app
}

func do(t *testing.T, app *zip.App, method, path, org string, body any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if org != "" {
		req.Header.Set("X-Org-Id", org)
		// A validated principal: principal.Org requires a non-empty X-User-Id,
		// which the gateway sets ONLY from a verified credential. The test app has
		// no sanitizer, so inject it directly (empty org → no user → the 401 path).
		req.Header.Set("X-User-Id", "u-"+org)
	}
	resp, err := app.Test(req, zip.TestConfig{Timeout: 30 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("Test %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestMachinesListTenantScopedAndShape(t *testing.T) {
	f := &fakeVisor{machinesByOwner: map[string][]map[string]any{
		"acme": {{
			"owner": "acme", "name": "web-1", "id": "drop-1", "displayName": "Web 1",
			"size": "s-2vcpu-4gb", "region": "sfo3", "state": "running", "publicIp": "1.2.3.4",
			"cpuSize": "2",
		}},
		// "other" has no machines.
	}}
	app := mountApp(t, f)

	// No validated principal → 401, and the request never reaches Visor.
	if code, _ := do(t, app, http.MethodGet, "/v1/compute/machines", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("no-org list want 401, got %d", code)
	}

	// acme sees its machine, mapped to the console shape.
	code, body := do(t, app, http.MethodGet, "/v1/compute/machines", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("list want 200, got %d (%s)", code, body)
	}
	if f.lastOwner != "acme" {
		t.Fatalf("cloud must forward owner=acme (the validated org), got %q", f.lastOwner)
	}
	var listed struct {
		Machines []machineView `json:"machines"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("shape: %v (%s)", err, body)
	}
	if len(listed.Machines) != 1 {
		t.Fatalf("acme want 1 machine, got %d", len(listed.Machines))
	}
	m := listed.Machines[0]
	if m.ID != "web-1" || m.Name != "Web 1" || m.Region != "sfo3" || m.Type != "s-2vcpu-4gb" ||
		m.Status != "running" || m.PublicIp != "1.2.3.4" || m.Vcpu == nil || *m.Vcpu != 2 {
		t.Fatalf("machine view mismatch: %+v", m)
	}

	// Cross-tenant isolation: "other" gets an honest empty list, and Visor was
	// scoped to owner=other (never acme's data).
	code, body = do(t, app, http.MethodGet, "/v1/compute/machines", "other", nil)
	_ = json.Unmarshal(body, &listed)
	if code != http.StatusOK || len(listed.Machines) != 0 {
		t.Fatalf("other must see zero machines, got %d %+v", code, listed.Machines)
	}
	if f.lastOwner != "other" {
		t.Fatalf("cloud must forward owner=other, got %q", f.lastOwner)
	}
}

// TestMachinesMergeLiveDOAndRegistry proves listMachines unions Visor's registry
// (source=registry) with the LIVE house-account list (source=live): a
// droplet present ONLY in the live list surfaces (the bug this fixes), a machine
// in BOTH is deduped (by id AND by name — even when the registry row has no
// provider id yet), and the REGISTRY entry wins the collision so its enrichment
// (displayName) is preserved.
func TestMachinesMergeLiveDOAndRegistry(t *testing.T) {
	f := &fakeVisor{
		// Registry (DB-backed, enriched/masked): web-1 has a provider id; api-1 is a
		// fresh record with no provider id yet (id assigned only after sync).
		machinesByOwner: map[string][]map[string]any{
			"acme": {
				{"owner": "acme", "name": "web-1", "id": "drop-1", "displayName": "Web 1",
					"provider": "DigitalOcean", "size": "s-2vcpu-4gb", "region": "sfo3", "state": "running"},
				{"owner": "acme", "name": "api-1", "displayName": "API 1",
					"provider": "DigitalOcean", "size": "s-1vcpu-1gb", "region": "sfo3", "state": "running"},
			},
		},
		// Live DO reseller list: web-1 again (same droplet id, raw — no displayName),
		// api-1 again (same name, now WITH a droplet id), and do-only which was
		// provisioned but never landed in the registry.
		liveByOwner: map[string][]map[string]any{
			"acme": {
				{"owner": "acme", "name": "web-1", "id": "drop-1",
					"provider": "DigitalOcean", "size": "s-2vcpu-4gb", "region": "sfo3", "state": "running"},
				{"owner": "acme", "name": "api-1", "id": "drop-3",
					"provider": "DigitalOcean", "size": "s-1vcpu-1gb", "region": "sfo3", "state": "running"},
				{"owner": "acme", "name": "do-only", "id": "drop-2",
					"provider": "DigitalOcean", "size": "s-4vcpu-8gb", "region": "nyc3", "state": "running"},
			},
		},
	}
	app := mountApp(t, f)

	code, body := do(t, app, http.MethodGet, "/v1/compute/machines", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("list want 200, got %d (%s)", code, body)
	}
	var listed struct {
		Machines []machineView `json:"machines"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("shape: %v (%s)", err, body)
	}

	byID := map[string]machineView{}
	for _, m := range listed.Machines {
		byID[m.ID] = m
	}
	// Expected deduped union: 3 machines, not 5. web-1 (deduped by id), api-1
	// (deduped by name — the registry row had no id), and the live-only do-only.
	// The two "won" rows keep the REGISTRY displayName; do-only keeps its live name.
	want := []struct{ id, name, region, typ string }{
		{"web-1", "Web 1", "sfo3", "s-2vcpu-4gb"},
		{"api-1", "API 1", "sfo3", "s-1vcpu-1gb"},
		{"do-only", "do-only", "nyc3", "s-4vcpu-8gb"},
	}
	if len(listed.Machines) != len(want) {
		t.Fatalf("registry+live union want %d deduped machines, got %d: %+v", len(want), len(listed.Machines), listed.Machines)
	}
	for _, w := range want {
		m, ok := byID[w.id]
		if !ok {
			t.Fatalf("machine %q missing from merged list: %+v", w.id, listed.Machines)
		}
		if m.Name != w.name || m.Region != w.region || m.Type != w.typ || m.Provider != "DigitalOcean" || m.Status != "running" {
			t.Fatalf("machine %q view mismatch: got %+v want name=%q region=%q type=%q", w.id, m, w.name, w.region, w.typ)
		}
	}
}

// TestMachinesMergeDOKSNodes proves the THIRD source: listMachines unions DOKS
// worker NODES (/v1/k8s/nodes) with the live droplet list so a cluster's
// nodes appear on the fleet — while a DOKS node whose droplet is ALSO in the live
// list is deduped by droplet id (never listed twice). This is the visor backport's
// payoff: cluster NODES show, not just standalone droplets.
func TestMachinesMergeDOKSNodes(t *testing.T) {
	f := &fakeVisor{
		// Live DO reseller list: one standalone droplet, plus a DOKS worker droplet
		// (drop-node-1) that DO also surfaced under the org tag — so its droplet id
		// appears in BOTH the live list and the k8s-nodes list.
		liveByOwner: map[string][]map[string]any{
			"acme": {
				{"owner": "acme", "name": "standalone-1", "id": "drop-1",
					"provider": "DigitalOcean", "size": "s-2vcpu-4gb", "region": "sfo3", "state": "running"},
				{"owner": "acme", "name": "prod-default-aaa", "id": "drop-node-1",
					"provider": "DigitalOcean", "size": "s-4vcpu-8gb", "region": "sfo3", "state": "running"},
			},
		},
		// DOKS nodes: drop-node-1 again but under a DIFFERENT name ("node-alias") so
		// only DROPLET-ID dedup can collapse it (name dedup could not) — this pins
		// that a node whose droplet is already listed dedupes BY ID. drop-node-2
		// lives ONLY in the cluster (never a standalone droplet) and must surface.
		nodesByOwner: map[string][]map[string]any{
			"acme": {
				{"owner": "acme", "name": "node-alias", "id": "drop-node-1",
					"provider": "DigitalOcean", "size": "s-4vcpu-8gb", "region": "sfo3", "state": "running", "tag": "doks-cluster:prod"},
				{"owner": "acme", "name": "prod-default-bbb", "id": "drop-node-2",
					"provider": "DigitalOcean", "size": "s-4vcpu-8gb", "region": "sfo3", "state": "running", "tag": "doks-cluster:prod"},
			},
		},
	}
	app := mountApp(t, f)

	code, body := do(t, app, http.MethodGet, "/v1/compute/machines", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("list want 200, got %d (%s)", code, body)
	}
	var listed struct {
		Machines []machineView `json:"machines"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("shape: %v (%s)", err, body)
	}

	// machineView.ID is the machine NAME (see TestMachinesMergeLiveDOAndRegistry).
	byName := map[string]machineView{}
	for _, m := range listed.Machines {
		byName[m.ID] = m
	}
	// Deduped union: 3 machines, not 4. standalone-1, the shared droplet drop-node-1
	// (deduped BY ID — the "node-alias" row collapses into the live "prod-default-aaa"
	// which wins as the earlier source), and the DOKS-only node prod-default-bbb.
	if len(listed.Machines) != 3 {
		t.Fatalf("live+DOKS union want 3 deduped machines, got %d: %+v", len(listed.Machines), listed.Machines)
	}
	if _, ok := byName["standalone-1"]; !ok {
		t.Errorf("standalone droplet missing from merged list: %+v", listed.Machines)
	}
	if _, ok := byName["node-alias"]; ok {
		t.Errorf("node-alias must NOT appear — its droplet drop-node-1 is already live; dedup must be BY ID: %+v", listed.Machines)
	}
	shared, ok := byName["prod-default-aaa"]
	if !ok {
		t.Errorf("shared droplet prod-default-aaa missing (live row must win the id collision): %+v", listed.Machines)
	} else if shared.Provider != "DigitalOcean" || shared.Region != "sfo3" {
		t.Errorf("shared node view mismatch: got %+v", shared)
	}
	nodeOnly, ok := byName["prod-default-bbb"]
	if !ok {
		t.Fatalf("DOKS-only node prod-default-bbb missing — the cluster node must surface on the fleet: %+v", listed.Machines)
	}
	if nodeOnly.Provider != "DigitalOcean" || nodeOnly.Status != "running" || nodeOnly.Type != "s-4vcpu-8gb" {
		t.Errorf("DOKS-only node view mismatch: got %+v want provider=DigitalOcean status=running type=s-4vcpu-8gb", nodeOnly)
	}
}

// TestMachinesDropDOKSNodesOnSkew is the fleet fold's half of the deploy-skew
// case: a Visor still answering the pre-typed envelope for /v1/k8s/nodes must
// cost the fleet its DOKS source and NOTHING else.
//
// The fold's rule is that each source fails independently — a blip in one never
// hides the others — and that has to survive the wire change. What must NOT
// happen is the middle outcome: reading the old envelope as a valid answer of
// zero nodes, which would look identical to a healthy org that owns no clusters.
func TestMachinesDropDOKSNodesOnSkew(t *testing.T) {
	f := &fakeVisor{
		nodesSpeakTheOldEnvelope: true,
		liveByOwner: map[string][]map[string]any{
			"acme": {{"owner": "acme", "name": "standalone-1", "id": "drop-1",
				"provider": "DigitalOcean", "size": "s-2vcpu-4gb", "region": "sfo3", "state": "running"}},
		},
		nodesByOwner: map[string][]map[string]any{
			"acme": {{"owner": "acme", "name": "prod-default-bbb", "id": "drop-node-2",
				"provider": "DigitalOcean", "size": "s-4vcpu-8gb", "region": "sfo3", "state": "running"}},
		},
	}
	app := mountApp(t, f)

	code, body := do(t, app, http.MethodGet, "/v1/compute/machines", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("a degraded source must not fail the whole list: got %d (%s)", code, body)
	}
	var listed struct {
		Machines []machineView `json:"machines"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("shape: %v (%s)", err, body)
	}
	byName := map[string]machineView{}
	for _, m := range listed.Machines {
		byName[m.ID] = m
	}
	if _, ok := byName["standalone-1"]; !ok {
		t.Errorf("the live source must survive a degraded k8s source: %+v", listed.Machines)
	}
	if _, ok := byName["prod-default-bbb"]; ok {
		t.Errorf("a node read off an envelope cloud cannot decode must not be surfaced: %+v", listed.Machines)
	}
}

func TestGPUsDerivedFromMachines(t *testing.T) {
	f := &fakeVisor{machinesByOwner: map[string][]map[string]any{
		"acme": {
			{"owner": "acme", "name": "gpu-node", "size": "gpu-h100x8-640gb", "region": "sfo3", "state": "running"},
			{"owner": "acme", "name": "cpu-node", "size": "s-4vcpu-8gb", "region": "sfo3", "state": "running"},
		},
	}}
	app := mountApp(t, f)

	code, body := do(t, app, http.MethodGet, "/v1/compute/gpus", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("gpus want 200, got %d (%s)", code, body)
	}
	var out struct {
		Gpus []gpuView `json:"gpus"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("shape: %v", err)
	}
	// gpu-h100x8 → 8 real H100 accelerators; the CPU node contributes none.
	if len(out.Gpus) != 8 {
		t.Fatalf("want 8 derived GPUs, got %d", len(out.Gpus))
	}
	for _, g := range out.Gpus {
		if g.Model != "H100" || g.Machine != "gpu-node" || g.Status != "running" {
			t.Fatalf("gpu row mismatch: %+v", g)
		}
	}

	// Alerts is an honest empty (Visor has no alert inventory), still tenant-gated.
	if code, _ := do(t, app, http.MethodGet, "/v1/compute/gpus/alerts", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("no-org alerts want 401, got %d", code)
	}
	code, body = do(t, app, http.MethodGet, "/v1/compute/gpus/alerts", "acme", nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"alerts":[]`)) {
		t.Fatalf("alerts want 200 [], got %d %s", code, body)
	}
}

func TestClustersFromNodePools(t *testing.T) {
	f := &fakeVisor{poolsByOwner: map[string][]map[string]any{
		"acme": {
			{"owner": "acme", "name": "pool-a", "clusterId": "k8s-1", "poolId": "p1", "size": "s-4vcpu-8gb", "count": 3, "state": "Active"},
			{"owner": "acme", "name": "pool-b", "clusterId": "k8s-1", "poolId": "p2", "size": "gpu-l40sx1-48gb", "count": 2, "state": "Active"},
		},
	}}
	app := mountApp(t, f)

	code, body := do(t, app, http.MethodGet, "/v1/compute/clusters", "acme", nil)
	if code != http.StatusOK {
		t.Fatalf("clusters want 200, got %d (%s)", code, body)
	}
	var out struct {
		Clusters []clusterView `json:"clusters"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("shape: %v", err)
	}
	if len(out.Clusters) != 1 {
		t.Fatalf("two pools of one clusterId → 1 cluster, got %d", len(out.Clusters))
	}
	cl := out.Clusters[0]
	if cl.DoksClusterID != "k8s-1" || cl.NodeCount != 5 || len(cl.NodePools) != 2 {
		t.Fatalf("cluster projection mismatch: %+v", cl)
	}
}

func TestLaunchQuoteAndRealAndDelete(t *testing.T) {
	f := &fakeVisor{machinesByOwner: map[string][]map[string]any{}}
	app := mountApp(t, f)

	// dryRun returns the quote verbatim (no machine created).
	code, body := do(t, app, http.MethodPost, "/v1/compute/machines", "acme",
		map[string]any{"size": "gpu-l40sx1-48gb", "region": "sfo3", "name": "q", "dryRun": true})
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"priceHourly"`)) {
		t.Fatalf("dryRun want 200 quote, got %d %s", code, body)
	}

	// A real launch returns the launched machine as a clean view.
	code, body = do(t, app, http.MethodPost, "/v1/compute/machines", "acme",
		map[string]any{"size": "gpu-l40sx1-48gb", "region": "sfo3", "name": "gpu-1"})
	if code != http.StatusCreated {
		t.Fatalf("launch want 201, got %d %s", code, body)
	}
	var mv machineView
	_ = json.Unmarshal(body, &mv)
	if mv.Name != "gpu-1" || mv.Status != "provisioning" || mv.GPU != "L40S" {
		t.Fatalf("launched machine view mismatch: %+v", mv)
	}

	// size is required.
	if code, _ := do(t, app, http.MethodPost, "/v1/compute/machines", "acme", map[string]any{"region": "sfo3"}); code != http.StatusBadRequest {
		t.Fatalf("launch without size want 400, got %d", code)
	}

	// delete is tenant-gated and returns 204.
	if code, _ := do(t, app, http.MethodDelete, "/v1/compute/machines/gpu-1", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("no-org delete want 401, got %d", code)
	}
	if code, _ := do(t, app, http.MethodDelete, "/v1/compute/machines/gpu-1", "acme", nil); code != http.StatusNoContent {
		t.Fatalf("delete want 204, got %d", code)
	}
}

func TestGPUSpecOf(t *testing.T) {
	cases := []struct {
		slug    string
		model   string
		perNode int
		ok      bool
	}{
		{"gpu-h100x8-640gb", "H100", 8, true},
		{"gpu-l40sx1-48gb", "L40S", 1, true},
		{"gpu-rtx4000x1-20gb", "RTX 4000", 1, true},
		{"s-4vcpu-8gb", "", 0, false},
		{"", "", 0, false},
	}
	for _, tc := range cases {
		spec, ok := gpuSpecOf(tc.slug)
		if ok != tc.ok || spec.model != tc.model || spec.perNode != tc.perNode {
			t.Fatalf("gpuSpecOf(%q) = %+v,%v want %s,%d,%v", tc.slug, spec, ok, tc.model, tc.perNode, tc.ok)
		}
	}
}

// A rename moves three things — the address, the QUERY it is scoped by, and the
// BODY it carries — and each half fails quietly on its own: an address that
// lands with the old query is not refused, it answers for whatever scope the
// server falls back to. The three pool writes moved all three at once and
// nothing drove them, so this asserts what ARRIVES upstream rather than what
// cloud believes it sent.
func TestPoolWritesReachTheNounAddresses(t *testing.T) {
	type call struct{ method, path, query, body string }
	var got []call
	mux := http.NewServeMux()
	record := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = append(got, call{r.Method, r.URL.Path, r.URL.RawQuery, string(b)})
		envelope200(w, map[string]any{"name": "gpu", "poolId": "p-1", "count": 4})
	}
	mux.HandleFunc("/v1/pools", record)
	mux.HandleFunc("/v1/pools/{owner}/{name}", record)
	mux.HandleFunc("/v1/pools/{owner}/{name}/size", record)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	app := mountAt(t, srv.URL)
	do(t, app, http.MethodPost, "/v1/compute/clusters/c-1/pools", "acme",
		map[string]any{"provider": "digitalocean", "name": "gpu", "size": "s-4vcpu-8gb", "count": 2})
	do(t, app, http.MethodPost, "/v1/compute/clusters/c-1/pools/gpu/scale", "acme",
		map[string]any{"provider": "digitalocean", "count": 4})
	do(t, app, http.MethodDelete, "/v1/compute/clusters/c-1/pools/gpu", "acme", nil)

	want := []call{
		// The collection is scoped by a query, because a collection is scoped.
		{http.MethodPost, "/v1/pools", "clusterId=c-1&owner=acme&provider=digitalocean", ""},
		// An item is NAMED, so the tenant is in the address and the only query
		// left is the value being set.
		{http.MethodPut, "/v1/pools/acme/gpu/size", "count=4", ""},
		{http.MethodDelete, "/v1/pools/acme/gpu", "", ""},
	}
	if len(got) != len(want) {
		t.Fatalf("upstream saw %d calls, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		if got[i].method != w.method || got[i].path != w.path {
			t.Errorf("call %d: %s %s, want %s %s", i, got[i].method, got[i].path, w.method, w.path)
		}
		if got[i].query != w.query {
			t.Errorf("call %d query: %q, want %q", i, got[i].query, w.query)
		}
	}
}

// TestVisorErrorEnvelopeNotFoundMapsTo404 guards against hanzo-inc/cloud#1443:
// Visor reports missing machines inside an HTTP 200 error envelope
// ({"status":"error","msg":"no machine evo in hanzo"}). GET /v1/compute/machines/:id
// must surface 404 not_found JSON rather than 502 bad_gateway, while real upstream
// errors still map to 502.
func TestVisorErrorEnvelopeNotFoundMapsTo404(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/machines/{owner}/{name}", func(w http.ResponseWriter, r *http.Request) {
		owner, name := r.PathValue("owner"), r.PathValue("name")
		w.Header().Set("Content-Type", "application/json")
		switch name {
		case "evo", "evo.local":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "error",
				"msg":    "no machine " + name + " in " + owner,
			})
		case "missing":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "error",
				"msg":    "machine not found",
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "error",
				"msg":    "upstream database timeout",
			})
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	app := mountAt(t, srv.URL)

	for _, id := range []string{"evo", "evo.local", "missing"} {
		code, body := do(t, app, http.MethodGet, "/v1/compute/machines/"+id, "hanzo", nil)
		if code != http.StatusNotFound {
			t.Errorf("GET /v1/compute/machines/%s = %d (%s), want 404", id, code, body)
		}
	}

	code, body := do(t, app, http.MethodGet, "/v1/compute/machines/broken", "hanzo", nil)
	if code != http.StatusBadGateway {
		t.Errorf("GET /v1/compute/machines/broken = %d (%s), want 502", code, body)
	}
}
