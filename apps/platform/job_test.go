package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"hanzo.ai/cloud/k8s"

	"hanzo.ai/cloud/sdk"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"lux.network/log"
)

func jobService(t *testing.T) *cloud.Service[state] {
	t.Helper()
	t.Setenv(runnerRuntimeEnv, "")
	t.Setenv(legacyRunnerRuntimeEnv, "")
	return runnerService(t, microVMRuntime)
}

// runnerService is a platform on the LAN cluster's three machines (lanNodes)
// that installs these runtime classes, with a store for runner usage.
func runnerService(t *testing.T, classes ...string) *cloud.Service[state] {
	t.Helper()
	return clusterService(t, classes, lanNodes()...)
}

// clusterService is a platform whose cluster holds objs and installs these
// runtime classes, with a store for runner usage and live platform settings.
func clusterService(t *testing.T, classes []string, objs ...runtime.Object) *cloud.Service[state] {
	t.Helper()
	t.Setenv(runnerImageEnv, "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	was := forgeHost
	forgeHost = "git.hanzo.ai"
	t.Cleanup(func() { forgeHost = was })
	for _, c := range classes {
		objs = append(objs, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "node.k8s.io/v1", "kind": "RuntimeClass",
			"metadata": map[string]any{"name": c}, "handler": c,
		}})
	}
	store := newTestStore(t)
	// Configure the test cluster's runner namespace via live admin.hanzo.ai
	// platform settings in SQL (zero env vars). RunnerPairs defaults to
	// defaultForgeRunnerPairs automatically.
	seedPlatformSettings(t, store, PlatformSettings{RunnerNamespace: "hanzo"})
	return &cloud.Service[state]{Log: log.New("test"), Brand: "hanzo", State: state{k8s: fakeK8sRaw(objs...), store: store, credential: sealed}}
}

func seedPlatformSettings(t *testing.T, store *Store, cfg PlatformSettings) {
	t.Helper()
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal platform settings: %v", err)
	}
	if err := store.PutPlatformSettings(context.Background(), PlatformSettingsRecord{
		Config:    string(raw),
		UpdatedBy: "test-admin",
		UpdatedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed platform settings: %v", err)
	}
}

// sealed is KMS with one org's runner credential in it, and every other org's missing: an org that
// nobody minted one for has none.
func sealed(_ context.Context, ref string) ([]byte, error) {
	if ref == runnerCredentialRef("hanzo") {
		return []byte("hanzo-runner-credential"), nil
	}
	return nil, errors.New("not found")
}

// testNode is a Ready node with this much allocatable CPU and memory, 400Gi of
// disk, and these labels beside its arch and the microVM runtime's.
func testNode(name, arch, cpu, mem string, labels map[string]any, taints ...map[string]any) *unstructured.Unstructured {
	l := map[string]any{"kubernetes.io/arch": arch, "kubernetes.io/hostname": name, microVMNodeLabel: "true", ciPool: "true"}
	maps.Copy(l, labels)
	var ts []any
	for _, t := range taints {
		ts = append(ts, t)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{"name": name, "labels": l},
		"spec":     map[string]any{"taints": ts},
		"status": map[string]any{
			"allocatable": map[string]any{"cpu": cpu, "memory": mem, "ephemeral-storage": "400Gi"},
			"conditions":  []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}}
}

// lanNodes is the LAN cluster as it is: dgx (arm64, no GPU label and no GPU
// device plugin), evo (amd64, labelled for its AMD GPU, no taint) and van
// (amd64, its disk under pressure).
func lanNodes() []runtime.Object {
	return []runtime.Object{
		testNode("dgx", "arm64", "20", "117.7Gi", nil),
		testNode("evo", "amd64", "29", "98Gi", map[string]any{gpuLabel: "amd"}),
		testNode("van", "amd64", "56", "64Gi", map[string]any{k8s.DiskLabel: k8s.DiskPressure}),
	}
}

// runnerQuota is a ResourceQuota in namespace hanzo counting every runner
// priority, scoped as universe's runner-quota.yaml declares it, holding hard.
func runnerQuota(hard map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ResourceQuota",
		"metadata": map[string]any{"name": "hanzo-ci-quota", "namespace": "hanzo"},
		"spec": map[string]any{"hard": hard, "scopeSelector": map[string]any{"matchExpressions": []any{
			map[string]any{"scopeName": "PriorityClass", "operator": "In", "values": []any{"hanzo-ci", "hanzo-besteffort", "hanzo-deploy"}},
		}}},
	}}
}

// ciOnly is q scoped to the forge and GitHub priorities alone, so a deploy
// runner is counted against it without being covered by it.
func ciOnly(q *unstructured.Unstructured) *unstructured.Unstructured {
	exprs, _, _ := unstructured.NestedSlice(q.Object, "spec", "scopeSelector", "matchExpressions")
	exprs[0].(map[string]any)["values"] = []any{"hanzo-ci", "hanzo-besteffort"}
	_ = unstructured.SetNestedSlice(q.Object, exprs, "spec", "scopeSelector", "matchExpressions")
	return q
}

// liveQuota is hanzo-ci-quota with the memory hanzo-inc/universe declares
// (requests.memory 192Gi, limits.memory 512Gi) and six pods and 24 cores of
// requests, so the shares bind on pods and cores before memory.
func liveQuota() *unstructured.Unstructured {
	return runnerQuota(map[string]any{"pods": "6", "requests.cpu": "24", "requests.memory": "192Gi", "limits.cpu": "128", "limits.memory": "512Gi"})
}

// liveLimits is hanzo-default-limits as hanzo-inc/universe declares it.
func liveLimits() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "LimitRange",
		"metadata": map[string]any{"name": "hanzo-default-limits", "namespace": "hanzo"},
		"spec": map[string]any{"limits": []any{map[string]any{
			"type": "Container", "max": map[string]any{"cpu": "32", "memory": "56Gi"},
		}}},
	}}
}

// kataClass is the microVM RuntimeClass as the LAN cluster declares it: its
// overhead, its node selector and its tolerations.
func kataClass() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "node.k8s.io/v1", "kind": "RuntimeClass", "metadata": map[string]any{"name": microVMRuntime}, "handler": microVMRuntime,
		"overhead": map[string]any{"podFixed": map[string]any{"cpu": "1", "memory": "32Mi"}},
		"scheduling": map[string]any{"nodeSelector": map[string]any{microVMNodeLabel: "true"}, "tolerations": []any{
			map[string]any{"key": "dedicated", "operator": "Equal", "value": "ci-runner", "effect": "NoSchedule"},
		}},
	}}
}

// liveService is a platform on the LAN cluster with its quota, LimitRange and
// microVM runtime as they are declared.
func liveService(t *testing.T) *cloud.Service[state] {
	t.Helper()
	t.Setenv(runnerRuntimeEnv, "")
	return clusterService(t, nil, append(lanNodes(), liveQuota(), liveLimits(), kataClass())...)
}

// quotaService is jobService on a namespace that declares q.
func quotaService(t *testing.T, q *unstructured.Unstructured) *cloud.Service[state] {
	t.Helper()
	t.Setenv(runnerRuntimeEnv, "")
	return clusterService(t, []string{microVMRuntime}, append(lanNodes(), q)...)
}

// A runner needs Kata. A cluster without it gets no Job at all — a Job
// naming a missing class gets no pod and holds a runner slot until its deadline.
func TestARunnerRequiresKata(t *testing.T) {
	t.Setenv(runnerRuntimeEnv, "")
	for _, c := range []struct {
		have []string
		ok   bool
	}{
		{[]string{"kata-clh"}, true},
		{[]string{"gvisor", "visor"}, false},
		{[]string{"microvm"}, false},
		{[]string{"gvisor"}, false},
		{nil, false},
	} {
		s := runnerService(t, c.have...)
		name, err := launch(s, context.Background(), cloud.JobEvent{
			Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 7,
			Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
		})
		if !c.ok {
			if err == nil {
				t.Fatalf("%v: a cluster without kata-clh must refuse the launch, got Job %q", c.have, name)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%v: launch: %v", c.have, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("job not created: %v", err)
		}
		spec := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		if spec["runtimeClassName"] != "kata-clh" {
			t.Fatalf("runtimeClassName %v, want kata-clh", spec["runtimeClassName"])
		}
	}
}

func TestRunnerRuntimeKVMOptInAndFailClosed(t *testing.T) {
	kvmNodes := func() []runtime.Object {
		return []runtime.Object{
			testNode("dgx", "arm64", "20", "117.7Gi", map[string]any{kvmNodeLabel: "true"}),
			testNode("evo", "amd64", "29", "98Gi", map[string]any{kvmNodeLabel: "true", gpuLabel: "amd"}),
		}
	}
	for _, envKey := range []string{legacyRunnerRuntimeEnv, runnerRuntimeEnv} {
		t.Run(envKey+"=kvm allowed when RuntimeClass kvm installed", func(t *testing.T) {
			t.Setenv(runnerRuntimeEnv, "")
			t.Setenv(legacyRunnerRuntimeEnv, "")
			t.Setenv(envKey, kvmRuntime)
			s := clusterService(t, []string{kvmRuntime}, kvmNodes()...)
			name, err := launch(s, context.Background(), cloud.JobEvent{
				Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 77,
				Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
			})
			if err != nil {
				t.Fatalf("launch: %v", err)
			}
			job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get job: %v", err)
			}
			spec := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			if spec["runtimeClassName"] != kvmRuntime {
				t.Fatalf("runtimeClassName = %v, want %s", spec["runtimeClassName"], kvmRuntime)
			}
			sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector")
			if sel[kvmNodeLabel] != "true" {
				t.Fatalf("nodeSelector = %v, want %s=true", sel, kvmNodeLabel)
			}
		})

		t.Run(envKey+"=kvm refused when RuntimeClass kvm missing", func(t *testing.T) {
			t.Setenv(runnerRuntimeEnv, "")
			t.Setenv(legacyRunnerRuntimeEnv, "")
			t.Setenv(envKey, kvmRuntime)
			s := clusterService(t, []string{microVMRuntime}, kvmNodes()...)
			if _, err := launch(s, context.Background(), cloud.JobEvent{
				Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 78,
				Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
			}); err == nil {
				t.Fatal("expected launch refusal when kvm RuntimeClass is absent")
			}
		})

		for _, bad := range []string{"runc", "visor", "gvisor", "unknown"} {
			t.Run(envKey+"="+bad+" refused", func(t *testing.T) {
				t.Setenv(runnerRuntimeEnv, "")
				t.Setenv(legacyRunnerRuntimeEnv, "")
				t.Setenv(envKey, bad)
				s := clusterService(t, []string{microVMRuntime, kvmRuntime, bad}, kvmNodes()...)
				if _, err := launch(s, context.Background(), cloud.JobEvent{
					Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 79,
					Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
				}); err == nil {
					t.Fatalf("expected fail-closed refusal for unsupported %s=%q", envKey, bad)
				}
			})
		}
	}

	t.Run("conflicting CLOUD_RUNNER_RUNTIME_CLASS and RUNNER_RUNTIME refused", func(t *testing.T) {
		t.Setenv(runnerRuntimeEnv, microVMRuntime)
		t.Setenv(legacyRunnerRuntimeEnv, kvmRuntime)
		s := clusterService(t, []string{microVMRuntime, kvmRuntime}, kvmNodes()...)
		if _, err := launch(s, context.Background(), cloud.JobEvent{
			Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 80,
			Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
		}); err == nil {
			t.Fatal("expected refusal when CLOUD_RUNNER_RUNTIME_CLASS and RUNNER_RUNTIME disagree")
		}
	})
}

// A forge job becomes one Job in this namespace: the runner image, the guest
// runtime, the Factory's URL, and the labels the job asked for as host-executor
// labels. The runner holds no registration: it authenticates to the Factory as its
// org's IAM credential, through its broker.
func TestLaunchRendersAForgeRunner(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 42,
		Labels: []string{"hanzo-build-linux-amd64"}, URL: "https://git.hanzo.ai",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	if name != "runner-factory-gui-42" {
		t.Fatalf("name %q", name)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	spec := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if spec["runtimeClassName"] != "kata-clh" {
		t.Fatalf("runtimeClassName %v", spec["runtimeClassName"])
	}
	c := spec["containers"].([]any)[0].(map[string]any)
	if c["image"] != defaultRunnerImage {
		t.Fatalf("image %v, want %v", c["image"], defaultRunnerImage)
	}
	env := map[string]string{}
	for _, e := range c["env"].([]any) {
		m := e.(map[string]any)
		if v, ok := m["value"].(string); ok {
			env[m["name"].(string)] = v
		}
		if m["name"] == "GIT_RUNNER_TOKEN" {
			t.Fatal("a forge runner carries no registration token: it holds its org's credential through its broker")
		}
	}
	if env["GIT_INSTANCE_URL"] != "https://git.hanzo.ai" {
		t.Fatalf("runner env %v", env)
	}
	if env["GIT_RUNNER_LABELS"] != "hanzo-build-linux-amd64:host" {
		t.Fatalf("labels %q", env["GIT_RUNNER_LABELS"])
	}
	if env["GIT_RUNNER_OWNER"] != "hanzoai" {
		t.Fatalf("a forge runner is registered for the owner of the repository, got %q", env["GIT_RUNNER_OWNER"])
	}
	if env["GIT_RUNNER_NAME"] == "" || env["RUNNER_NAME"] != "" || env["GIT_RUNNER_URL"] != "" || env["RUNNER_LABELS"] != "" {
		t.Fatalf("a forge runner is told its name, address and labels as scripts/run.sh reads them, and by no other name: %v", env)
	}
	raw, _ := json.Marshal(job.Object)
	if strings.Contains(string(raw), "hanzo-runner-credential") {
		t.Fatal("the Job object carries the credential in the clear")
	}
	if env["RUNNER_FETCH_TIMEOUT"] != runnerFetchTimeout || env["RUNNER_FETCH_INTERVAL"] != runnerFetchInterval || env["RUNNER_FETCH_INTERVAL_MAX"] != runnerFetchIntervalMax {
		t.Fatalf("a forge runner polls with %q/%q/%q, want %s/%s/%s", env["RUNNER_FETCH_TIMEOUT"], env["RUNNER_FETCH_INTERVAL"], env["RUNNER_FETCH_INTERVAL_MAX"], runnerFetchTimeout, runnerFetchInterval, runnerFetchIntervalMax)
	}
	if env["RUNNER_JITCONFIG"] != "" {
		t.Fatalf("a forge runner carries no JIT configuration")
	}
	if env["GIT_TERMINAL_PROMPT"] != "0" {
		t.Fatalf("GIT_TERMINAL_PROMPT %q, want 0", env["GIT_TERMINAL_PROMPT"])
	}
	if b := job.Object["spec"].(map[string]any)["backoffLimit"]; b != int64(0) {
		t.Fatalf("backoffLimit %v, want 0: a retried runner holds a slot it cannot use", b)
	}
	// Six cloud gates on one node without a disk request: the scheduler saw room,
	// the kubelet evicted them mid-run.
	res := c["resources"].(map[string]any)
	if res["requests"].(map[string]any)["ephemeral-storage"] == nil {
		t.Fatal("no ephemeral-storage request: the runner is best-effort for disk and evicted first")
	}
	if res["limits"].(map[string]any)["ephemeral-storage"] == nil {
		t.Fatal("no ephemeral-storage limit: one runaway job evicts every neighbour")
	}
	// The CPU request is what a job uses, p50 1.12 cores: under it the scheduler
	// packs runners past the node's cores and all starve. Memory is not shared by
	// time: the microVM boots at its limit and holds what its guest touches, so
	// the request is the limit, and the scheduler and the quota charge all of it.
	req, lim := res["requests"].(map[string]any), res["limits"].(map[string]any)
	if cpu := resource.MustParse(req["cpu"].(string)); cpu.MilliValue() < 1500 {
		t.Fatalf("cpu request %s is below what a job uses", req["cpu"])
	}
	if req["memory"] != lim["memory"] || lim["memory"] != "16Gi" {
		t.Fatalf("memory request %v, limit %v: want both the baseline, 16Gi", req["memory"], lim["memory"])
	}
}

// A FACTORY RUNNER IS THE ORG'S, AND ITS JOB CANNOT READ THE CREDENTIAL. The org the job bills to has
// minted a credential for its runners; it is mounted in the pod's broker, a container of its own, and in
// no other. The runner container that runs the steps holds none and reaches the broker over the pod's
// loopback. No ServiceAccount is the runner's identity, and the cluster's own API token stays unmounted.
func TestAForgeRunnerHoldsNoCredentialItsJobCanRead(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 43,
		Labels: []string{"hanzo-build-linux-amd64"}, URL: "https://git.hanzo.ai",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	spec := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if spec["serviceAccountName"] != nil || spec["automountServiceAccountToken"] != false {
		t.Fatalf("the pod runs as %v with the cluster token mounted=%v: it is no ServiceAccount's", spec["serviceAccountName"], spec["automountServiceAccountToken"])
	}
	if _, ok := spec["volumes"].([]any); !ok {
		t.Fatalf("no volume holds the credential: %v", spec["volumes"])
	}
	for _, v := range spec["volumes"].([]any) {
		if v.(map[string]any)["projected"] != nil {
			t.Fatalf("a projected ServiceAccount token is in the pod: %v", v)
		}
	}

	// the broker is a native sidecar that alone mounts the credential
	inits := spec["initContainers"].([]any)
	if len(inits) != 1 {
		t.Fatalf("init containers %v", inits)
	}
	broker := inits[0].(map[string]any)
	if broker["name"] != "broker" || broker["restartPolicy"] != "Always" {
		t.Fatalf("the broker is %v: want a native sidecar", broker["name"])
	}
	if cmd := broker["command"].([]any); cmd[len(cmd)-1] != "broker" {
		t.Fatalf("the broker runs %v", cmd)
	}
	var mounted bool
	for _, m := range broker["volumeMounts"].([]any) {
		m := m.(map[string]any)
		mounted = m["name"] == "iam-credential" && m["mountPath"] == runnerCredentialDir && m["readOnly"] == true
	}
	if !mounted {
		t.Fatalf("the broker does not mount the credential read only: %v", broker["volumeMounts"])
	}
	benv := map[string]string{}
	for _, e := range broker["env"].([]any) {
		m := e.(map[string]any)
		benv[m["name"].(string)] = m["value"].(string)
	}
	if benv["HANZO_RUNNER_JOB"] != "43" || benv["GIT_INSTANCE_URL"] != "https://git.hanzo.ai" || benv["HANZO_IAM_ISSUER"] != iamOrigin() || benv["HANZO_IAM_ASSERTION"] != runnerCredentialDir+"/token" {
		t.Fatalf("the broker is told %v", benv)
	}

	// the runner container, where the steps run, has no mount of the credential and no credential in its environment
	runners := spec["containers"].([]any)
	if len(runners) != 1 || runners[0].(map[string]any)["name"] != "runner" {
		t.Fatalf("containers %v", runners)
	}
	c := runners[0].(map[string]any)
	if c["volumeMounts"] != nil {
		t.Fatalf("the runner mounts %v: only the broker holds the credential", c["volumeMounts"])
	}
	env := map[string]string{}
	for _, e := range c["env"].([]any) {
		m := e.(map[string]any)
		if m["valueFrom"] != nil {
			t.Fatalf("the runner reads %v from a Secret", m["name"])
		}
		env[m["name"].(string)], _ = m["value"].(string)
	}
	if env["HANZO_RUNNER_BROKER"] != brokerAddr || env["GIT_RUNNER_EPHEMERAL"] != "true" {
		t.Fatalf("the runner is told %v", env)
	}
	for k, v := range env {
		if strings.Contains(k, "SECRET") || strings.Contains(k, "ASSERTION") || strings.Contains(k, "TOKEN") || strings.HasPrefix(v, "ey") || strings.Contains(v, "hanzo-runner-credential") {
			t.Fatalf("the runner's environment carries %s=%q", k, v)
		}
	}

	// the credential is a Secret of its own, owned by the Job, that holds the org's credential
	sec, err := s.State.k8s.dyn.Resource(secretsGVR).Namespace("hanzo").Get(context.Background(), registrationSecret(t, s, name), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("no credential Secret: %v", err)
	}
	if got, _, _ := unstructured.NestedString(sec.Object, "stringData", "token"); got != "hanzo-runner-credential" {
		t.Fatalf("the Secret holds %q", got)
	}
	if owners := sec.GetOwnerReferences(); len(owners) != 1 || owners[0].Kind != "Job" || owners[0].Name != name || owners[0].UID != job.GetUID() {
		t.Fatalf("the Secret must be owned by its Job, so it goes when the Job does: %+v", owners)
	}
	if sec.GetName() == name || !strings.HasPrefix(sec.GetName(), name+"-") {
		t.Fatalf("the Secret is named %q: want the Job's name and a random part", sec.GetName())
	}

	// what it bills to is on the Job and its pods
	if ann := job.GetAnnotations(); ann["hanzo.ai/billed-org"] != "hanzo" || ann["hanzo.ai/job"] != "forge/hanzoai/gui/43" {
		t.Fatalf("annotations %v", ann)
	}
	if l := job.Object["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any); l["hanzo.ai/org"] != "hanzo" {
		t.Fatalf("pod labels %v", l)
	}
}

// A FACTORY RUNNER REGISTERS WITH THE FACTORY THE DEPLOYMENT DIALS, whatever the job's caller says: the
// broker presents the org's runner credential to that address, so an address the caller could name is
// a host the credential could be sent to. A job that names another one, or none, makes the same pod.
func TestAForgeRunnerRegistersOnlyWithTheForgeTheDeploymentDials(t *testing.T) {
	for i, url := range []string{"https://evil.example", "https://git.hanzo.ai.evil.example", "http://git.hanzo.ai", "https://evil.example@git.hanzo.ai", ""} {
		s := jobService(t)
		name, err := launch(s, context.Background(), cloud.JobEvent{
			Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: int64(60 + i),
			Labels: []string{"linux-amd64"}, URL: url,
		})
		if err != nil {
			t.Fatalf("%q: launch: %v", url, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%q: job not created: %v", url, err)
		}
		raw, err := json.Marshal(job.Object)
		if err != nil {
			t.Fatal(err)
		}
		if n := strings.Count(string(raw), `"name":"GIT_INSTANCE_URL","value":"https://git.hanzo.ai"`); n != 2 {
			t.Fatalf("%q: the broker and the runner are told the Factory %d times, want 2: %s", url, n, raw)
		}
		if got := strings.Count(string(raw), "GIT_INSTANCE_URL"); got != 2 {
			t.Fatalf("%q: GIT_INSTANCE_URL is set %d times, want 2", url, got)
		}
		if strings.Contains(string(raw), "evil.example") {
			t.Fatalf("%q: the pod names the caller's host: %s", url, raw)
		}
	}

	// With no Factory host to dial there is no address to give, and no Job is made.
	s := jobService(t)
	forgeHost = ""
	if _, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 70,
		Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai",
	}); err == nil {
		t.Fatal("a runner started with no Factory to register with")
	}
	l, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Items) != 0 {
		t.Fatalf("%d Job(s) made with no Factory to register with", len(l.Items))
	}
}

// A FACTORY RUNNER NEEDS ITS ORG'S OWN CREDENTIAL, and with none there is no runner: no platform pool takes
// the job, and no Job or Secret is made. The name it registers under is no function of the job.
func TestAForgeRunnerOfAnOrgWithNoCredentialIsNotStarted(t *testing.T) {
	s := jobService(t)
	seedPlatformSettings(t, s.State.store, PlatformSettings{
		RunnerNamespace: "hanzo",
		RunnerPairs:     append(slices.Clone(defaultForgeRunnerPairs), "acme:acme"),
	})
	ev := cloud.JobEvent{Org: "acme", Provider: "forge", Repo: "acme/app", ID: 50, Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai"}
	if _, err := launch(s, context.Background(), ev); !errors.Is(err, errNoRunnerCredential) {
		t.Fatalf("launch for an org with no credential: %v", err)
	}
	jobs, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 0 {
		t.Fatalf("a Job was made for it: %v %v", jobs, err)
	}
	for _, org := range []string{"", "a/b", "hanzo/../acme", "..", "."} {
		ev.Org = org
		if _, err := launch(s, context.Background(), ev); err == nil {
			t.Fatalf("launch for org %q started a runner", org)
		}
	}
	if jobs, err = s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(context.Background(), metav1.ListOptions{}); err != nil || len(jobs.Items) != 0 {
		t.Fatalf("a Job was made for an org that is no org: %v %v", jobs, err)
	}

	// a repository or owner that is a path's own climb is not a coordinate
	ev.Org = "hanzo"
	for _, repo := range []string{"hanzoai/..", "../gui", "./gui", "hanzoai/."} {
		ev.Repo = repo
		if _, err := launch(s, context.Background(), ev); err == nil || errors.Is(err, errNoRunnerCredential) {
			t.Fatalf("launch for repository %q: %v", repo, err)
		}
	}

	// two runners for the same job register under names no one could have guessed from it
	ev = cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 51, Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai"}
	seen := map[string]bool{}
	for try := range 2 {
		ev.Try = try
		name, err := launch(s, context.Background(), ev)
		if err != nil {
			t.Fatalf("launch: %v", err)
		}
		job, _ := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		for _, e := range podSpec(job.Object)["containers"].([]any)[0].(map[string]any)["env"].([]any) {
			if m := e.(map[string]any); m["name"] == "GIT_RUNNER_NAME" {
				reg := m["value"].(string)
				if !strings.HasPrefix(reg, name+"-") || len(reg) < len(name)+25 || seen[reg] {
					t.Fatalf("the runner registers as %q", reg)
				}
				seen[reg] = true
			}
		}
	}
}

// A GITHUB RUNNER HAS NO FACTORY IDENTITY: it is registered by GitHub's own one-use
// configuration and is handed nothing of IAM's.
func TestAGitHubRunnerHoldsNoIAMIdentity(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "github", Repo: "hanzoai/gui", ID: 44,
		Labels: []string{"linux"}, Token: "jit-config",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	spec := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if spec["serviceAccountName"] != nil || spec["volumes"] != nil {
		t.Fatalf("a GitHub runner runs as %v with volumes %v", spec["serviceAccountName"], spec["volumes"])
	}
	for _, e := range spec["containers"].([]any)[0].(map[string]any)["env"].([]any) {
		if n := e.(map[string]any)["name"].(string); strings.HasPrefix(n, "HANZO_") {
			t.Fatalf("a GitHub runner is told %s", n)
		}
	}
}

// A job that names no architecture runs on either: its selector holds only the
// microVM label, and placement pins it to the node with the most room, off the
// node under disk pressure and off a GPU node it does not need. No class, no
// class taint, no spread.
func TestLaunchPinsAnUnnamedJobToTheRoomiestNode(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 43,
		Labels: []string{"ubuntu-latest"}, URL: "https://git.hanzo.ai", Token: "reg-token",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	tmpl, _, _ := unstructured.NestedMap(job.Object, "spec", "template")
	spec := tmpl["spec"].(map[string]any)
	if sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector"); len(sel) != 1 || sel["hanzo.ai/kata-clh"] != "true" {
		t.Fatalf("nodeSelector %v: a job that names no platform runs on either Kata architecture", spec["nodeSelector"])
	}
	// dgx has the most room left for a job that asks no accelerator: evo has more
	// cores but carries a GPU, van is under disk pressure.
	if got := pinned(spec); got != "dgx" {
		t.Fatalf("pinned to %q, want dgx", got)
	}
	if ann, _, _ := unstructured.NestedStringMap(tmpl, "metadata", "annotations"); ann[archAnnotation] != "arm64" ||
		ann[workloadAnnotation] != "forge/hanzoai/ubuntu-latest" || ann[orgAnnotation] != "hanzo" {
		t.Fatalf("annotations %v: the sampler records the runner under its workload, org and node's arch", ann)
	}
	if _, ok := spec["topologySpreadConstraints"]; ok {
		t.Fatalf("spread %v: placement decides the node", spec["topologySpreadConstraints"])
	}
	if !avoidsPressure(spec) {
		t.Fatalf("affinity %v: a runner lands on a node under disk pressure", spec["affinity"])
	}
	var tolerates []string
	for _, tol := range spec["tolerations"].([]any) {
		tolerates = append(tolerates, tol.(map[string]any)["key"].(string))
	}
	if !slices.Equal(tolerates, []string{"hanzo.ai/no-ci"}) {
		t.Fatalf("tolerations %v: a job that asks no accelerator tolerates the no-ci taint and nothing else", tolerates)
	}
}

// A platform deploy job outranks every other runner and stays below every
// workload: it is placed first when a node frees. A label is the job author's to
// write, so a tenant's deploy label is an ordinary runner's.
func TestADeployJobOutranksTheOtherRunners(t *testing.T) {
	for i, c := range []struct {
		org      string
		labels   []string
		priority string
	}{
		{"admin", []string{"deploy-linux-amd64"}, "hanzo-deploy"},
		{"admin", []string{"Deploy-Linux-AMD64"}, "hanzo-deploy"},
		{"admin", []string{"linux-amd64"}, "hanzo-ci"},
		{"admin", []string{"deployer-linux-amd64"}, "hanzo-ci"},
		{"hanzo", []string{"deploy-linux-amd64"}, "hanzo-ci"},
		{"acme", []string{"deploy-linux-amd64"}, "hanzo-ci"},
	} {
		s := jobService(t)
		name, err := launch(s, context.Background(), cloud.JobEvent{
			Org: c.org, Provider: "github", Repo: "hanzo-inc/app", ID: int64(300 + i),
			Labels: c.labels, Token: "jit",
		})
		if err != nil {
			t.Fatalf("%v: launch: %v", c.labels, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%v: job not created: %v", c.labels, err)
		}
		spec, _, _ := unstructured.NestedMap(job.Object, "spec", "template", "spec")
		if got := spec["priorityClassName"]; got != c.priority {
			t.Errorf("%s %v: priority %v, want %s", c.org, c.labels, got, c.priority)
		}
	}
}

// A runner is sized by what its workload used before, and a workload with no
// history asks the baseline. Its memory is one figure, request and limit — the
// microVM boots at it — the largest peak the workload reached with headroom,
// never below floorMem, and held to the LimitRange's max and the node's room.
func TestALaunchIsSizedByItsWorkload(t *testing.T) {
	ctx := context.Background()
	release, lint, test := []string{"linux-amd64", "release"}, []string{"linux-amd64", "lint"}, []string{"linux-amd64", "test"}
	// A test suite: under a core and 900Mi on most runs, 30Gi on two, the newest
	// run a light one.
	var suite []run
	for i := range 20 {
		r := run{800, 3000, 900 << 20}
		if i == 5 || i == 12 {
			r = run{800, 3000, 30 << 30}
		}
		suite = append(suite, r)
	}
	for i, c := range []struct {
		labels             []string
		runs               []run
		cpu, mem           string
		cpuLimit, memLimit string
	}{
		// A release build, 11-12.5 cores on average, all 32 at its peak, 20-30Gi: the
		// p90 of the mean CPU (12.5 cores) with 25% headroom, a CPU limit four times
		// it held to evo's 29 cores; its memory its largest peak (30Gi) with headroom.
		{release, []run{{12000, 32000, 20 << 30}, {11000, 32000, 22 << 30}, {12500, 32000, 30 << 30}}, "15625m", "38400Mi", "29", "38400Mi"},
		// A lint job, under a core and 900Mi: its CPU request is its use with
		// headroom, its CPU limit the baseline limit, its memory the floor.
		{lint, []run{{800, 3000, 900 << 20}}, "1", "8Gi", "6", "8Gi"},
		// The suite's CPU is what most runs use; its memory its largest peak with
		// headroom, not what the newest run used.
		{test, suite, "1", "38400Mi", "6", "38400Mi"},
		// Nothing recorded: the baseline.
		{[]string{"linux-amd64"}, nil, "1500m", "16Gi", "6", "16Gi"},
		{[]string{"linux-arm64"}, nil, "1500m", "16Gi", "6", "16Gi"},
	} {
		t.Setenv(runnerRuntimeEnv, "")
		s := clusterService(t, []string{microVMRuntime}, append(lanNodes(), liveLimits())...)
		work := workload("forge", "hanzo-inc/cloud", c.labels)
		for j, r := range c.runs {
			if err := s.State.store.recordRun(ctx, record{org: "hanzo", workload: work, arch: "amd64", pod: fmt.Sprint(work, j),
				cpu: r.cpu, cpuPeak: r.peak, mem: r.mem, samples: 40}, recent(j)); err != nil {
				t.Fatal(err)
			}
		}
		name, err := launch(s, ctx, cloud.JobEvent{
			Org: "hanzo", Provider: "forge", Repo: "hanzo-inc/cloud", ID: int64(10 + i),
			Labels: c.labels, URL: "https://git.hanzo.ai", Token: "reg-token",
		})
		if err != nil {
			t.Fatalf("%v: launch: %v", c.labels, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		containers, _, _ := unstructured.NestedSlice(job.Object, "spec", "template", "spec", "containers")
		res := containers[0].(map[string]any)["resources"].(map[string]any)
		req, lim := res["requests"].(map[string]any), res["limits"].(map[string]any)
		if req["cpu"] != c.cpu || req["memory"] != c.mem || lim["cpu"] != c.cpuLimit || lim["memory"] != c.memLimit {
			t.Errorf("%v: %v up to %v, want cpu %s memory %s up to %s / %s", c.labels, req, lim, c.cpu, c.mem, c.cpuLimit, c.memLimit)
		}
		if req["ephemeral-storage"] != "10Gi" || lim["ephemeral-storage"] != "80Gi" {
			t.Errorf("%v: disk %v up to %v, want 10Gi up to 80Gi", c.labels, req["ephemeral-storage"], lim["ephemeral-storage"])
		}
	}
}

// An accelerator part in a Linux label prefers a node with that accelerator; a
// job that asks none keeps off such a node while another has comparable room.
// The microVM is not handed the device, so no runner tolerates the taint a node
// puts on its GPU, and a job no node's accelerator suits still runs on its
// architecture — CUDA on arm64 here, where no node says it has a GPU.
func TestAnAcceleratorJobPrefersItsNode(t *testing.T) {
	for i, c := range []struct {
		labels []string
		node   string
	}{
		{[]string{"cuda-linux-arm64"}, "dgx"},
		{[]string{"cuda-linux-amd64"}, "cuda"},
		{[]string{"gpu-linux-amd64"}, "evo"}, // any GPU: the GPU node with the most room
		{[]string{"rocm-linux-amd64"}, "evo"},
		{[]string{"linux-amd64"}, "evo"},
	} {
		t.Setenv(runnerRuntimeEnv, "")
		s := clusterService(t, []string{microVMRuntime}, append(lanNodes(), testNode("cuda", "amd64", "24", "64Gi", map[string]any{gpuLabel: "nvidia"}))...)
		name, err := launch(s, context.Background(), cloud.JobEvent{
			Org: "hanzo", Provider: "github", Repo: "hanzoai/engine", ID: int64(500 + i), Labels: c.labels, Token: "jit",
		})
		if err != nil {
			t.Fatalf("%v: launch: %v", c.labels, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		spec, _, _ := unstructured.NestedMap(job.Object, "spec", "template", "spec")
		if got := pinned(spec); got != c.node {
			t.Errorf("%v: pinned to %q, want %s", c.labels, got, c.node)
		}
		var keys []string
		for _, tol := range spec["tolerations"].([]any) {
			keys = append(keys, tol.(map[string]any)["key"].(string))
		}
		if !slices.Equal(keys, []string{"hanzo.ai/no-ci"}) {
			t.Errorf("%v: tolerations %v; a runner tolerates the no-ci taint and no GPU taint", c.labels, keys)
		}
	}
}

// A job has one limit, three hours, held in three places: the runner
// (act_runner's default), the forge ([actions] ENDLESS_TASK_TIMEOUT in
// universe's hanzo-git values) and the pod's deadline.
func TestARunnerPodLivesAsLongAsAJobMay(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "forge", Repo: "hanzo-inc/cloud", ID: 9,
		Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	if d := job.Object["spec"].(map[string]any)["activeDeadlineSeconds"]; d != int64(3*60*60) {
		t.Fatalf("activeDeadlineSeconds %v, want 10800: the runner and the forge end a job at three hours", d)
	}
}

// The autoscaler does not take a runner's node from under it: a runner evicted
// mid-job strands its task on the forge for three hours.
func TestTheAutoscalerLeavesARunnerItsNode(t *testing.T) {
	s := jobService(t)
	for _, ev := range []cloud.JobEvent{
		{Org: "hanzo", Provider: "forge", Repo: "hanzo-inc/cloud", ID: 12, Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai", Token: "reg-token"},
		{Org: "hanzo", Provider: "github", Repo: "hanzoai/gui", ID: 13, Labels: []string{"linux-amd64"}, Token: "jit"},
	} {
		name, err := launch(s, context.Background(), ev)
		if err != nil {
			t.Fatalf("launch %s: %v", ev.Provider, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("job not created: %v", err)
		}
		meta := job.Object["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)
		ann, _ := meta["annotations"].(map[string]any)
		if ann["cluster-autoscaler.kubernetes.io/safe-to-evict"] != "false" {
			t.Fatalf("%s runner pod annotations %v: the autoscaler may evict it mid-job", ev.Provider, ann)
		}
		if meta["labels"].(map[string]any)["hanzo.ai/runner"] != ev.Provider {
			t.Fatalf("%s runner pod lost its labels: %v", ev.Provider, meta["labels"])
		}
	}
}

func TestLaunchRendersAGitHubRunner(t *testing.T) {
	s := jobService(t)
	name, err := launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "github", Repo: "hanzoai/gui", ID: 7, Labels: []string{"hanzo-build-linux-amd64"}, Token: "jit",
	})
	if err != nil {
		t.Fatalf("launch: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("job not created: %v", err)
	}
	c := job.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	var names []string
	for _, e := range c["env"].([]any) {
		names = append(names, e.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "RUNNER_JITCONFIG,GIT_TERMINAL_PROMPT,RUNNER_NAME" {
		t.Fatalf("env %v", names)
	}
	if b := job.Object["spec"].(map[string]any)["backoffLimit"]; b != int64(0) {
		t.Fatalf("backoffLimit %v, want 0: a just-in-time registration is single-use", b)
	}
	// The queue loop's second runner for the same job is a second name, the one
	// its registration was minted under.
	name, err = launch(s, context.Background(), cloud.JobEvent{
		Org: "hanzo", Provider: "github", Repo: "hanzoai/gui", ID: 7, Labels: []string{"hanzo-build-linux-amd64"}, Token: "jit", Try: 2,
	})
	if err != nil || name != "runner-github-gui-7-r2" {
		t.Fatalf("try 2: %q, %v; want runner-github-gui-7-r2", name, err)
	}
}

// What a provider sends reaches a Job name and an env value, so every field is
// held to a hostname's alphabet before anything is created.
func TestLaunchRefusesWhatItCannotName(t *testing.T) {
	s := jobService(t)
	good := cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 1, Labels: []string{"ok"}, URL: "https://git.hanzo.ai", Token: "t"}
	for name, mutate := range map[string]func(*cloud.JobEvent){
		"no slash in repo":  func(e *cloud.JobEvent) { e.Repo = "gui" },
		"shell in repo":     func(e *cloud.JobEvent) { e.Repo = "hanzoai/gui;rm" },
		"space in label":    func(e *cloud.JobEvent) { e.Labels = []string{"a b"} },
		"no labels (forge)": func(e *cloud.JobEvent) { e.Labels = nil },
		"unknown provider":  func(e *cloud.JobEvent) { e.Provider = "gitlab" },
		"zero id":           func(e *cloud.JobEvent) { e.ID = 0 },
		"negative try":      func(e *cloud.JobEvent) { e.Try = -1 },
	} {
		ev := good
		mutate(&ev)
		if _, err := launch(s, context.Background(), ev); err == nil {
			t.Errorf("%s: launched", name)
		}
	}
	// A launch it cannot name is refused before it reads the cluster.
	for _, a := range s.State.k8s.dyn.(*dynamicfake.FakeDynamicClient).Actions() {
		if a.GetVerb() == "list" {
			t.Errorf("a refused launch read the cluster: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
}

// A GitHub runner is its just-in-time registration, so a job with none is refused.
func TestLaunchRefusesAGitHubRunnerWithoutItsRegistration(t *testing.T) {
	s := jobService(t)
	ev := cloud.JobEvent{Org: "hanzo", Provider: "github", Repo: "hanzo-inc/app", ID: 1, Labels: []string{"ok"}}
	if _, err := launch(s, context.Background(), ev); err == nil {
		t.Fatal("a GitHub runner with no registration was launched")
	}
}

// A runner is refused once the namespace's quota is full, and a deploy runner is
// held to the quota that holds the other runners, though its scope names only
// hanzo-ci: the class outranks every other runner, and unbounded it was any
// number of microVMs at the namespace's ceiling apiece.
func TestLaunchRefusesOverTheQuota(t *testing.T) {
	s := quotaService(t, ciOnly(runnerQuota(map[string]any{"pods": "4"})))
	ev := cloud.JobEvent{Provider: "github", Repo: "hanzoai/gui", Token: "jit", Labels: []string{"ubuntu-latest"}}
	for i := range 4 {
		ev.ID, ev.Org = int64(100+i), []string{"hanzo", "acme"}[i%2]
		if _, err := launch(s, context.Background(), ev); err != nil {
			t.Fatalf("runner %d of 4 refused early: %v", i+1, err)
		}
	}
	ev.ID, ev.Org = 999, "zoo"
	_, err := launch(s, context.Background(), ev)
	if !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "quota hanzo-ci-quota pods") {
		t.Fatalf("over the quota must refuse with errTooManyRunners naming it, got %v", err)
	}
	if !errors.Is(err, cloud.ErrRunnerCapacity) {
		t.Fatalf("the refusal must be cloud.ErrRunnerCapacity, which receivers answer 202, got %v", err)
	}
	for i, org := range []string{"admin", "acme"} {
		ev.ID, ev.Org, ev.Labels = int64(1000+i), org, []string{"deploy-linux-amd64"}
		if _, err := launch(s, context.Background(), ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "quota hanzo-ci-quota pods") {
			t.Fatalf("%s's deploy runner over the quota: %v, want the quota's refusal", org, err)
		}
	}
}

// While GitHub has a runner waiting, the forge holds at most half the quota —
// one half across every architecture and accelerator — and GitHub may take the
// rest.
//
// A refused forge job stays in the forge's queue and starts on a later tick. A
// refused GitHub job is delivered again only a few times and only while there is
// room, and GitHub fails it after a day. cloud's own train keeps forge jobs
// queued most of the day, so a forge drained first held every slot and no GitHub
// workflow ran at all. Halves held per architecture add up to the whole quota.
func TestTheForgeCannotHoldTheWholeQuota(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	s.State.rivals.wait("github", "", time.Now())
	forge := cloud.JobEvent{Provider: "forge", Org: "hanzo", Repo: "hanzoai/cloud", URL: "https://git.hanzo.ai"}
	for i, labels := range [][]string{{"linux-amd64"}, {"linux-arm64"}, {"ubuntu-latest"}} {
		forge.ID, forge.Labels = int64(100+i), labels
		if _, err := launch(s, ctx, forge); err != nil {
			t.Fatalf("forge runner %d of its 3 (%v) refused early: %v", i+1, labels, err)
		}
	}
	for i, labels := range [][]string{{"linux-arm64"}, {"linux-amd64"}, {"cuda-linux-amd64"}} {
		forge.ID, forge.Labels = int64(200+i), labels
		if _, err := launch(s, ctx, forge); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "the forge would hold more than half of quota hanzo-ci-quota pods") {
			t.Fatalf("a fourth forge runner (%v) past half of 6 pods must be refused, got %v", labels, err)
		}
	}
	// Another org's: hanzo's three forge runners leave it room for one more.
	gh := cloud.JobEvent{Provider: "github", Org: "acme", Repo: "acme/web", Token: "jit", Labels: []string{"ubuntu-latest"}}
	for i := range 3 {
		gh.ID = int64(300 + i)
		if _, err := launch(s, ctx, gh); err != nil {
			t.Fatalf("github runner %d of the 3 the forge left refused: %v", i+1, err)
		}
	}
	gh.ID = 399
	if _, err := launch(s, ctx, gh); !errors.Is(err, errTooManyRunners) {
		t.Fatalf("a seventh runner must be refused, got %v", err)
	}
}

// While another org is in the cluster, no org holds more than half of a quota —
// its pods, requests or limits — across providers: one org's backlog left every
// other org's jobs queued behind it.
func TestNoOrgHoldsHalfTheQuota(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	if _, err := launch(s, ctx, cloud.JobEvent{Provider: "github", Org: "acme", Repo: "acme/web", ID: 1, Token: "jit", Labels: []string{"ubuntu-latest"}}); err != nil {
		t.Fatalf("acme's runner: %v", err)
	}
	ev := cloud.JobEvent{Provider: "github", Org: "hanzo", Repo: "hanzoai/gui", Token: "jit", Labels: []string{"ubuntu-latest"}}
	// Three of the quota's six pods are half.
	for i := range 3 {
		ev.ID = int64(100 + i)
		if i == 2 {
			ev.Provider, ev.URL, ev.Token = "forge", "https://git.hanzo.ai", "reg"
		}
		if _, err := launch(s, ctx, ev); err != nil {
			t.Fatalf("hanzo runner %d of 3 refused: %v", i+1, err)
		}
	}
	ev.ID = 199
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "org hanzo would hold more than half of quota hanzo-ci-quota pods") {
		t.Fatalf("hanzo's fourth runner must be refused for its share, got %v", err)
	}
	ev.ID, ev.Org, ev.Provider, ev.Token = 200, "acme", "github", "jit"
	if _, err := launch(s, ctx, ev); err != nil {
		t.Fatalf("another org's runner was refused behind hanzo's share: %v", err)
	}
}

// The quota, LimitRange and microVM runtime hold six baseline runners — 16Gi
// microVMs, request and limit, the count the quota's pods allow — and the queue
// loop's count of room says six before and none after, naming the quota, as
// admission does. Each runner's pod is made, so once it exists the quota's own
// status charges it, not its Job.
func TestTheLiveQuotaHoldsSixRunners(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	room := func() int {
		t.Helper()
		v, err := s.State.k8s.readCluster(ctx, "hanzo")
		if err != nil {
			t.Fatal(err)
		}
		n, _ := v.room(runnerPolicy(ctx))
		return n
	}
	if got := room(); got != 6 {
		t.Fatalf("room %d before any runner, want 6", got)
	}
	ev := cloud.JobEvent{Provider: "github", Repo: "hanzoai/gui", Token: "jit"}
	var limits amount
	on := map[string]int{}
	for i, labels := range [][]string{{"linux-amd64"}, {"linux-arm64"}, {"ubuntu-latest"}, {"linux-amd64"}, {"linux-arm64"}, {"ubuntu-latest"}} {
		ev.ID, ev.Labels, ev.Org = int64(100+i), labels, []string{"hanzo", "acme"}[i%2]
		name, err := launch(s, ctx, ev)
		if err != nil {
			t.Fatalf("runner %d of 6 (%v) refused: %v", i+1, labels, err)
		}
		job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		r := readRunner(job)
		if r.shape != (shape{amount{1500, 16 * gi, 10 * gi}, amount{6000, 16 * gi, 80 * gi}}) {
			t.Fatalf("runner %d: %+v, want the baseline", i+1, r.shape)
		}
		limits = limits.add(r.shape.lim).add(amount{1000, 32 * mi, 0})
		on[r.node]++
		bind(t, s, name, r.node)
	}
	if limits.cpu > 128000 || limits.mem > 512*gi {
		t.Fatalf("six runners' limits %+v are over the quota's", limits)
	}
	// dgx takes four, evo two: evo carries a GPU these jobs do not ask for. Each
	// holds its runners' whole microVMs in its room: 65664Mi of dgx's 96424Mi.
	if on["evo"] != 2 || on["dgx"] != 4 {
		t.Fatalf("runners on %v, want two on evo and four on dgx", on)
	}
	q, err := s.State.k8s.dyn.Resource(resourceQuotasGVR).Namespace("hanzo").Get(ctx, "hanzo-ci-quota", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if used := readQuota(q).used; used.pods != 6 {
		t.Fatalf("the quota's status charges %d pods, want 6", used.pods)
	}
	if got := room(); got != 0 {
		t.Fatalf("room %d after six, want 0", got)
	}
	v, err := s.State.k8s.readCluster(ctx, "hanzo")
	if err != nil {
		t.Fatal(err)
	}
	if _, why := v.room(runnerPolicy(ctx)); !strings.HasSuffix(why, "quota hanzo-ci-quota pods: 1 asked, 0 free") {
		t.Fatalf("no room, and why %q: want the quota's pods named", why)
	}
	for i, c := range []struct{ org, label string }{{"hanzo", "linux-amd64"}, {"admin", "deploy-linux-amd64"}, {"acme", "ubuntu-latest"}} {
		ev.ID, ev.Org, ev.Labels = int64(200+i), c.org, []string{c.label}
		if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) {
			t.Fatalf("%s %s past six: %v, want a refusal", c.org, c.label, err)
		}
	}
}

// Runners sized by a heavy workload's history fit the live quota and nodes by
// their whole microVM: a release build's boots at 37.5Gi, so evo holds it and two
// baseline runners beside it, and the next amd64 runner is refused for evo's room
// rather than shrunk.
func TestHistorySizedRunnersUnderTheLiveQuota(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	release := []string{"linux-amd64", "release"}
	work := workload("github", "hanzoai/cloud", release)
	for i := range 3 {
		if err := s.State.store.recordRun(ctx, record{org: "hanzo", workload: work, arch: "amd64", pod: fmt.Sprint(work, i),
			cpu: 16000, cpuPeak: 32000, mem: 30 << 30, samples: 40}, recent(i)); err != nil {
			t.Fatal(err)
		}
	}
	ev := cloud.JobEvent{Provider: "github", Org: "hanzo", Repo: "hanzoai/cloud", Token: "jit", Labels: release, ID: 1}
	name, err := launch(s, ctx, ev)
	if err != nil {
		t.Fatalf("a release build under the live quota: %v", err)
	}
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Its CPU request is its history with headroom, held to half the quota's
	// requests less the microVM's overhead, and its CPU limit evo's cores; its
	// memory its peak with headroom, request and limit.
	if r := readRunner(job); r.node != "evo" || r.shape.req != (amount{11000, 38400 * mi, 10 * gi}) || r.shape.lim != (amount{29000, 38400 * mi, 80 * gi}) {
		t.Fatalf("release runner on %s sized %+v", r.node, r.shape)
	}
	bind(t, s, name, "evo")
	ev.Labels = []string{"linux-amd64"}
	for id := int64(2); id <= 3; id++ {
		ev.ID = id
		if _, err := launch(s, ctx, ev); err != nil {
			t.Fatalf("baseline amd64 runner %d of 2 beside a 37.5Gi microVM: %v", id-1, err)
		}
	}
	ev.ID = 4
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "evo: no room for memory: 16416Mi asked, 9017Mi free") {
		t.Fatalf("a third amd64 runner beside a 37.5Gi microVM and two 16Gi ones: %v, want evo's refusal for memory", err)
	}
	// hanzo holds 17 of the quota's 24 cores. With acme's runner in the cluster,
	// hanzo's next is past half of them; acme's next fits.
	acme := cloud.JobEvent{Provider: "github", Org: "acme", Repo: "acme/web", Token: "jit", Labels: []string{"linux-arm64"}, ID: 3}
	if _, err := launch(s, ctx, acme); err != nil {
		t.Fatalf("acme's arm64 runner: %v", err)
	}
	ev.ID, ev.Labels = 5, []string{"linux-arm64"}
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "org hanzo would hold more than half") {
		t.Fatalf("hanzo past half the quota's requests: %v, want its share's refusal", err)
	}
	acme.ID = 5
	if _, err := launch(s, ctx, acme); err != nil {
		t.Fatalf("acme's second arm64 runner: %v", err)
	}
}

// A node holds runners by the sum of their memory limits — the microVM boots at
// its limit — and a runner's request is that limit, so the scheduler's ledger and
// placement's agree. evo has 98Gi, 80% of it for runners, and a baseline microVM
// is 16Gi and 32Mi of overhead, so it holds four, bound or still pinned.
func TestANodeHoldsRunnersByTheirLimits(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	ev := cloud.JobEvent{Provider: "github", Repo: "hanzoai/gui", Token: "jit", Labels: []string{"linux-amd64"}}
	for i := range 4 {
		ev.ID, ev.Org = int64(100+i), []string{"hanzo", "acme"}[i%2]
		name, err := launch(s, ctx, ev)
		if err != nil {
			t.Fatalf("amd64 runner %d of 4 refused: %v", i+1, err)
		}
		if i == 0 {
			bind(t, s, name, "evo")
		}
	}
	ev.ID, ev.Org = 199, "zoo"
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "evo: no room for memory: 16416Mi asked, 14617Mi free") {
		t.Fatalf("a fifth 16Gi microVM on evo: %v, want evo's refusal for memory", err)
	}
}

// The forge's half is checked with the runner it would add: two heavy forge
// runners once took 23.9 of the quota's 24 cores while holding two of its six
// pods, and GitHub, waiting, got none.
func TestTheForgeHalfCountsTheRunnerItAdds(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	s.State.rivals.wait("github", "", time.Now())
	for i, c := range []struct {
		repo, label, arch string
		cpu               int64
	}{{"hanzo-inc/a", "linux-arm64", "arm64", 8720}, {"hanzo-inc/b", "linux-amd64", "amd64", 20000}} {
		work := workload("forge", c.repo, []string{c.label})
		if err := s.State.store.recordRun(ctx, record{org: "hanzo", workload: work, arch: c.arch, pod: work,
			cpu: c.cpu, cpuPeak: 2 * c.cpu, mem: gi, samples: 40}, recent(i)); err != nil {
			t.Fatal(err)
		}
	}
	forge := cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzo-inc/a", ID: 20, Labels: []string{"linux-arm64"}, URL: "https://git.hanzo.ai", Token: "t"}
	if _, err := launch(s, ctx, forge); err != nil {
		t.Fatalf("the first forge runner: %v", err)
	}
	forge.Repo, forge.ID, forge.Labels = "hanzo-inc/b", 21, []string{"linux-amd64"}
	if _, err := launch(s, ctx, forge); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "the forge would hold more than half of quota hanzo-ci-quota requests.cpu") {
		t.Fatalf("a forge runner taking the forge past half the quota's cores: %v, want the forge half's refusal", err)
	}
	for i, l := range []string{"linux-amd64", "linux-arm64"} {
		if _, err := launch(s, ctx, cloud.JobEvent{Org: "acme", Provider: "github", Repo: "acme/web", ID: int64(30 + i), Labels: []string{l}, Token: "jit"}); err != nil {
			t.Fatalf("github %s beside the forge's half: %v", l, err)
		}
	}
}

// The forge's half binds only while another provider contends for the quota.
// On the measured LAN with hanzo-ci-quota as universe declares it (5 pods, 16
// cores and 44Gi of requests, 18 cores and 66Gi of limits), a regular runner
// asks 8Gi and up to 6 cores: 14Gi of requests and 7 cores of limits with the
// microVM's overhead. The forge alone runs two of them, one per architecture,
// past half of both figures, and the quota itself refuses a third (21 of 18
// cores of limits).
// While a GitHub job waits for room, or a GitHub runner holds the quota, the
// forge's second runner is past its half.
func TestTheForgeAloneTakesTheQuota(t *testing.T) {
	declared := map[string]any{"pods": "5", "requests.cpu": "16", "requests.memory": "44Gi", "limits.cpu": "18", "limits.memory": "66Gi"}
	for _, c := range []struct {
		name   string
		quota  map[string]any // what differs from the declared quota
		github string         // "waits": a GitHub job waits for room; "holds": a GitHub runner holds the quota
		want   string         // the forge's second runner's refusal, "" for none
	}{
		{name: "the forge alone takes the quota"},
		{name: "a waiting GitHub job holds the forge to half the requests", github: "waits",
			want: "the forge would hold more than half of quota hanzo-ci-quota requests.memory"},
		{name: "a GitHub runner holds the forge to half the limits", github: "holds",
			quota: map[string]any{"requests.memory": "192Gi", "limits.cpu": "26"},
			want:  "the forge would hold more than half of quota hanzo-ci-quota limits.cpu"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(runnerRuntimeEnv, "")
			hard := maps.Clone(declared)
			maps.Copy(hard, c.quota)
			objs := slices.DeleteFunc(measuredLAN(), func(o runtime.Object) bool {
				return o.(*unstructured.Unstructured).GetKind() == "ResourceQuota"
			})
			s := clusterService(t, nil, append(objs, runnerQuota(hard))...)
			ctx := context.Background()
			for i, arch := range []string{"amd64", "arm64"} {
				for _, provider := range []string{"forge", "github"} {
					if err := s.State.store.recordRun(ctx, record{org: "hanzo", workload: workload(provider, "hanzoai/cloud", []string{"linux-" + arch}), arch: arch,
						pod: provider + arch, cpu: 1000, cpuPeak: 2000, mem: 2119 * mi, samples: 40}, recent(i)); err != nil {
						t.Fatal(err)
					}
				}
			}
			switch c.github {
			case "waits":
				s.State.rivals.wait("github", "", time.Now())
			case "holds":
				if _, err := launch(s, ctx, cloud.JobEvent{Org: "hanzo", Provider: "github", Repo: "hanzoai/cloud", ID: 9, Labels: []string{"linux-amd64"}, Token: "jit"}); err != nil {
					t.Fatalf("the GitHub runner: %v", err)
				}
			}
			ev := cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzoai/cloud", URL: "https://git.hanzo.ai", Token: "reg"}
			ev.ID, ev.Labels = 1, []string{"linux-amd64"}
			if _, err := launch(s, ctx, ev); err != nil {
				t.Fatalf("the forge's first runner: %v", err)
			}
			ev.ID, ev.Labels = 2, []string{"linux-arm64"}
			_, err := launch(s, ctx, ev)
			if c.want != "" {
				if !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), c.want) {
					t.Fatalf("the forge's second runner: %v, want %q", err, c.want)
				}
				return
			}
			if err != nil {
				t.Fatalf("the forge's second runner, alone on the quota: %v", err)
			}
			ev.ID = 3
			if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "no quota left for limits.cpu") || strings.Contains(err.Error(), "half") {
				t.Fatalf("the forge's third runner: %v, want the quota's own refusal for limits.cpu", err)
			}
		})
	}
}

// recent is when the i-th of a test's runs ended: within the history's age,
// later for a larger i.
func recent(i int) time.Time {
	return time.Now().Add(-time.Hour).Add(time.Duration(i) * time.Second)
}

// measuredLAN is the LAN cluster's nodes as they report themselves — van
// (amd64, 54.5 cores, 57341064Ki), dgx (arm64, 20 cores, 123404088Ki), and evo,
// which carries no microVM label and a serving PreferNoSchedule taint — with a
// 10Gi serving pod on van, and the quota, LimitRange and kata-clh RuntimeClass
// (1 CPU and 6Gi of overhead) as hanzo-inc/universe declares them.
func measuredLAN() []runtime.Object {
	kvm := map[string]any{"hanzo.ai.node-restriction.kubernetes.io/kvm-isolated": "true"}
	evo := testNode("evo", "amd64", "29", "102964768Ki", map[string]any{gpuLabel: "amd"},
		map[string]any{"key": "hanzo.ai/serving", "value": "live", "effect": "PreferNoSchedule"})
	unstructured.RemoveNestedField(evo.Object, "metadata", "labels", microVMNodeLabel)
	serving := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": "relay", "namespace": "edge"},
		"spec": map[string]any{"nodeName": "van", "containers": []any{map[string]any{"name": "relay",
			"resources": map[string]any{"requests": map[string]any{"cpu": "4", "memory": "10Gi"}}}}},
		"status": map[string]any{"phase": "Running"},
	}}
	rc := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "node.k8s.io/v1", "kind": "RuntimeClass", "metadata": map[string]any{"name": microVMRuntime}, "handler": microVMRuntime,
		"overhead": map[string]any{"podFixed": map[string]any{"cpu": "1", "memory": "6Gi"}},
		"scheduling": map[string]any{
			"nodeSelector": map[string]any{microVMNodeLabel: "true", "hanzo.ai.node-restriction.kubernetes.io/kvm-isolated": "true"},
			"tolerations":  []any{map[string]any{"key": "dedicated", "operator": "Equal", "value": "code-exec", "effect": "NoSchedule"}},
		},
	}}
	// kata-fc, the sandbox's microVM, as universe declares it beside kata-clh.
	fc := rc.DeepCopy()
	fc.SetName("kata-fc")
	fc.Object["handler"] = "kata-fc"
	quota := runnerQuota(map[string]any{"pods": "26", "requests.cpu": "80", "requests.memory": "192Gi", "limits.cpu": "192", "limits.memory": "512Gi"})
	return []runtime.Object{
		testNode("van", "amd64", "54500m", "57341064Ki", kvm),
		testNode("dgx", "arm64", "20", "123404088Ki", kvm),
		evo, serving, rc, fc, quota, liveLimits(),
	}
}

// On the LAN as measured, a runner's pod asks the scheduler for its whole
// microVM — memory request and limit one figure, and 6Gi of overhead beside it —
// so every Job admission makes is a pod the scheduler binds at once: van's
// runners and its serving pod ask no more than van has. van has 33.75Gi of room
// for runners after its serving pod: two 8Gi runners of a light workload (14Gi
// each with the overhead), or one runner of a workload nothing is known of
// (16Gi, 22Gi with it). A runner that fits no node of its architecture makes no
// Job and says why; a runner of either architecture goes to dgx, and evo, with
// no microVM label, takes none.
func TestTheMeasuredLANAdmitsRunnersByTheirWholeMicroVM(t *testing.T) {
	t.Setenv(runnerRuntimeEnv, "")
	ctx := context.Background()
	jobs := func(s *cloud.Service[state]) []runner {
		t.Helper()
		list, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var out []runner
		for i := range list.Items {
			out = append(out, readRunner(&list.Items[i]))
		}
		return out
	}
	// What the scheduler charges van — every pod's requests and the runtime's
	// overhead — is within van's allocatable, so no runner pinned to it pends.
	fitsVan := func(s *cloud.Service[state]) {
		t.Helper()
		asked := 10 * gi
		for _, r := range jobs(s) {
			if r.shape.req.mem != r.shape.lim.mem {
				t.Fatalf("%s asks %d of memory up to %d: the request must be the limit", r.name, r.shape.req.mem, r.shape.lim.mem)
			}
			if r.node == "van" {
				asked += r.shape.req.mem + 6*gi
			}
		}
		if allocatable := int64(57341064) << 10; asked > allocatable {
			t.Fatalf("van's pods ask %d of its %d: a runner pends", asked, allocatable)
		}
	}

	// A light workload: its runs peaked at 2119Mi, so it takes floorMem.
	s := clusterService(t, nil, measuredLAN()...)
	light := []string{"linux-amd64"}
	work := workload("github", "hanzoai/universe", light)
	if err := s.State.store.recordRun(ctx, record{org: "hanzo", workload: work, arch: "amd64", pod: "u0",
		cpu: 1000, cpuPeak: 2000, mem: 2119 * mi, samples: 40}, recent(0)); err != nil {
		t.Fatal(err)
	}
	ev := cloud.JobEvent{Provider: "github", Org: "hanzo", Repo: "hanzoai/universe", Token: "jit", Labels: light}
	for id := int64(1); id <= 2; id++ {
		ev.ID = id
		name, err := launch(s, ctx, ev)
		if err != nil {
			t.Fatalf("light runner %d of 2: %v", id, err)
		}
		if id == 1 {
			// Its pod is bound and still being created: it holds its room as a
			// running one does.
			bind(t, s, name, "van")
			pod, err := s.State.k8s.dyn.Resource(k8s.Pods).Namespace("hanzo").Get(ctx, name+"-pod", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			pod.Object["status"] = map[string]any{"phase": "Pending", "containerStatuses": []any{map[string]any{"name": "runner",
				"state": map[string]any{"waiting": map[string]any{"reason": "ContainerCreating"}}}}}
			if _, err := s.State.k8s.dyn.Resource(k8s.Pods).Namespace("hanzo").Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, r := range jobs(s) {
		if r.node != "van" || r.shape.req.mem != floorMem || r.shape.lim.mem != floorMem {
			t.Fatalf("light runner %s on %s sized %+v, want van and floorMem", r.name, r.node, r.shape)
		}
	}
	fitsVan(s)
	ev.ID = 3
	_, err := launch(s, ctx, ev)
	if !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "van: no room for memory: 14Gi asked, 5885Mi free") ||
		strings.Contains(err.Error(), "evo") || strings.Contains(err.Error(), "dgx") {
		t.Fatalf("a third light runner on van: %v, want van's refusal for its room, naming no other node", err)
	}
	if n := len(jobs(s)); n != 2 {
		t.Fatalf("%d Jobs after the refusal, want 2: a runner that fits no node makes no Job", n)
	}
	ev.ID, ev.Labels = 4, []string{"ubuntu-latest"}
	name, err := launch(s, ctx, ev)
	if err != nil {
		t.Fatalf("a job of either architecture beside a full van: %v", err)
	}
	if r := jobs(s); !slices.ContainsFunc(r, func(r runner) bool { return r.name == name && r.node == "dgx" }) {
		t.Fatalf("runners %+v: want %s on dgx", r, name)
	}

	// A workload nothing is known of takes baselineMem: van holds one.
	s = clusterService(t, nil, measuredLAN()...)
	ev = cloud.JobEvent{Provider: "forge", Org: "hanzo", Repo: "hanzoai/cloud", URL: "https://git.hanzo.ai", Token: "reg", Labels: []string{"heavy-linux-amd64"}, ID: 10}
	if _, err := launch(s, ctx, ev); err != nil {
		t.Fatalf("a runner of a workload with no history: %v", err)
	}
	if r := jobs(s); len(r) != 1 || r[0].node != "van" || r[0].shape.req.mem != baselineMem || r[0].shape.lim.mem != baselineMem {
		t.Fatalf("runners %+v, want one on van at baselineMem", r)
	}
	fitsVan(s)
	ev.ID = 11
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "van: no room for memory: 22Gi asked, 12029Mi free") {
		t.Fatalf("a second such runner on van: %v, want van's refusal for its room", err)
	}
	if n := len(jobs(s)); n != 1 {
		t.Fatalf("%d Jobs after the refusal, want 1", n)
	}
}

// A runner's limit is not shrunk below its floor to fit what the quota's limits
// have left: the launch is refused, as the queue loop's count of room says.
// Shrunk, a 3Gi microVM ran a job its history says needs 24Gi.
func TestARunnerLimitIsNotSqueezedUnderTheQuota(t *testing.T) {
	q := liveQuota()
	_ = unstructured.SetNestedStringMap(q.Object, map[string]string{"pods": "1", "requests.cpu": "2", "requests.memory": "2Gi", "limits.cpu": "8", "limits.memory": "509Gi"}, "status", "used")
	t.Setenv(runnerRuntimeEnv, "")
	s := clusterService(t, nil, append(lanNodes(), q, liveLimits(), kataClass())...)
	ctx := context.Background()
	v, err := s.State.k8s.readCluster(ctx, "hanzo")
	if err != nil {
		t.Fatal(err)
	}
	if room, why := v.room(runnerPolicy(ctx)); room != 0 || why != "van: disk pressure; quota hanzo-ci-quota limits.memory: 8224Mi asked, 3Gi free" {
		t.Fatalf("room %d with 3Gi of the quota's limits left, why %q; want 0, naming the quota's memory limits", room, why)
	}
	_, err = launch(s, ctx, cloud.JobEvent{Org: "hanzo", Provider: "github", Repo: "hanzoai/docs", ID: 8, Labels: []string{"linux-amd64"}, Token: "jit"})
	if !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "no quota left for limits.memory") {
		t.Fatalf("launch with 3Gi of the quota's limits left: %v, want the floor's refusal", err)
	}
}

// A cluster with no node of the job's architecture refuses it as capacity, so
// the job op answers 429 and the queue loop keeps the job, not 500.
func TestNoNodeOfTheArchitectureIsCapacity(t *testing.T) {
	t.Setenv(runnerRuntimeEnv, "")
	s := clusterService(t, []string{microVMRuntime}, testNode("evo", "amd64", "29", "98Gi", nil))
	_, err := launch(s, context.Background(), cloud.JobEvent{Org: "hanzo", Provider: "github", Repo: "hanzoai/gui", ID: 1, Labels: []string{"linux-arm64"}, Token: "jit"})
	if !errors.Is(err, errNoNode) || !errors.Is(err, cloud.ErrRunnerCapacity) {
		t.Fatalf("an arm64 job on an amd64 cluster: %v, want errNoNode as cloud.ErrRunnerCapacity", err)
	}
}

// forbid answers every verb on resource with RBAC's refusal, as the live
// namespace's Role does for the verbs it does not grant.
func forbid(s *cloud.Service[state], verb, resource string) {
	s.State.k8s.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor(verb, resource, func(a clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: resource}, "", errors.New(verb+" not granted"))
	})
}

// A runner's credential is a Secret of its own Job's, never one a former Job of
// the name left for the garbage collector: that one is not read, replaced or
// deleted, and the new Secret holds the org's credential.
func TestARunnerReadsOnlyItsOwnSecret(t *testing.T) {
	s := liveService(t)
	ctx := context.Background()
	name := cloud.RunnerName("forge", "cloud", 50, 0)
	stale := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{"name": name, "namespace": "hanzo"}, "stringData": map[string]any{"token": "OLD"}}}
	if _, err := s.State.k8s.dyn.Resource(secretsGVR).Namespace("hanzo").Create(ctx, stale, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	forbid(s, "update", "secrets")
	forbid(s, "delete", "secrets")
	if _, err := launch(s, ctx, cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzo-inc/cloud", ID: 50,
		Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai"}); err != nil {
		t.Fatalf("launch beside a former runner's secret: %v", err)
	}
	own := registrationSecret(t, s, name)
	if own == name {
		t.Fatalf("the runner reads %s, the name a former Job's Secret may hold", own)
	}
	sec, err := s.State.k8s.dyn.Resource(secretsGVR).Namespace("hanzo").Get(ctx, own, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if tok, _, _ := unstructured.NestedString(sec.Object, "stringData", "token"); tok != "hanzo-runner-credential" {
		t.Fatalf("the runner's secret holds %q, want the org's credential", tok)
	}
	if refs := sec.GetOwnerReferences(); len(refs) != 1 || refs[0].Name != name || refs[0].UID == "" {
		t.Fatalf("the secret's owners %v, want its Job", refs)
	}
	old, err := s.State.k8s.dyn.Resource(secretsGVR).Namespace("hanzo").Get(ctx, name, metav1.GetOptions{})
	if tok, _, _ := unstructured.NestedString(old.Object, "stringData", "token"); err != nil || tok != "OLD" {
		t.Fatalf("the former Secret was touched: %v %q", err, tok)
	}
}

// registrationSecret is the Secret runner Job name reads its credential from: the
// one a container's environment names, or the one the pod mounts.
func registrationSecret(t *testing.T, s *cloud.Service[state], name string) string {
	t.Helper()
	job, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec, _, _ := unstructured.NestedMap(job.Object, "spec", "template", "spec")
	vols, _, _ := unstructured.NestedSlice(spec, "volumes")
	for _, v := range vols {
		if ref, ok, _ := unstructured.NestedString(v.(map[string]any), "secret", "secretName"); ok {
			return ref
		}
	}
	for _, key := range []string{"initContainers", "containers"} {
		cs, _, _ := unstructured.NestedSlice(spec, key)
		for _, c := range cs {
			env, _, _ := unstructured.NestedSlice(c.(map[string]any), "env")
			for _, e := range env {
				if ref, ok, _ := unstructured.NestedString(e.(map[string]any), "valueFrom", "secretKeyRef", "name"); ok {
					return ref
				}
			}
		}
	}
	t.Fatalf("runner %s reads no Secret", name)
	return ""
}

func TestRunnerNode(t *testing.T) {
	for _, c := range []struct {
		labels []string
		arch   string
		refuse bool
	}{
		{labels: []string{"linux-amd64"}, arch: "amd64"},
		{labels: []string{"linux-arm64"}, arch: "arm64"},
		{labels: []string{"hanzo-build-linux-amd64"}, arch: "amd64"},
		{labels: []string{"ubuntu-latest"}, arch: ""},
		{labels: []string{"depot-ubuntu-24.04"}, arch: ""},
		{labels: []string{}, arch: ""},
		{labels: []string{"self-hosted", "linux-arm64"}, arch: "arm64"},
		{labels: []string{"macos-arm64"}, refuse: true},
		{labels: []string{"win-amd64"}, refuse: true},
		{labels: []string{"windows-latest"}, refuse: true},
		// GitHub's own spellings, in its own case.
		{labels: []string{"self-hosted", "Linux", "ARM64"}, arch: "arm64"},
		{labels: []string{"self-hosted", "Linux", "X64"}, arch: "amd64"},
		{labels: []string{"self-hosted", "macOS", "ARM64"}, refuse: true},
		{labels: []string{"self-hosted", "Windows", "X64"}, refuse: true},
		{labels: []string{"macos14"}, refuse: true},
		{labels: []string{"osx-arm64"}, refuse: true},
		{labels: []string{"self_hosted_mac"}, refuse: true},
		{labels: []string{"self-hosted", "M1"}, refuse: true},
		{labels: []string{"metal"}, refuse: true},
		{labels: []string{"cuda"}, refuse: true},
		{labels: []string{"rocm"}, refuse: true},
		{labels: []string{"win32"}, refuse: true},
		{labels: []string{"self-hosted", "windmill", "linux-arm64"}, arch: "arm64"},
		{labels: []string{"linux-win-cross"}, arch: ""},
	} {
		arch, err := runnerNode(c.labels)
		if c.refuse {
			if err == nil {
				t.Errorf("%v: wanted a refusal, got %q", c.labels, arch)
			}
			continue
		}
		if err != nil {
			t.Errorf("%v: %v", c.labels, err)
		} else if arch != c.arch {
			t.Errorf("%v: got %q, want %q", c.labels, arch, c.arch)
		}
	}
}

// TestRunnerNameIsAValidObjectName: a repository name is not an object name.
//
// `safeLabel` admits `_` on purpose — a repository may carry one — so the two
// alphabets differ, and the Job name has to be composed in Kubernetes's. It was
// composed in the repository's instead, which the API server refuses:
//
//	Job.batch "runner-factory-hanzoai_extension-3903" is invalid: metadata.name:
//	a lowercase RFC 1123 subdomain must consist of lowercase alphanumeric
//	characters, '-' or '.'
//
// The create failed and the webhook answered 500, so every repository with `_`
// in its name could never run CI at all. Three of them were stuck when this was
// found.
func TestRunnerNameIsAValidObjectName(t *testing.T) {
	// The API server's own rule for a Job name.
	rfc1123 := regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

	for _, tc := range []struct{ in, want string }{
		{"hanzoai_extension", "hanzoai-extension"},
		{"hanzoai_universe", "hanzoai-universe"},
		{"Console", "console"},
		{"hanzo.ai", "hanzo.ai"},
		{"weird__name__", "weird--name"},
		{"_leading", "leading"},
	} {
		if got, want := cloud.RunnerName("forge", tc.in, 3903, 0), "runner-factory-"+tc.want+"-3903"; got != want {
			t.Errorf("RunnerName(%q) = %q, want %q", tc.in, got, want)
		}
	}

	// The composed name, which is what actually reaches the API server.
	for _, repo := range []string{"hanzoai_extension", "console", "hanzo.ai", "A_B_C", strings.Repeat("long_", 20)} {
		for try := range 10 {
			name := cloud.RunnerName("github", repo, 52011983745, try)
			if !rfc1123.MatchString(name) || len(name) > 63 {
				t.Errorf("Job name %q (repo %q) is not a valid object name", name, repo)
			}
		}
	}

	// A long repository is shortened and the id kept, so two of its jobs are two
	// names; a later try ends in -r<n>.
	long := strings.Repeat("a", 80)
	a, b := cloud.RunnerName("github", long, 52011983745, 0), cloud.RunnerName("github", long, 52011983746, 0)
	if a == b || !strings.HasSuffix(a, "-52011983745") || !strings.HasSuffix(b, "-52011983746") {
		t.Errorf("long repository: %q and %q, want each to end in its whole job id", a, b)
	}
	if got := cloud.RunnerName("github", long, 52011983745, 3); len(got) > 63 || !strings.HasSuffix(got, "-52011983745-r3") {
		t.Errorf("try 3 of a long repository: %q", got)
	}
	if got := cloud.RunnerName("github", "dev", 71, 1); got != "runner-github-dev-71-r1" {
		t.Errorf("try 1: %q, want runner-github-dev-71-r1", got)
	}
}

// A runner holds its node's room from the moment it is admitted, so a full node
// refuses the next runner of its architecture — and only of its architecture:
// amd64 runners queued on a full amd64 node once held every slot while the
// arm64 node sat idle. Binding a runner's pod moves its hold from the pin to the
// pod and changes nothing.
func TestAFullNodeRefusesOnlyItsOwnArchitecture(t *testing.T) {
	s := jobService(t)
	ctx := context.Background()
	ev := cloud.JobEvent{Provider: "github", Org: "acme", Repo: "hanzoai/gui", Token: "jit", Labels: []string{"linux-arm64"}}
	// dgx: 117.7Gi, 80% of it for runners, a 16Gi microVM a runner.
	for i := range 5 {
		ev.ID = int64(300 + i)
		name, err := launch(s, ctx, ev)
		if err != nil {
			t.Fatalf("arm64 runner %d of 5 refused: %v", i+1, err)
		}
		if i%2 == 0 {
			bind(t, s, name, "dgx")
		}
	}
	ev.ID, ev.Org = 999, "zoo"
	if _, err := launch(s, ctx, ev); !errors.Is(err, errTooManyRunners) || !strings.Contains(err.Error(), "dgx: no room for memory: 16Gi asked, 14499Mi free") {
		t.Fatalf("a sixth arm64 runner on a full dgx must be refused for room, got %v", err)
	}
	ev.ID, ev.Labels = 1000, []string{"linux-amd64"}
	if _, err := launch(s, ctx, ev); err != nil {
		t.Fatalf("an amd64 runner was refused behind a full arm64 node: %v", err)
	}
}

// bind stands in for the Job controller, RuntimeClass admission, the scheduler
// and the quota controller: runner Job name's pod, with the Job's template and
// its class's overhead, is made and placed on node, and every quota whose scope
// holds it is charged for it in its status.
func bind(t *testing.T, s *cloud.Service[state], name, node string) {
	t.Helper()
	ctx := context.Background()
	dyn := s.State.k8s.dyn
	job, err := dyn.Resource(jobsGVR).Namespace("hanzo").Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("bind %s: %v", name, err)
	}
	spec, _, _ := unstructured.NestedMap(job.Object, "spec", "template", "spec")
	spec["nodeName"] = node
	var overhead amount
	if class, err := dyn.Resource(k8s.RuntimeClasses).Get(ctx, fmt.Sprint(spec["runtimeClassName"]), metav1.GetOptions{}); err == nil {
		if o, ok, _ := unstructured.NestedMap(class.Object, "overhead", "podFixed"); ok {
			spec["overhead"], overhead = o, read(o, 0)
		}
	}
	pod := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": name + "-pod", "namespace": "hanzo", "creationTimestamp": time.Now().UTC().Format(time.RFC3339),
			"labels": map[string]any{"hanzo.ai/runner": job.GetLabels()["hanzo.ai/runner"], "job-name": name, "batch.kubernetes.io/job-name": name,
				"controller-uid": string(job.GetUID()), "batch.kubernetes.io/controller-uid": string(job.GetUID())},
		},
		"spec": spec,
	}}
	if _, err := dyn.Resource(k8s.Pods).Namespace("hanzo").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("bind %s: %v", name, err)
	}
	r := readRunner(job)
	quotas, err := dyn.Resource(resourceQuotasGVR).Namespace("hanzo").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("bind %s: %v", name, err)
	}
	for i := range quotas.Items {
		q := &quotas.Items[i]
		if !readQuota(q).covers(r.priority) {
			continue
		}
		u := readQuota(q).used.add(r.charge(overhead))
		used := map[string]any{
			"pods": fmt.Sprint(u.pods), "requests.cpu": fmt.Sprintf("%dm", u.req.cpu), "requests.memory": fmt.Sprint(u.req.mem),
			"limits.cpu": fmt.Sprintf("%dm", u.lim.cpu), "limits.memory": fmt.Sprint(u.lim.mem),
		}
		if err := unstructured.SetNestedMap(q.Object, used, "status", "used"); err != nil {
			t.Fatal(err)
		}
		if _, err := dyn.Resource(resourceQuotasGVR).Namespace("hanzo").Update(ctx, q, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("bind %s: %v", name, err)
		}
	}
}

// A RUNNER STARTS ONLY FOR A PAIR THE FACTORY HOLDS. The Factory accepts an org's runner for the namespaces
// it pairs with that org and refuses the rest, so a pod started for another namespace, or for the brand
// orgs' own (luxfi, zooai, adnexus are not paired with their IAM orgs), would wait on a refusal. The
// launch is refused first: no Job, no Secret, no read of the org's credential, and a reason logged once.
func TestARunnerStartsOnlyForAPairTheForgeHolds(t *testing.T) {
	s := jobService(t)
	ctx := context.Background()
	for i, owner := range []string{"hanzoai", "charts", "hanzo-apps", "hanzo-community", "hanzo-dart", "hanzo-docs", "hanzo-inc", "hanzozt"} {
		ev := cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: owner + "/app", ID: int64(300 + i), Labels: []string{"ubuntu-latest"}, URL: "https://git.hanzo.ai"}
		if _, err := launch(s, ctx, ev); err != nil {
			t.Fatalf("the paired namespace %s was refused: %v", owner, err)
		}
	}
	jobs := func() int {
		l, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return len(l.Items)
	}
	made := jobs()
	reads := 0
	s.State.credential = func(ctx context.Context, ref string) ([]byte, error) { reads++; return sealed(ctx, ref) }
	for _, c := range []struct{ org, owner string }{
		{"lux", "luxfi"}, {"zoo", "zooai"}, {"adnexus", "adnexus"}, // the brand orgs' own are not paired
		{"hanzo", "luxfi"}, {"hanzo", "acme"}, {"acme", "hanzoai"}, // a namespace of another org, one that is nobody's, an org that is not the pair's
		{"hanzo", ""}, {"", "hanzoai"}, {"hanzo", "hanzoai-evil"},
	} {
		ev := cloud.JobEvent{Org: c.org, Provider: "forge", Repo: c.owner + "/app", ID: 400, Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai"}
		if _, err := launch(s, ctx, ev); !errors.Is(err, cloud.ErrRunnerRefused) {
			t.Fatalf("%s:%s launched or failed some other way: %v", c.org, c.owner, err)
		}
	}
	if jobs() != made || reads != 0 {
		t.Fatalf("a refused job made Jobs (%d, was %d) or read a credential (%d)", jobs(), made, reads)
	}

	// disabling forge runners via live platform settings refuses every forge job
	seedPlatformSettings(t, s.State.store, PlatformSettings{
		RunnerNamespace:     "hanzo",
		DisableForgeRunners: true,
	})
	ev := cloud.JobEvent{Org: "hanzo", Provider: "forge", Repo: "hanzoai/gui", ID: 500, Labels: []string{"linux-amd64"}, URL: "https://git.hanzo.ai"}
	if _, err := launch(s, ctx, ev); !errors.Is(err, cloud.ErrRunnerRefused) {
		t.Fatalf("with forge runners disabled a runner started: %v", err)
	}

	// the reason is logged once for a pair, and the plane answers it 422 so a receiver can tell it from a full cluster
	if !firstRefusal("lux", "luxfi-once") || firstRefusal("lux", "luxfi-once") {
		t.Fatal("a refusal is logged once for a pair")
	}
}

func TestForgeRunnerLabels(t *testing.T) {
	cases := []struct {
		name string
		in   []string
		want []string
	}{
		{
			name: "linux-amd64 advertises ubuntu-24.04 and ubuntu-latest",
			in:   []string{"linux-amd64"},
			want: []string{"linux-amd64:host", "ubuntu-24.04:host", "ubuntu-latest:host"},
		},
		{
			name: "ubuntu-24.04 advertises linux-amd64 and ubuntu-latest",
			in:   []string{"ubuntu-24.04"},
			want: []string{"ubuntu-24.04:host", "linux-amd64:host", "ubuntu-latest:host"},
		},
		{
			name: "ubuntu-latest advertises linux-amd64 and ubuntu-24.04",
			in:   []string{"ubuntu-latest"},
			want: []string{"ubuntu-latest:host", "linux-amd64:host", "ubuntu-24.04:host"},
		},
		{
			name: "specialized build label stays scoped",
			in:   []string{"hanzo-build-linux-amd64"},
			want: []string{"hanzo-build-linux-amd64:host"},
		},
		{
			name: "arm64 label stays scoped",
			in:   []string{"linux-arm64"},
			want: []string{"linux-arm64:host"},
		},
		{
			name: "deploy label stays scoped",
			in:   []string{"deploy-linux-amd64"},
			want: []string{"deploy-linux-amd64:host"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := forgeRunnerLabels(tc.in)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("forgeRunnerLabels(%v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}
