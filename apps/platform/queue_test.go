package platform

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"hanzo.ai/cloud/client"
	providerpeer "hanzo.ai/cloud/client/provider"
	"hanzo.ai/cloud/internal/sqltest"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/kit"
	"hanzo.ai/cloud/sdk/plane"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

// A pass that finds no room for a runner of the least size makes no Job, and
// says why: each node's reason and each quota's.
func TestAFullClusterSaysWhyItsJobsWait(t *testing.T) {
	t.Setenv(runnerRuntimeEnv, "")
	objs := measuredLAN()
	for _, o := range objs {
		u := o.(*unstructured.Unstructured)
		switch {
		case u.GetName() == "dgx":
			_ = unstructured.SetNestedSlice(u.Object, []any{map[string]any{"type": "Ready", "status": "True"},
				map[string]any{"type": "MemoryPressure", "status": "True"}}, "status", "conditions")
		case u.GetKind() == "ResourceQuota":
			_ = unstructured.SetNestedStringMap(u.Object, map[string]string{"limits.memory": "509Gi"}, "status", "used")
		}
	}
	s := clusterService(t, nil, objs...)
	var buf bytes.Buffer
	s.Log = luxlog.New("test").Output(&buf)
	ctx := context.Background()
	drain(s, ctx, true)
	want := `"why":"dgx: MemoryPressure; quota hanzo-ci-quota limits.memory: 14Gi asked, 3Gi free"`
	if logs := buf.String(); !strings.Contains(logs, "runner queue: no room for a runner; queued jobs wait") || !strings.Contains(logs, want) {
		t.Fatalf("a full pass logged:\n%s\nwant %s", logs, want)
	}
	if jobs, err := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo").List(ctx, metav1.ListOptions{}); err != nil || len(jobs.Items) != 0 {
		t.Fatalf("a full pass made Jobs: %v, %v", jobs, err)
	}
}

// GitHub is asked to deliver again only a queued job whose every attempt was
// refused for capacity or a fault: oldest first, and no more than the free slots.
func TestRedeliverAsksAgainForJobsNeverHandedOver(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		now := time.Now()
		ago := func(d time.Duration) time.Time { return now.Add(-d) }
		job := func(id int64, guid string, when time.Time, code int, again bool) hook {
			return hook{ID: id, GUID: guid, DeliveredAt: when, StatusCode: code, Redelivery: again, Event: "workflow_job", Action: "queued"}
		}
		failed := [][]hook{{ // newest first, as GitHub lists them, over two pages
			job(90, "fresh", ago(20*time.Second), 500, false), // not waited out
			job(80, "handed", ago(3*time.Minute), 500, false), // a later attempt succeeded
			{ID: 75, GUID: "push", DeliveredAt: ago(4 * time.Minute), StatusCode: 502, Event: "push"},
			job(70, "young", ago(5*time.Minute), 429, false),  // due
			job(60, "denied", ago(6*time.Minute), 401, false), // neither capacity nor a fault
		}, {
			job(46, "spent", ago(10*time.Minute), 500, true), // five failed redeliveries
			job(45, "spent", ago(20*time.Minute), 500, true),
			job(44, "spent", ago(30*time.Minute), 500, true),
			job(43, "spent", ago(40*time.Minute), 500, true),
			job(42, "spent", ago(50*time.Minute), 500, true),
			job(41, "spent", ago(55*time.Minute), 500, false),
			job(30, "old", ago(2*time.Hour), 503, false),   // due, and the oldest
			job(10, "gone", ago(25*time.Hour), 500, false), // past the horizon
		}}
		succeeded := []hook{job(85, "handed", ago(2*time.Minute), 200, true)}

		var asked []int64
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/app/hook/deliveries":
				q := r.URL.Query()
				switch {
				case q.Get("status") == "success":
					_ = json.NewEncoder(w).Encode(succeeded)
				case q.Get("cursor") == "":
					w.Header().Set("Link", `<`+srv.URL+`/app/hook/deliveries?per_page=100&status=failure&cursor=2>; rel="next"`)
					_ = json.NewEncoder(w).Encode(failed[0])
				default:
					_ = json.NewEncoder(w).Encode(failed[1])
				}
			case r.Method == http.MethodPost:
				var id int64
				if _, err := fmt.Sscanf(r.URL.Path, "/app/hook/deliveries/%d/attempts", &id); err != nil {
					http.NotFound(w, r)
					return
				}
				asked = append(asked, id)
				w.WriteHeader(http.StatusAccepted)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		n, err := redeliver(context.Background(), srv.Client(), srv.URL, 1)
		if err != nil || n != 1 || !slices.Equal(asked, []int64{30}) {
			t.Fatalf("one free slot: asked again for %v (%d, %v), want [30]", asked, n, err)
		}
		asked = nil
		n, err = redeliver(context.Background(), srv.Client(), srv.URL, 5)
		if err != nil || n != 2 || !slices.Equal(asked, []int64{30, 70}) {
			t.Fatalf("five free slots: asked again for %v (%d, %v), want [30 70]", asked, n, err)
		}
	})
}

// serveRunners stands provider's reconcile up on a real socket, answering the
// nth call (from 0) with answer, and returns what each call stated.
func serveRunners(t *testing.T, answer func(ctx context.Context, n int, in *client.GitHubRunnersIn) *client.GitHubRunnersOut) func() []client.GitHubRunnersIn {
	t.Helper()
	t.Setenv("ZIP_RUNTIME_DIR", kit.Sockets(t))
	plane.Unbind()
	var mu sync.Mutex
	var asked []client.GitHubRunnersIn
	cloud.ResetPlane()
	cloud.Plane().Post("/integrations/github/runners",
		func(ctx context.Context, in *client.GitHubRunnersIn) (*client.GitHubRunnersOut, error) {
			mu.Lock()
			n := len(asked)
			asked = append(asked, *in)
			mu.Unlock()
			return answer(ctx, n, in), nil
		},
		zip.WithOperationID(client.IntegrationsGitHubRunners))
	stop, err := cloud.ServePlane(providerpeer.App, nil)
	if err != nil {
		t.Fatalf("ServePlane(provider): %v", err)
	}
	t.Cleanup(func() { _ = stop(); cloud.ResetPlane() })
	for range 200 {
		if c, derr := net.Dial("unix", zip.SocketPath(providerpeer.App)); derr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return func() []client.GitHubRunnersIn {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(asked)
	}
}

// A RUNNER THAT TOOK ANOTHER JOB HOLDS THE NAME ITS OWN JOB'S RUNNER NEEDS. The
// reconcile states every GitHub runner Job and which of them finished, and
// provider answers the finished ones holding a queued job's name; platform
// deletes those, and the next reconcile starts that job's runner under the same
// name. A name platform did not state finished — a live runner's, a forge
// runner's — is never deleted, whatever the answer says.
func TestReconcileGitHubReclaimsASpentRunner(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		s := jobService(t)
		ctx := context.Background()
		jobs := s.State.k8s.dyn.Resource(jobsGVR).Namespace("hanzo")
		start := func(ctx context.Context, provider string, id int64) string {
			ev := cloud.JobEvent{Org: "hanzo", Provider: provider, Repo: "hanzoai/dev", ID: id, Labels: []string{"linux-amd64"}, Token: "jit"}
			if provider == "forge" {
				ev.URL = "https://git.hanzo.ai"
			}
			name, err := launch(s, ctx, ev)
			if err != nil {
				t.Fatalf("launch %s %d: %v", provider, id, err)
			}
			return name
		}
		finish := func(name string) {
			j, err := jobs.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedField(j.Object, int64(1), "status", "succeeded"); err != nil {
				t.Fatal(err)
			}
			if _, err := jobs.Update(ctx, j, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		spent, live, other := start(ctx, "github", 71), start(ctx, "github", 72), start(ctx, "forge", 5)
		finish(spent)
		finish(other)

		asked := serveRunners(t, func(ctx context.Context, n int, in *client.GitHubRunnersIn) *client.GitHubRunnersOut {
			if n == 0 {
				return &client.GitHubRunnersOut{Reclaim: []string{spent, live, other}}
			}
			start(ctx, "github", 71) // what provider's launch reaches through cloud.OnWorkflowJob
			return &client.GitHubRunnersOut{Started: 1}
		})

		reconcileGitHub(s, ctx, "hanzo", 3)
		stated := asked()
		if len(stated) != 1 || stated[0].Free != 3 {
			t.Fatalf("asked %+v, want one reconcile stating 3 free slots", stated)
		}
		done := map[string]bool{}
		for _, j := range stated[0].Jobs {
			done[j.Name] = j.Done
		}
		if len(done) != 2 || !done[spent] || done[live] {
			t.Fatalf("stated %+v, want both GitHub runners, %s finished and %s not, and no forge runner", stated[0].Jobs, spent, live)
		}
		if _, err := jobs.Get(ctx, spent, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the spent runner is still there: %v", err)
		}
		for _, name := range []string{live, other} {
			if _, err := jobs.Get(ctx, name, metav1.GetOptions{}); err != nil {
				t.Fatalf("%s was deleted, though this pass never stated it finished: %v", name, err)
			}
		}

		reconcileGitHub(s, ctx, "hanzo", 3)
		if _, err := jobs.Get(ctx, spent, metav1.GetOptions{}); err != nil {
			t.Fatalf("the next reconcile started no runner under %s: %v", spent, err)
		}
	})
}

func TestGithubAppCachesClientAcrossTicks(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	t.Setenv("GITHUB_APP_ID", "12345")
	t.Setenv("GITHUB_APP_PRIVATE_KEY", string(pemBytes))
	t.Setenv("GITHUB_API_URL", "https://api.github.com")

	c1, b1, err := githubApp()
	if err != nil || c1 == nil || b1 != "https://api.github.com" {
		t.Fatalf("first githubApp(): client=%v base=%q err=%v", c1, b1, err)
	}
	c2, b2, err := githubApp()
	if err != nil || c2 != c1 || b2 != b1 {
		t.Fatalf("expected cached *http.Client reuse across ticks: c1=%p c2=%p err=%v", c1, c2, err)
	}

	// Changing GITHUB_API_URL must rebuild cleanly.
	t.Setenv("GITHUB_API_URL", "https://ghe.example.test/api/v3")
	c3, b3, err := githubApp()
	if err != nil || c3 == nil || c3 == c1 || b3 != "https://ghe.example.test/api/v3" {
		t.Fatalf("expected fresh client on env change: c1=%p c3=%p base=%q err=%v", c1, c3, b3, err)
	}
}
