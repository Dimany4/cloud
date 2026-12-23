package deploy

import (
	"net/http"
	"net/http/httptest"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// The engine's calls carry the deploy account; the config they were made from, which the
// rest of the process uses, does not.
func TestEngineActsAsTheDeployAccount(t *testing.T) {
	var users []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		users = append(users, r.Header.Get("Impersonate-User"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ServiceList","metadata":{},"items":[]}`))
	}))
	defer api.Close()
	own := &rest.Config{Host: api.URL}
	services := schema.GroupVersionResource{Version: "v1", Resource: "services"}
	for _, cfg := range []*rest.Config{asEngineAccount(own), own} {
		c, err := dynamic.NewForConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Resource(services).Namespace("hanzo").List(t.Context(), metav1.ListOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if len(users) != 2 || users[0] != engineAccount || users[1] != "" {
		t.Fatalf("calls were made as %q, want the deploy account, then this process itself", users)
	}
}
