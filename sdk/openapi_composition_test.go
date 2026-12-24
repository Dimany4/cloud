package cloud

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

type openapiTestIn struct {
	ID    string `json:"id"`
	Query string `query:"q"`
}

type openapiTestOut struct {
	OK    bool   `json:"ok"`
	Label string `json:"label"`
}

func TestUseAll_DisablesChildOpenAPIWhilePreservingHostOpenAPI(t *testing.T) {
	host := zip.New(zip.Config{
		AppName:               "host-test",
		Logger:                luxlog.Default(),
		DisableStartupMessage: true,
	})
	var capturedDef *zip.App
	specs := []Plugin{
		{
			Name:     "alpha",
			Required: true,
			Prefixes: []string{"/v1/alpha"},
			Use: func(r Router, _ Deps) error {
				capturedDef = r
				r.Get("/v1/alpha/items", func(context.Context, *openapiTestIn) (*openapiTestOut, error) {
					return &openapiTestOut{OK: true}, nil
				})
				return nil
			},
		},
		{
			Name:     "beta",
			Prefixes: []string{"/v1/beta"},
			Use: func(r Router, _ Deps) error {
				r.Post("/v1/beta/items", func(context.Context, *openapiTestIn) (*openapiTestOut, error) {
					return &openapiTestOut{OK: true}, nil
				})
				return nil
			},
		},
	}

	cfg := &Config{Brand: "hanzo"}
	if err := UseAll(host, specs, cfg, Deps{}); err != nil {
		t.Fatalf("UseAll: %v", err)
	}

	// Child def apps must NOT install /.well-known/openapi.json (eliminating duplicate ProjectOpenAPI heap).
	if capturedDef == nil {
		t.Fatal("expected alpha plugin router to be invoked")
	}
	if capturedDef.Declares("GET", zip.SpecPath) {
		t.Fatal("child composition app should not declare OpenAPI spec route")
	}

	// Outer host app STILL retains every composed typed operation and projects full OpenAPI spec.
	raw, err := json.Marshal(host.OpenAPISpec())
	if err != nil {
		t.Fatalf("marshal host OpenAPISpec: %v", err)
	}
	var doc struct {
		Paths map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal host OpenAPISpec: %v", err)
	}
	if _, ok := doc.Paths["/v1/alpha/items"]; !ok {
		t.Fatalf("host OpenAPISpec missing /v1/alpha/items: %v", doc.Paths)
	}
	if _, ok := doc.Paths["/v1/beta/items"]; !ok {
		t.Fatalf("host OpenAPISpec missing /v1/beta/items: %v", doc.Paths)
	}
}

func benchComposePlugins(b *testing.B, disableInnerOpenAPI bool) {
	b.Helper()
	b.ReportAllocs()
	for range b.N {
		routes := zip.New(zip.Config{
			AppName:               "routes",
			Logger:                luxlog.Default(),
			DisableStartupMessage: true,
			OpenAPI:               zip.OpenAPIConfig{Disabled: disableInnerOpenAPI},
		})
		for i := range 30 {
			name := fmt.Sprintf("svc%02d", i)
			prefix := "/v1/" + name
			def := zip.New(zip.Config{
				AppName:               name,
				Logger:                luxlog.Default(),
				DisableStartupMessage: true,
				MCP:                   zip.MCPConfig{Disabled: disableInnerOpenAPI},
				OpenAPI:               zip.OpenAPIConfig{Disabled: disableInnerOpenAPI},
			})
			for j := range 5 {
				p := fmt.Sprintf("%s/op%d", prefix, j)
				def.Post(p, func(context.Context, *openapiTestIn) (*openapiTestOut, error) {
					return &openapiTestOut{OK: true}, nil
				})
			}
			if err := held(def, []string{prefix}); err != nil {
				b.Fatal(err)
			}
			routes.Use(def)
		}
		edge := zip.New(zip.Config{
			AppName:               "edge",
			Logger:                luxlog.Default(),
			DisableStartupMessage: true,
			OpenAPI:               zip.OpenAPIConfig{Disabled: disableInnerOpenAPI},
		})
		edge.Use(routes)
		if err := edge.Build(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkComposeEmbedded_OpenAPIDisabledOnInnerLayers(b *testing.B) {
	benchComposePlugins(b, true)
}

func BenchmarkComposeEmbedded_LegacyInnerOpenAPIEnabled(b *testing.B) {
	benchComposePlugins(b, false)
}
