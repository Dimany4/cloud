package cloudflare

import (
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	luxlog "lux.network/log"
	"zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
)

func TestEdgeRoutesViaEgressWithIAMJWTAndNoCFToken(t *testing.T) {
	var iamCalls atomic.Int32
	iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		iamCalls.Add(1)
		if r.URL.Path != "/v1/iam/oauth/token" {
			t.Errorf("iam path = %q, want /v1/iam/oauth/token", r.URL.Path)
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "hanzo-cloud" || pass != "egress-secret" {
			t.Errorf("iam basic auth = (%q, %q, %v)", user, pass, ok)
		}
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("resource") != "hanzo-egress" {
			t.Errorf("iam form = %v", r.Form)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "cf-egress-jwt-1",
			"expires_in":   300,
		})
	}))
	defer iamSrv.Close()

	var seen []string
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer cf-egress-jwt-1" {
			t.Errorf("Authorization = %q, want Bearer cf-egress-jwt-1", got)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		seen = append(seen, r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/route/cloudflare/client/v4/zones":
			name := r.URL.Query().Get("name")
			if name == "hanzo.app" {
				_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"zone-app"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/route/cloudflare/client/v4/zones/zone-app/purge_cache":
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"purge-1"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/route/cloudflare/client/v4/zones/zone-app/settings/email_obfuscation":
			_, _ = w.Write([]byte(`{"success":true,"result":{"value":"on"}}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/route/cloudflare/client/v4/zones/zone-app/settings/email_obfuscation":
			_, _ = w.Write([]byte(`{"success":true,"result":{"value":"off"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/route/cloudflare/client/v4/zones/zone-app/settings/rocket_loader":
			_, _ = w.Write([]byte(`{"success":true,"result":{"value":"off"}}`))
		default:
			t.Errorf("unexpected egress request: %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer egressSrv.Close()

	t.Setenv("CF_API_TOKEN", "")
	t.Setenv("CF_ZONE_ID", "")
	t.Setenv("HANZO_EGRESS_URL", egressSrv.URL)
	t.Setenv("HANZO_EGRESS_ENFORCE", "true")
	t.Setenv("EGRESS_IAM_URL", iamSrv.URL)
	t.Setenv("EGRESS_CLIENT_ID", "hanzo-cloud")
	t.Setenv("EGRESS_CLIENT_SECRET", "egress-secret")
	t.Setenv("EGRESS_AUDIENCE", "hanzo-egress")

	edge := New(luxlog.New("test"))
	defer edge.Stop()
	if !edge.Configured() {
		t.Fatal("edge.Configured() = false with HANZO_EGRESS_URL set, want true")
	}
	if err := edge.PurgeTags(context.Background(), "site-hanzo-demo"); err != nil {
		t.Fatalf("PurgeTags via egress failed: %v", err)
	}
	edge.EnsureVerbatim(context.Background())

	if iamCalls.Load() != 1 {
		t.Fatalf("iam token calls = %d, want 1 (cached)", iamCalls.Load())
	}
	if len(seen) < 5 {
		t.Fatalf("expected zone lookup + purge + settings calls via egress, got %v", seen)
	}
}

func TestEdgeEgressPurePQZAPTransport(t *testing.T) {
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cf-pq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	mkLeaf := func(cn string, eku x509.ExtKeyUsage) (certPEM, keyPEM []byte, tlsCert tls.Certificate) {
		k, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: cn},
			DNSNames:     []string{"localhost"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, k.Public(), caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyBytes, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBytes})
		pair, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatal(err)
		}
		return cPEM, kPEM, pair
	}

	_, _, srvPair := mkLeaf("egress-srv", x509.ExtKeyUsageServerAuth)
	cliCertPEM, cliKeyPEM, _ := mkLeaf("cloud-cli", x509.ExtKeyUsageClientAuth)

	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, cliCertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, cliKeyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	srvTLS := transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{srvPair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pqLn := tls.NewListener(rawLn, srvTLS)
	var gotPath, gotAuth string
	zapSrv := &zaphttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) {
			gotPath = string(ctx.Path())
			gotAuth = string(ctx.Request.Header.Peek("Authorization"))
			ctx.SetContentType("application/json")
			ctx.SetStatusCode(http.StatusOK)
			_, _ = ctx.WriteString(`{"success":true,"result":{"id":"pq-purge-1"}}`)
		},
	}
	go func() { _ = zapSrv.Serve(pqLn) }()
	defer func() {
		_ = zapSrv.Close()
		_ = pqLn.Close()
	}()

	t.Setenv("CF_API_TOKEN", "")
	t.Setenv("CF_ZONE_ID", "zone-pq")
	t.Setenv("HANZO_EGRESS_URL", "zap+pq://"+rawLn.Addr().String())
	t.Setenv("HANZO_EGRESS_ENFORCE", "true")
	t.Setenv("EGRESS_TOKEN", "pq-jwt-cf")
	t.Setenv("EGRESS_CLIENT_ID", "")
	t.Setenv("EGRESS_CLIENT_SECRET", "")
	t.Setenv("IAM_CLIENT_ID", "")
	t.Setenv("IAM_CLIENT_SECRET", "")
	t.Setenv("HANZO_ZAP_TLS_CERT", certPath)
	t.Setenv("HANZO_ZAP_TLS_KEY", keyPath)
	t.Setenv("HANZO_ZAP_TLS_CA", caPath)

	edge := New(luxlog.New("test"))
	defer edge.Stop()
	if err := edge.PurgeTags(context.Background(), "site-hanzo-pq"); err != nil {
		t.Fatalf("PurgeTags over Pure-PQ ZAP failed: %v", err)
	}
	if gotPath != "/v1/route/cloudflare/client/v4/zones/zone-pq/purge_cache" {
		t.Fatalf("ZAP path = %q, want /v1/route/cloudflare/client/v4/zones/zone-pq/purge_cache", gotPath)
	}
	if gotAuth != "Bearer pq-jwt-cf" {
		t.Fatalf("ZAP Authorization = %q, want Bearer pq-jwt-cf", gotAuth)
	}
}

func TestCloudflareEgress_ZTServiceParsingAndPurePQDial(t *testing.T) {
	for _, raw := range []string{
		"zt://egress",
		"zt://egress.zt",
		"zap+pq+zt://egress",
		"zap+purepq+zt://egress",
		"zap+zt://egress",
		"zap+pq://egress.zt",
		"zap+pq://egress.zt:9653",
	} {
		u, err := parseEgressBaseURL(raw)
		if err != nil {
			t.Errorf("parseEgressBaseURL(%q) unexpected error: %v", raw, err)
			continue
		}
		if !isZAPScheme(u.Scheme) {
			t.Errorf("isZAPScheme(%q) = false for %q", u.Scheme, raw)
		}
	}

	// Mint ML-DSA-65 mesh cert matching Secret/hanzo-pq-zap-tls (CN=hanzo-pq-zap.internal).
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "hanzo-pq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "hanzo-pq-zap.internal"},
		DNSNames:     []string{"hanzo-pq-zap.internal", "cloud"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyBytes, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: leafKeyBytes})
	meshPair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.key"), keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	srvTLS := transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{meshPair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pqLn := tls.NewListener(rawLn, srvTLS)
	var mu sync.Mutex
	var gotPath, gotAuth string
	zapSrv := &zaphttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) {
			mu.Lock()
			gotPath = string(ctx.Path())
			gotAuth = string(ctx.Request.Header.Peek("Authorization"))
			mu.Unlock()
			ctx.SetContentType("application/json")
			ctx.SetStatusCode(http.StatusOK)
			_, _ = ctx.WriteString(`{"success":true,"result":{"id":"zt-purge-1"}}`)
		},
	}
	go func() { _ = zapSrv.Serve(pqLn) }()
	defer func() {
		_ = zapSrv.Close()
		_ = pqLn.Close()
	}()

	t.Setenv("CF_API_TOKEN", "")
	t.Setenv("CF_ZONE_ID", "zone-zt")
	t.Setenv("HANZO_EGRESS_URL", "zt://egress")
	t.Setenv("HANZO_EGRESS_ENFORCE", "true")
	t.Setenv("EGRESS_TOKEN", "zt-jwt-cf")
	t.Setenv("EGRESS_CLIENT_ID", "")
	t.Setenv("EGRESS_CLIENT_SECRET", "")
	t.Setenv("IAM_CLIENT_ID", "")
	t.Setenv("IAM_CLIENT_SECRET", "")
	t.Setenv("EGRESS_TLS_CERT", "")
	t.Setenv("EGRESS_TLS_KEY", "")
	t.Setenv("EGRESS_TLS_CA", "")
	t.Setenv("HANZO_ZAP_TLS_CERT", "")
	t.Setenv("HANZO_ZAP_TLS_KEY", "")
	t.Setenv("HANZO_ZAP_TLS_CA", "")
	t.Setenv("HANZO_PQ_TLS_DIR", dir)

	if !EgressConfigured() || !EgressEnforced() {
		t.Fatalf("EgressConfigured=%v EgressEnforced=%v, want true/true for zt://egress", EgressConfigured(), EgressEnforced())
	}

	edge := New(luxlog.New("test"))
	defer edge.Stop()

	// Inject the mock ZT circuit dialer onto the Edge's egressRoundTripper.
	var dialMu sync.Mutex
	var dialed []string
	rt := edge.client.Transport.(*egressRoundTripper)
	rt.zapOnce.Do(func() {
		rt.zap = &purePQZAPTransport{
			pools: make(map[string]*zaphttp.Transport),
			ztDial: func(ctx context.Context, service string) (net.Conn, error) {
				dialMu.Lock()
				dialed = append(dialed, service)
				dialMu.Unlock()
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", rawLn.Addr().String())
			},
		}
	})

	if err := edge.PurgeTags(context.Background(), "site-hanzo-zt"); err != nil {
		t.Fatalf("PurgeTags over zt://egress failed: %v", err)
	}
	mu.Lock()
	p, a := gotPath, gotAuth
	mu.Unlock()
	if p != "/v1/route/cloudflare/client/v4/zones/zone-zt/purge_cache" {
		t.Fatalf("ZAP path = %q, want /v1/route/cloudflare/client/v4/zones/zone-zt/purge_cache", p)
	}
	if a != "Bearer zt-jwt-cf" {
		t.Fatalf("ZAP Authorization = %q, want Bearer zt-jwt-cf", a)
	}
	dialMu.Lock()
	gotDialed := append([]string(nil), dialed...)
	dialMu.Unlock()
	if len(gotDialed) != 1 || gotDialed[0] != "egress" {
		t.Fatalf("ztDial services = %v, want [egress]", gotDialed)
	}
}

type wrappedRT struct{ base http.RoundTripper }

func (w wrappedRT) RoundTrip(r *http.Request) (*http.Response, error) {
	return w.base.RoundTrip(r)
}

func TestEgressRoundTripper_WrappedDefaultTransportNoPanic(t *testing.T) {
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "egress-pq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyBytes, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPair, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: leafKeyBytes}),
	)
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{certPair},
	})
	srv.StartTLS()
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	t.Setenv("EGRESS_TLS_CA", caFile)
	t.Setenv("EGRESS_TLS_CERT", "")
	t.Setenv("EGRESS_TLS_KEY", "")
	t.Setenv("HANZO_ZAP_TLS_CA", "")
	t.Setenv("HANZO_ZAP_TLS_CERT", "")
	t.Setenv("HANZO_ZAP_TLS_KEY", "")

	prev := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = prev })
	http.DefaultTransport = wrappedRT{base: prev}

	rt := newEgressRoundTripper(nil)
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip with wrapped http.DefaultTransport failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// Classical/hybrid httptest.NewTLSServer must be rejected fail-closed.
	classical := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer classical.Close()
	reqClassical, _ := http.NewRequest(http.MethodGet, classical.URL, nil)
	if resp2, err := rt.RoundTrip(reqClassical); err == nil {
		_ = resp2.Body.Close()
		t.Fatal("expected classical/hybrid TLS egress server to be rejected fail-closed")
	}
}

func TestEgressDefaultPQTLSPathFallback(t *testing.T) {
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "egress-default-pq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyBytes, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: leafKeyBytes})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	for name, data := range map[string][]byte{"ca.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(dir))
	for _, k := range []string{
		"EGRESS_TLS_CA", "EGRESS_TLS_CERT", "EGRESS_TLS_KEY", "EGRESS_TLS_SERVER_NAME",
		"HANZO_ZAP_TLS_CA", "HANZO_ZAP_TLS_CERT", "HANZO_ZAP_TLS_KEY", "HANZO_ZAP_TLS_SERVER_NAME",
		"HANZO_PQ_TLS_DIR",
	} {
		t.Setenv(k, "")
	}

	// 1. HTTPS egress falls back cleanly to fabric.DefaultPQTLSPath with zero TLS env vars.
	tlsCfg, err := egressHTTPTLSConfig()
	if err != nil {
		t.Fatalf("egressHTTPTLSConfig default fallback: %v", err)
	}
	if tlsCfg == nil || len(tlsCfg.Certificates) != 1 || tlsCfg.RootCAs == nil {
		t.Fatalf("expected Pure-PQ mTLS config from default path, got %+v", tlsCfg)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	srvTLS := transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pqLn := tls.NewListener(rawLn, srvTLS)
	zapSrv := &zaphttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(http.StatusOK)
			_, _ = ctx.WriteString(`{"success":true,"result":{"id":"default-pq"}}`)
		},
	}
	go func() { _ = zapSrv.Serve(pqLn) }()
	defer func() {
		_ = zapSrv.Close()
		_ = pqLn.Close()
	}()

	// 2. ZAP egress also auto-loads from fabric.DefaultPQTLSPath with zero TLS env vars.
	rt := newEgressRoundTripper(nil)
	req, err := http.NewRequest(http.MethodPost, "zap+pq://"+rawLn.Addr().String()+"/v1/route/cloudflare/client/v4/zones/z/purge_cache", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("ZAP RoundTrip with default PQ TLS path failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// 3. Absent default dir returns (nil, nil) for HTTP and fails closed for ZAP.
	missing := filepath.Join(t.TempDir(), "absent")
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(missing))
	cfg, err := egressHTTPTLSConfig()
	if err != nil || cfg != nil {
		t.Fatalf("absent default dir: got (%v, %v), want (nil, nil)", cfg, err)
	}
	z := &purePQZAPTransport{pools: make(map[string]*zaphttp.Transport)}
	if _, err := z.dialPurePQZAP(context.Background(), "tcp", rawLn.Addr().String(), ""); err == nil {
		t.Fatal("expected ZAP dial to fail closed when default PQ TLS dir is absent")
	}
}
