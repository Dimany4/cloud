package pubsub

import (
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	luxlog "lux.network/log"

	driverpubsub "hanzo.ai/cloud/internal/driver/pubsub"
	"hanzo.ai/cloud/sdk/bus"
	"hanzo.ai/pubsub/quasarha"
)

// generatePurePQTLSBundle mints an ephemeral Pure-PQ ML-DSA-65 CA + leaf cert
// for testing ML-KEM-1024 + ML-DSA-65 mTLS 1.3 without any committed fixtures.
func generatePurePQTLSBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA-65 CA key: %v", err)
	}
	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Pure-PQ ML-DSA-65 CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("sign CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}

	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA-65 leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "hanzo-pq-zap.internal"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost", "hanzo-pq-zap.internal", "pubsub"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatalf("sign leaf cert: %v", err)
	}
	leafPKCS8, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}

	writePEM := func(name, typ string, der []byte) {
		p := filepath.Join(dir, name)
		data := pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writePEM("ca.crt", "CERTIFICATE", caDER)
	writePEM("tls.crt", "CERTIFICATE", leafDER)
	writePEM("tls.key", "PRIVATE KEY", leafPKCS8)
	return dir
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTCPPort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestEmbeddedBrokerPurePQTLSAndInProcessAuth(t *testing.T) {
	tlsDir := generatePurePQTLSBundle(t)
	clientPort := freeTCPPort(t)
	storeDir := t.TempDir()

	confPath := filepath.Join(t.TempDir(), "server.conf")
	conf := fmt.Sprintf(`
server_name: test-cloud-pubsub
listen: 127.0.0.1:%d
max_payload: 8MB
allow_non_tls: false
jetstream {
  store_dir: %q
  max_file_store: 1GB
  max_memory_store: 64MB
}
accounts {
  hanzo {
    users: [{user: cloud, password: "test-secret-password"}]
    jetstream {
      max_file: 512MB
      max_mem: 32MB
    }
  }
}
`, clientPort, storeDir)
	if err := os.WriteFile(confPath, []byte(conf), 0o600); err != nil {
		t.Fatalf("write server.conf: %v", err)
	}

	srv = nil
	t.Setenv("CLOUD_PUBSUB_EMBED", "true")
	t.Setenv("CLOUD_PUBSUB_CONFIG", confPath)
	t.Setenv("CLOUD_PUBSUB_PQ_TLS", "true")
	t.Setenv("HANZO_PQ_TLS_DIR", tlsDir)
	t.Setenv("CLOUD_PUBSUB_HOST", "127.0.0.1")
	t.Setenv("CLOUD_PUBSUB_PORT", strconv.Itoa(clientPort))
	t.Setenv("CLOUD_PUBSUB_STORE_DIR", storeDir)
	t.Setenv("CLOUD_PUBSUB_URL", fmt.Sprintf("tls://cloud:test-secret-password@127.0.0.1:%d", clientPort))

	if err := Use(testApp(), testDeps()); err != nil {
		t.Fatalf("Use embedded Pure-PQ broker: %v", err)
	}
	t.Cleanup(func() { _ = Shutdown(context.Background()) })

	// 1. In-process connection via internal/driver/pubsub authenticates into account hanzo.
	ncInProc, err := driverpubsub.Conn()
	if err != nil {
		t.Fatalf("in-process driverpubsub.Conn: %v", err)
	}
	jsInProc, err := ncInProc.JetStream()
	if err != nil {
		t.Fatalf("in-process JetStream: %v", err)
	}
	if _, err := jsInProc.AddStream(&natsio.StreamConfig{
		Name:     "EMBED_PQ",
		Subjects: []string{"embed.pq.>"},
	}); err != nil {
		t.Fatalf("in-process AddStream: %v", err)
	}

	// 2. External Pure-PQ mTLS 1.3 client (STARTTLS) connects, publishes & receives.
	pqTLS, err := bus.TLSConfig(fmt.Sprintf("tls://127.0.0.1:%d", clientPort))
	if err != nil {
		t.Fatalf("bus.TLSConfig: %v", err)
	}
	ncStartTLS, err := natsio.Connect(
		fmt.Sprintf("tls://cloud:test-secret-password@127.0.0.1:%d", clientPort),
		natsio.Secure(pqTLS.Clone()),
	)
	if err != nil {
		t.Fatalf("external Pure-PQ STARTTLS connect: %v", err)
	}
	defer ncStartTLS.Close()

	// 3. External Pure-PQ mTLS 1.3 client (TLSHandshakeFirst) also negotiates cleanly.
	ncTLSFirst, err := natsio.Connect(
		fmt.Sprintf("tls://cloud:test-secret-password@127.0.0.1:%d", clientPort),
		natsio.Secure(pqTLS.Clone()),
		natsio.TLSHandshakeFirst(),
	)
	if err != nil {
		t.Fatalf("external Pure-PQ TLSHandshakeFirst connect: %v", err)
	}
	defer ncTLSFirst.Close()

	sub, err := ncTLSFirst.SubscribeSync("embed.pq.hello")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := ncTLSFirst.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("flush: %v", err)
	}
	jsExt, err := ncStartTLS.JetStream()
	if err != nil {
		t.Fatalf("external JetStream: %v", err)
	}
	if _, err := jsExt.Publish("embed.pq.hello", []byte("pure-pq-roundtrip")); err != nil {
		t.Fatalf("external JetStream publish: %v", err)
	}
	msg, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("receive message: %v", err)
	}
	if string(msg.Data) != "pure-pq-roundtrip" {
		t.Fatalf("payload mismatch: got %q", msg.Data)
	}

	// 4. Plaintext client MUST be rejected (AllowNonTLS=false).
	if ncPlain, err := natsio.Connect(
		fmt.Sprintf("nats://cloud:test-secret-password@127.0.0.1:%d", clientPort),
		natsio.Timeout(500*time.Millisecond),
		natsio.MaxReconnects(0),
	); err == nil {
		ncPlain.Close()
		t.Fatal("plaintext NATS connection succeeded against Pure-PQ broker")
	}
}

func TestEmbeddedBrokerThreeNodeJetStreamClusterPurePQ(t *testing.T) {
	tlsDir := generatePurePQTLSBundle(t)
	log := luxlog.New("test")

	clientPorts := [3]int{freeTCPPort(t), freeTCPPort(t), freeTCPPort(t)}
	clusterPorts := [3]int{freeTCPPort(t), freeTCPPort(t), freeTCPPort(t)}
	routes := strings.Join([]string{
		fmt.Sprintf("nats-route://127.0.0.1:%d", clusterPorts[0]),
		fmt.Sprintf("nats-route://127.0.0.1:%d", clusterPorts[1]),
		fmt.Sprintf("nats-route://127.0.0.1:%d", clusterPorts[2]),
	}, ",")

	t.Setenv("HANZO_PQ_TLS_DIR", tlsDir)
	t.Setenv("CLOUD_PUBSUB_PQ_TLS", "true")
	t.Setenv("CLOUD_PUBSUB_CLUSTER_NAME", "hanzo-pubsub-test")
	t.Setenv("CLOUD_PUBSUB_CLUSTER_HOST", "127.0.0.1")
	t.Setenv("CLOUD_PUBSUB_ROUTES", routes)
	t.Setenv("CLOUD_PUBSUB_TLS_SERVER_NAME", "hanzo-pq-zap.internal")

	var brokers [3]*embeddedBroker
	for i := 0; i < 3; i++ {
		t.Setenv("CLOUD_PUBSUB_CLUSTER_PORT", strconv.Itoa(clusterPorts[i]))
		t.Setenv("CLOUD_PUBSUB_HOST", "127.0.0.1")
		t.Setenv("CLOUD_PUBSUB_PORT", strconv.Itoa(clientPorts[i]))
		t.Setenv("CLOUD_PUBSUB_SERVER_NAME", fmt.Sprintf("cloud-pubsub-node-%d", i))
		t.Setenv("CLOUD_PUBSUB_STORE_DIR", t.TempDir())

		b, err := openClusterBroker(brokerParams{
			Host:       "127.0.0.1",
			Port:       clientPorts[i],
			ServerName: fmt.Sprintf("cloud-pubsub-node-%d", i),
			StoreDir:   t.TempDir(),
		}, log)
		if err != nil {
			t.Fatalf("start cluster node %d: %v", i, err)
		}
		brokers[i] = b
		idx := i
		t.Cleanup(func() { brokers[idx].Shutdown() })
	}

	// Wait for 3/3 full mesh route formation over Pure-PQ mTLS 1.3.
	deadline := time.Now().Add(15 * time.Second)
	for {
		ready := true
		for i := 0; i < 3; i++ {
			if brokers[i].NATS().NumRoutes() < 2 {
				ready = false
				break
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("3-node Pure-PQ cluster did not form: routes=[%d, %d, %d]",
				brokers[0].NATS().NumRoutes(), brokers[1].NATS().NumRoutes(), brokers[2].NATS().NumRoutes())
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Create R=3 JetStream stream on node 0, publish on node 1, read on node 2 over Pure-PQ mTLS 1.3.
	clientTLS, err := quasarha.LoadPQTLSConfig(quasarha.TLSFiles{
		CertFile:          filepath.Join(tlsDir, "tls.crt"),
		KeyFile:           filepath.Join(tlsDir, "tls.key"),
		CAFile:            filepath.Join(tlsDir, "ca.crt"),
		RequireClientCert: true,
		StrictPurePQ:      true,
	})
	if err != nil {
		t.Fatalf("load client Pure-PQ TLS: %v", err)
	}
	clientTLS.ServerName = "hanzo-pq-zap.internal"

	dialNode := func(i int) *natsio.Conn {
		nc, err := natsio.Connect(
			fmt.Sprintf("tls://127.0.0.1:%d", clientPorts[i]),
			natsio.Secure(clientTLS.Clone()),
			natsio.TLSHandshakeFirst(),
		)
		if err != nil {
			t.Fatalf("dial node %d: %v", i, err)
		}
		t.Cleanup(nc.Close)
		return nc
	}

	nc0, nc1, nc2 := dialNode(0), dialNode(1), dialNode(2)
	js0, err := nc0.JetStream()
	if err != nil {
		t.Fatalf("js0: %v", err)
	}
	// Wait for JetStream meta leader election across the 3-node Pure-PQ cluster.
	jsDeadline := time.Now().Add(30 * time.Second)
	for {
		_, err = js0.AddStream(&natsio.StreamConfig{
			Name:     "CLUSTER_R3",
			Subjects: []string{"cluster.r3.>"},
			Replicas: 3,
		}, natsio.MaxWait(2*time.Second))
		if err == nil {
			break
		}
		if time.Now().After(jsDeadline) {
			t.Fatalf("AddStream R=3 failed: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}

	js1, err := nc1.JetStream()
	if err != nil {
		t.Fatalf("js1: %v", err)
	}
	if _, err := js1.Publish("cluster.r3.ping", []byte("replicated-across-3-pods")); err != nil {
		t.Fatalf("publish on node 1: %v", err)
	}

	js2, err := nc2.JetStream()
	if err != nil {
		t.Fatalf("js2: %v", err)
	}
	sub, err := js2.SubscribeSync("cluster.r3.ping", natsio.DeliverAll())
	if err != nil {
		t.Fatalf("subscribe on node 2: %v", err)
	}
	msg, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("read on node 2: %v", err)
	}
	if string(msg.Data) != "replicated-across-3-pods" {
		t.Fatalf("unexpected payload on node 2: %q", msg.Data)
	}
}

func TestEmbeddedBrokerNativeHanzodQuasarHA(t *testing.T) {
	// Mock hanzod /v1/ha/leases API matching hanzoai/pubsub/quasarha.HanzodStore.
	var mu sync.Mutex
	var rev int64
	type leaseRec struct {
		modRev int64
		val    json.RawMessage
	}
	records := map[string]leaseRec{}

	hanzodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/ha/leases":
			key := r.URL.Query().Get("key")
			rec, ok := records[key]
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"exists": false, "mod_rev": 0, "key": key})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"exists": true, "mod_rev": rec.modRev, "key": key, "value": rec.val})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ha/leases/create":
			var body struct {
				Key   string          `json:"key"`
				Value json.RawMessage `json:"value"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if cur, exists := records[body.Key]; exists {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "exists": true, "mod_rev": cur.modRev, "key": body.Key, "value": cur.val})
				return
			}
			rev++
			records[body.Key] = leaseRec{modRev: rev, val: body.Value}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "exists": true, "mod_rev": rev, "key": body.Key, "value": body.Value})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ha/leases/cas":
			var body struct {
				Key            string          `json:"key"`
				ExpectedModRev int64           `json:"expected_mod_rev"`
				Value          json.RawMessage `json:"value"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			cur, exists := records[body.Key]
			if !exists || cur.modRev != body.ExpectedModRev {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "exists": exists, "mod_rev": cur.modRev, "key": body.Key, "value": cur.val})
				return
			}
			rev++
			records[body.Key] = leaseRec{modRev: rev, val: body.Value}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "exists": true, "mod_rev": rev, "key": body.Key, "value": body.Value})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer hanzodSrv.Close()

	probePort := freeTCPPort(t)
	clientPort := freeTCPPort(t)
	t.Setenv("CLOUD_PUBSUB_HA_ENABLED", "true")
	t.Setenv("HA_ENDPOINTS", hanzodSrv.URL)
	t.Setenv("CLOUD_PUBSUB_HA_NODE_ID", "cloud-pubsub-ha-test")
	t.Setenv("CLOUD_PUBSUB_HA_PROBE_ADDR", fmt.Sprintf("127.0.0.1:%d", probePort))
	t.Setenv("CLOUD_PUBSUB_HOST", "127.0.0.1")
	t.Setenv("CLOUD_PUBSUB_PORT", strconv.Itoa(clientPort))
	t.Setenv("CLOUD_PUBSUB_STORE_DIR", t.TempDir())

	b, err := openClusterBroker(brokerParams{
		Host:       "127.0.0.1",
		Port:       clientPort,
		ServerName: "cloud-pubsub-ha-test",
		StoreDir:   t.TempDir(),
	}, luxlog.New("test"))
	if err != nil {
		t.Fatalf("openClusterBroker with Quasar HA: %v", err)
	}
	defer b.Shutdown()

	// Verify /primary probe returns 200 OK once hanzod lease is acquired.
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/primary", probePort))
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("Quasar HA /primary probe never reached 200 OK")
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// Verify TLS CurveID is strictly pure MLKEM1024 on broker TLS config.
func TestBrokerPurePQTLSRejectsClassicalCurves(t *testing.T) {
	tlsDir := generatePurePQTLSBundle(t)
	t.Setenv("HANZO_PQ_TLS_DIR", tlsDir)
	cfg, err := quasarha.LoadPQTLSConfig(resolveBrokerTLSFiles())
	if err != nil {
		t.Fatalf("LoadPQTLSConfig: %v", err)
	}
	pure := quasarha.PurePQTLSConfig(cfg)
	if pure.MinVersion != tls.VersionTLS13 || pure.MaxVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 only, got %x..%x", pure.MinVersion, pure.MaxVersion)
	}
	if len(pure.CurvePreferences) != 1 || pure.CurvePreferences[0] != tls.MLKEM1024 {
		t.Fatalf("expected strictly [MLKEM1024], got %v", pure.CurvePreferences)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestZTLoopbackHostTransportRewritesZTHostHeader(t *testing.T) {
	var seenHost, seenURLHost string
	rt := &ztLoopbackHostTransport{
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seenHost = r.Host
			seenURLHost = r.URL.Host
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}),
	}
	req, err := http.NewRequest(http.MethodGet, "http://hanzod-ha.zt:3690/v1/ha/leases?key=%2Fhanzo%2Fha%2Fpubsub%2Fleader", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	if seenHost != "127.0.0.1:3690" {
		t.Fatalf("expected Host 127.0.0.1:3690, got %q", seenHost)
	}
	if seenURLHost != "hanzod-ha.zt:3690" {
		t.Fatalf("expected URL.Host preserved as hanzod-ha.zt:3690, got %q", seenURLHost)
	}
}
