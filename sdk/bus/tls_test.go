package bus

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	cloudzt "hanzo.ai/cloud/sdk/zt"
)

func generateMLDSA65Bundle(t *testing.T, dnsNames []string) (dir, certPath, keyPath, caPath string) {
	t.Helper()
	dir = t.TempDir()

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA-65 CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test PQ ML-DSA-65 CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA-65 leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "hanzo-pq-zap.internal"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     dnsNames,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	caPath = filepath.Join(dir, "ca.crt")
	certPath = filepath.Join(dir, "tls.crt")
	keyPath = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, leafPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, certPath, keyPath, caPath
}

func TestTLSConfigPlaintextReturnsNil(t *testing.T) {
	t.Setenv(envZAPRequirePQ, "")
	t.Setenv(envZAPTLSCert, "")
	t.Setenv(envZAPTLSKey, "")
	t.Setenv(envZAPTLSCA, "")
	t.Setenv(envPQTLSDIR, "")

	cfg, err := TLSConfig("nats://127.0.0.1:4222")
	if err != nil {
		t.Fatalf("TLSConfig plaintext error: %v", err)
	}
	if cfg != nil {
		t.Fatalf("expected nil TLSConfig for plaintext nats://, got %+v", cfg)
	}
}

func TestTLSConfigPartialCertFailsClosed(t *testing.T) {
	t.Setenv(envZAPTLSCert, "/nonexistent/tls.crt")
	t.Setenv(envZAPTLSKey, "")
	t.Setenv(envZAPTLSCA, "")
	t.Setenv(envPQTLSDIR, "")

	if _, err := TLSConfig("tls://pubsub.hanzo.svc:4222"); err == nil {
		t.Fatal("expected partial TLS config to fail closed")
	}
}

func TestTLSConfigPurePQMLKEMHandshakeAndRejectClassical(t *testing.T) {
	dir, certPath, keyPath, caPath := generateMLDSA65Bundle(t, []string{"localhost", "pubsub.hanzo.svc"})
	t.Setenv(envZAPTLSCert, "")
	t.Setenv(envZAPTLSKey, "")
	t.Setenv(envZAPTLSCA, "")
	t.Setenv(envPQTLSDIR, dir)

	cliCfg, err := TLSConfig("tls://cloud:secret@pubsub.hanzo.svc:4222")
	if err != nil {
		t.Fatalf("TLSConfig from HANZO_PQ_TLS_DIR: %v", err)
	}
	if cliCfg == nil {
		t.Fatal("expected non-nil TLSConfig for tls:// URL")
	}
	if cliCfg.MinVersion != tls.VersionTLS13 || cliCfg.MaxVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 pin, got min=%x max=%x", cliCfg.MinVersion, cliCfg.MaxVersion)
	}

	srvCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	// 1. Pure-PQ MLKEM1024 + ML-DSA-65 mTLS server succeeds.
	srvCfg := &tls.Config{
		Certificates:     []tls.Certificate{srvCert},
		ClientCAs:        caPool,
		ClientAuth:       tls.RequireAndVerifyClientCert,
		MinVersion:       tls.VersionTLS13,
		MaxVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.MLKEM1024},
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		done <- c.(*tls.Conn).Handshake()
	}()

	dialCfg := cliCfg.Clone()
	dialCfg.ServerName = "pubsub.hanzo.svc"
	conn, err := tls.Dial("tcp", ln.Addr().String(), dialCfg)
	if err != nil {
		t.Fatalf("PQ TLS 1.3 mTLS dial failed: %v", err)
	}
	st := conn.ConnectionState()
	conn.Close()
	if err := <-done; err != nil {
		t.Fatalf("server handshake error: %v", err)
	}
	if st.Version != tls.VersionTLS13 || !IsPQCurve(st.CurveID) {
		t.Fatalf("expected TLS 1.3 + PQ curve, got version=%x curve=%v", st.Version, st.CurveID)
	}

	// 2. Classical-only X25519 server is rejected fail-closed.
	classicalSrv := &tls.Config{
		Certificates:     []tls.Certificate{srvCert},
		MinVersion:       tls.VersionTLS13,
		MaxVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519},
	}
	ln2, err := tls.Listen("tcp", "127.0.0.1:0", classicalSrv)
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	go func() {
		if c, err := ln2.Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	if c, err := tls.Dial("tcp", ln2.Addr().String(), dialCfg); err == nil {
		c.Close()
		t.Fatal("expected classical-only X25519 server to be rejected fail-closed")
	}

	// 3. Hybrid X25519MLKEM768-only server is also rejected fail-closed (Pure-PQ MLKEM1024 only).
	hybridSrv := &tls.Config{
		Certificates:     []tls.Certificate{srvCert},
		MinVersion:       tls.VersionTLS13,
		MaxVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
	}
	ln3, err := tls.Listen("tcp", "127.0.0.1:0", hybridSrv)
	if err != nil {
		t.Fatal(err)
	}
	defer ln3.Close()
	go func() {
		if c, err := ln3.Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	if c, err := tls.Dial("tcp", ln3.Addr().String(), dialCfg); err == nil {
		c.Close()
		t.Fatal("expected hybrid X25519MLKEM768-only server to be rejected fail-closed")
	}
}

func TestTLSConfig_DefaultPQTLSPathFallback(t *testing.T) {
	dir, certPath, keyPath, caPath := generateMLDSA65Bundle(t, []string{"localhost", "pubsub.hanzo.svc"})
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(dir))
	t.Setenv(envZAPRequirePQ, "")
	t.Setenv(envZAPTLSCert, "")
	t.Setenv(envZAPTLSKey, "")
	t.Setenv(envZAPTLSCA, "")
	t.Setenv(envPQTLSDIR, "")

	cliCfg, err := TLSConfig("tls://pubsub.hanzo.svc:4222")
	if err != nil {
		t.Fatalf("TLSConfig zero-env DefaultPQTLSPath fallback: %v", err)
	}
	if cliCfg == nil || len(cliCfg.Certificates) != 1 || cliCfg.RootCAs == nil {
		t.Fatalf("expected full Pure-PQ mTLS config from DefaultPQTLSPath, got %+v", cliCfg)
	}

	// Prove full Pure-PQ MLKEM1024 mTLS handshake succeeds with zero TLS env vars.
	srvCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates:     []tls.Certificate{srvCert},
		ClientCAs:        caPool,
		ClientAuth:       tls.RequireAndVerifyClientCert,
		MinVersion:       tls.VersionTLS13,
		MaxVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.MLKEM1024},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		done <- c.(*tls.Conn).Handshake()
	}()

	dialCfg := cliCfg.Clone()
	dialCfg.ServerName = "pubsub.hanzo.svc"
	conn, err := tls.Dial("tcp", ln.Addr().String(), dialCfg)
	if err != nil {
		t.Fatalf("zero-env PQ TLS dial failed: %v", err)
	}
	st := conn.ConnectionState()
	conn.Close()
	if err := <-done; err != nil {
		t.Fatalf("server handshake: %v", err)
	}
	if st.Version != tls.VersionTLS13 || !IsPQCurve(st.CurveID) {
		t.Fatalf("expected TLS 1.3 + MLKEM1024, got version=%x curve=%v", st.Version, st.CurveID)
	}

	// Partial keypair in DefaultPQTLSPath MUST fail closed.
	partialDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(partialDir, "tls.crt"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(partialDir))
	if _, err := TLSConfig("tls://pubsub.hanzo.svc:4222"); err == nil {
		t.Fatal("expected partial keypair in DefaultPQTLSPath to fail closed")
	}
}
