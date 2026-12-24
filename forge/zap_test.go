// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package forge

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	"zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
)

type forgeTestPKI struct {
	dir        string
	caFile     string
	certFile   string
	keyFile    string
	serverTLS  *tls.Config
	caPool     *x509.CertPool
	clientCert tls.Certificate
}

func makeForgeMLDSA65PKI(t *testing.T) forgeTestPKI {
	t.Helper()
	dir := t.TempDir()

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa.GenerateKey(CA): %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "forge-zap-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("CreateCertificate(CA): %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("ParseCertificate(CA): %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	signLeaf := func(serial int64, cn string, usage x509.ExtKeyUsage) ([]byte, []byte, tls.Certificate) {
		key, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatalf("mldsa.GenerateKey(%s): %v", cn, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			DNSNames:     []string{"localhost", "git.hanzo.svc.cluster.local", "hanzo-pq-zap.internal"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, key.Public(), caKey)
		if err != nil {
			t.Fatalf("CreateCertificate(%s): %v", cn, err)
		}
		pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatalf("MarshalPKCS8PrivateKey(%s): %v", cn, err)
		}
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
		pair, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatalf("X509KeyPair(%s): %v", cn, err)
		}
		return cPEM, kPEM, pair
	}

	_, _, sPair := signLeaf(2, "git-server", x509.ExtKeyUsageServerAuth)
	cCertPEM, cKeyPEM, cPair := signLeaf(3, "cloud-client", x509.ExtKeyUsageClientAuth)

	certFile := filepath.Join(dir, "tls.crt")
	keyFile := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, cCertPEM, 0o600); err != nil {
		t.Fatalf("write tls.crt: %v", err)
	}
	if err := os.WriteFile(keyFile, cKeyPEM, 0o600); err != nil {
		t.Fatalf("write tls.key: %v", err)
	}

	serverTLS := transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{sPair},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
		NextProtos:   []string{zapStreamALPN},
	})

	return forgeTestPKI{
		dir:        dir,
		caFile:     caFile,
		certFile:   certFile,
		keyFile:    keyFile,
		serverTLS:  serverTLS,
		caPool:     caPool,
		clientCert: cPair,
	}
}

func makeForgeP256Bundle(t *testing.T) (certFile, keyFile, caFile string, pair tls.Certificate) {
	t.Helper()
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "classical-p256"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatalf("CreateCertificate(P256): %v", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey(P256): %v", err)
	}
	cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	kPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	certFile = filepath.Join(dir, "tls.crt")
	keyFile = filepath.Join(dir, "tls.key")
	caFile = filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(certFile, cPEM, 0o600)
	_ = os.WriteFile(keyFile, kPEM, 0o600)
	_ = os.WriteFile(caFile, cPEM, 0o600)
	pair, err = tls.X509KeyPair(cPEM, kPEM)
	if err != nil {
		t.Fatalf("X509KeyPair(P256): %v", err)
	}
	return certFile, keyFile, caFile, pair
}

type countingAcceptLn struct {
	net.Listener
	accepts atomic.Int64
	mu      sync.Mutex
	conns   []net.Conn
}

func (l *countingAcceptLn) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *countingAcceptLn) dropAll() {
	l.mu.Lock()
	conns := l.conns
	l.conns = nil
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func startPurePQZAPForgeMuxServer(t *testing.T, pki forgeTestPKI, handler func(req *fasthttp.Request, s transport.Stream)) (string, *countingAcceptLn) {
	t.Helper()
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	cln := &countingAcceptLn{Listener: transport.WrapPurePQListener(rawLn, pki.serverTLS)}
	srv := transport.ServeStream(cln, nil, func(method uint32, init []byte, s transport.Stream) {
		if method != zapStreamMethodHTTP {
			return
		}
		var req fasthttp.Request
		if err := zaphttp.UnmarshalRequest(init, &req); err != nil {
			return
		}
		handler(&req, s)
	})
	t.Cleanup(func() {
		_ = srv.Close()
		_ = cln.Close()
	})
	return rawLn.Addr().String(), cln
}

func makeMiniTarGz(t *testing.T, name, content string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	hdr := &tar.Header{
		Name: "repo/" + name,
		Mode: 0o644,
		Size: int64(len(content)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func setForgeZAPEnv(t *testing.T, cert, key, ca string) {
	t.Helper()
	t.Setenv("FORGE_ZAP_TLS_CERT", cert)
	t.Setenv("FORGE_ZAP_TLS_KEY", key)
	t.Setenv("FORGE_ZAP_TLS_CA", ca)
	t.Setenv("HANZO_ZAP_TLS_CERT", "")
	t.Setenv("HANZO_ZAP_TLS_KEY", "")
	t.Setenv("HANZO_ZAP_TLS_CA", "")
	t.Setenv("HANZO_PQ_TLS_DIR", "")
	t.Setenv("FORGE_ZAP_TLS_SERVER_NAME", "")
	t.Setenv("HANZO_ZAP_TLS_SERVER_NAME", "")
}

func TestForgeClient_PurePQZAP_50ConcurrentReuseStripedLanes(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)
	archiveBytes := makeMiniTarGz(t, "README.md", "pure-pq-forge-stream")

	addr, cln := startPurePQZAPForgeMuxServer(t, pki, func(req *fasthttp.Request, s transport.Stream) {
		if string(req.Header.Peek("Authorization")) != "Bearer machine-jwt" {
			var resp fasthttp.Response
			resp.SetStatusCode(fasthttp.StatusUnauthorized)
			if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
				_ = s.Send(frame)
			}
			return
		}
		path := string(req.URI().Path())
		var resp fasthttp.Response
		resp.SetStatusCode(fasthttp.StatusOK)

		switch path {
		case "/v1/repos/hanzoai/cloud":
			resp.Header.SetContentType("application/json")
			resp.SetBodyString(`{"name":"cloud","full_name":"hanzoai/cloud","default_branch":"main"}`)
			if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
				_ = s.Send(frame)
			}
		case "/v1/repos/hanzoai/cloud/archive/main.tar.gz":
			resp.Header.SetContentType("application/gzip")
			head, err := zaphttp.MarshalResponseHead(&resp)
			if err != nil {
				return
			}
			if err := s.Send(head); err != nil {
				return
			}
			mid := len(archiveBytes) / 2
			_ = s.Send(archiveBytes[:mid])
			_ = s.Send(archiveBytes[mid:])
		default:
			resp.SetStatusCode(fasthttp.StatusNotFound)
			if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
				_ = s.Send(frame)
			}
		}
	})

	setForgeZAPEnv(t, pki.certFile, pki.keyFile, pki.caFile)
	t.Cleanup(func() { _ = defaultZAPTransport.Close() })

	// Reset shared transport for clean handshake & TLS load accounting.
	_ = defaultZAPTransport.Close()
	beforeLoads := defaultZAPTransport.tlsLoads.Load()

	client, err := New("zap+pq://"+addr, "machine-jwt")
	if err != nil {
		t.Fatalf("New(zap+pq://): %v", err)
	}

	const concurrency = 50
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if idx%5 == 0 {
				// Exercise streaming archive read through Client.open.
				resp, oerr := client.As("alice").open(ctx, "/repos/hanzoai/cloud/archive/main.tar.gz", nil, "application/gzip")
				if oerr != nil {
					errCh <- fmt.Errorf("req %d archive open: %w", idx, oerr)
					return
				}
				got, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr != nil || !bytes.Equal(got, archiveBytes) {
					errCh <- fmt.Errorf("req %d archive body mismatch: len=%d err=%v", idx, len(got), rerr)
				}
				return
			}
			repo, rerr := client.As("alice").Repo(ctx, "hanzoai", "cloud")
			if rerr != nil {
				errCh <- fmt.Errorf("req %d Repo: %w", idx, rerr)
				return
			}
			if repo.FullName != "hanzoai/cloud" || repo.Branch != "main" {
				errCh <- fmt.Errorf("req %d unexpected repo: %+v", idx, repo)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	wantMax := int64(transport.DefaultLanes())
	if accepts := cln.accepts.Load(); accepts < 1 || accepts > wantMax {
		t.Fatalf("50 concurrent forge.Client calls used %d Pure-PQ handshakes, want in [1, %d]", accepts, wantMax)
	}
	if loads := defaultZAPTransport.tlsLoads.Load() - beforeLoads; loads != 1 {
		t.Fatalf("cached TLS config loaded %d times across 50 concurrent calls, want 1", loads)
	}

	// Peer drop -> automatic transparent reconnect on next call.
	beforeDrop := cln.accepts.Load()
	cln.dropAll()
	time.Sleep(25 * time.Millisecond)

	repo, err := client.Machine().Repo(context.Background(), "hanzoai", "cloud")
	if err != nil {
		t.Fatalf("Repo after peer drop: %v", err)
	}
	if repo.FullName != "hanzoai/cloud" {
		t.Fatalf("unexpected repo after reconnect: %+v", repo)
	}
	if after := cln.accepts.Load(); after <= beforeDrop {
		t.Fatalf("expected reconnect handshakes > %d, got %d", beforeDrop, after)
	}
}

func TestForgeClient_PurePQZAP_LegacyFrameEndDrainReusesConn(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)

	// Legacy zap-proto.io/http server (Pure-PQ mTLS 1.3 without ALPN "zap-stream/1")
	// returning streamed FrameResponseHead + FrameData + FrameEnd responses.
	legacyTLS := pki.serverTLS.Clone()
	legacyTLS.NextProtos = nil

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	cln := &countingAcceptLn{Listener: transport.WrapPurePQListener(rawLn, legacyTLS)}
	zsrv := &zaphttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.SetContentType("application/json")
			ctx.SetBodyStreamWriter(func(w *bufio.Writer) {
				_, _ = w.WriteString(`{"name":"cloud","full_name":"hanzoai/cloud"}`)
				_ = w.Flush()
			})
		},
	}
	go func() { _ = zsrv.Serve(cln) }()
	t.Cleanup(func() {
		_ = zsrv.Close()
		_ = cln.Close()
	})

	setForgeZAPEnv(t, pki.certFile, pki.keyFile, pki.caFile)
	tr := NewPurePQZAPTransport()
	t.Cleanup(func() { _ = tr.Close() })

	client, err := New("zap+pq://"+rawLn.Addr().String(), "machine-jwt")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	client.http = &http.Client{Timeout: 10 * time.Second, Transport: tr}

	// json.NewDecoder stops reading at '}' without calling an extra Read() for
	// FrameEnd; zapStreamBody.Close() MUST drain FrameEnd so the single Pure-PQ
	// connection stays pooled across all 10 sequential requests.
	for i := 0; i < 10; i++ {
		repo, err := client.Machine().Repo(context.Background(), "hanzoai", "cloud")
		if err != nil {
			t.Fatalf("iter %d Repo: %v", i, err)
		}
		if repo.FullName != "hanzoai/cloud" {
			t.Fatalf("iter %d unexpected repo: %+v", i, repo)
		}
	}

	if accepts := cln.accepts.Load(); accepts != 1 {
		t.Fatalf("10 streamed legacy ZAP calls used %d handshakes, want 1 (FrameEnd drain must pool conn)", accepts)
	}
}

func TestForgeClient_PurePQZAP_RejectsClassicalAndPlaintextDowngrade(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)
	p256Cert, p256Key, p256CA, p256Pair := makeForgeP256Bundle(t)

	// 1. Classical P-256 TLS server MUST be rejected on both zap+pq:// and zap://.
	classicalLn, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates:     []tls.Certificate{p256Pair},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.CurveP256},
		NextProtos:       []string{zapStreamALPN},
	})
	if err != nil {
		t.Fatalf("tls.Listen(P256): %v", err)
	}
	defer classicalLn.Close()
	go func() {
		for {
			c, err := classicalLn.Accept()
			if err != nil {
				return
			}
			go func(nc net.Conn) {
				defer nc.Close()
				_ = nc.(*tls.Conn).Handshake()
			}(c)
		}
	}()

	// 2. Hybrid X25519MLKEM768-only server MUST be rejected (Pure-PQ requires MLKEM1024).
	hybridTLS := pki.serverTLS.Clone()
	hybridTLS.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	hybridTLS.VerifyConnection = nil
	hybridLn, err := tls.Listen("tcp", "127.0.0.1:0", hybridTLS)
	if err != nil {
		t.Fatalf("tls.Listen(hybrid): %v", err)
	}
	defer hybridLn.Close()
	go func() {
		for {
			c, err := hybridLn.Accept()
			if err != nil {
				return
			}
			go func(nc net.Conn) {
				defer nc.Close()
				_ = nc.(*tls.Conn).Handshake()
			}(c)
		}
	}()

	// 3. Plaintext HTTP/TCP server MUST be rejected on both zap+pq:// and zap://.
	plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"name":"cloud"}`))
	}))
	defer plainSrv.Close()
	plainAddr := strings.TrimPrefix(plainSrv.URL, "http://")

	setForgeZAPEnv(t, pki.certFile, pki.keyFile, pki.caFile)

	for _, scheme := range []string{"zap+pq://", "zap://"} {
		for name, target := range map[string]string{
			"classical-P256":  classicalLn.Addr().String(),
			"hybrid-MLKEM768": hybridLn.Addr().String(),
			"plaintext-HTTP":  plainAddr,
		} {
			t.Run(scheme+name, func(t *testing.T) {
				tr := NewPurePQZAPTransport()
				defer func() { _ = tr.Close() }()
				c, err := New(scheme+target, "machine-jwt")
				if err != nil {
					t.Fatalf("New(%s%s): %v", scheme, target, err)
				}
				c.http = &http.Client{Timeout: 3 * time.Second, Transport: tr}
				if _, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud"); err == nil {
					t.Fatalf("%s against %s MUST fail closed, got nil error", scheme, name)
				}
			})
		}
	}

	// 4. Classical P-256 client certificate MUST be rejected with ErrPurePQRequired.
	setForgeZAPEnv(t, p256Cert, p256Key, p256CA)
	trP256 := NewPurePQZAPTransport()
	defer func() { _ = trP256.Close() }()
	c, err := New("zap+pq://"+classicalLn.Addr().String(), "machine-jwt")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.http = &http.Client{Timeout: 3 * time.Second, Transport: trP256}
	if _, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud"); !errors.Is(err, transport.ErrPurePQRequired) {
		t.Fatalf("P-256 client cert err = %v, want ErrPurePQRequired", err)
	}

	// 5. Missing client TLS material MUST fail closed with ErrPurePQRequired.
	setForgeZAPEnv(t, "", "", "")
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(filepath.Join(t.TempDir(), "missing")))
	trEmpty := NewPurePQZAPTransport()
	defer func() { _ = trEmpty.Close() }()
	c.http = &http.Client{Timeout: 3 * time.Second, Transport: trEmpty}
	if _, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud"); !errors.Is(err, transport.ErrPurePQRequired) {
		t.Fatalf("missing TLS material err = %v, want ErrPurePQRequired", err)
	}
}

func TestForgeClient_DefaultPQTLSPathFallback(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)
	addr, cln := startPurePQZAPForgeMuxServer(t, pki, func(req *fasthttp.Request, s transport.Stream) {
		var resp fasthttp.Response
		resp.SetStatusCode(fasthttp.StatusOK)
		resp.Header.SetContentType("application/json")
		resp.SetBodyString(`{"name":"cloud","full_name":"hanzoai/cloud","default_branch":"main"}`)
		if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
			_ = s.Send(frame)
		}
	})

	setForgeZAPEnv(t, "", "", "")
	t.Cleanup(cloudzt.SetDefaultPQTLSPathForTest(pki.dir))

	tr := NewPurePQZAPTransport()
	defer func() { _ = tr.Close() }()
	c, err := New("zap+pq://"+addr, "machine-jwt")
	if err != nil {
		t.Fatalf("New(zap+pq://): %v", err)
	}
	c.http = &http.Client{Timeout: 5 * time.Second, Transport: tr}

	repo, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud")
	if err != nil {
		t.Fatalf("Repo over zero-env DefaultPQTLSPath: %v", err)
	}
	if repo.FullName != "hanzoai/cloud" || repo.Branch != "main" {
		t.Fatalf("unexpected repo: %+v", repo)
	}
	if accepts := cln.accepts.Load(); accepts < 1 {
		t.Fatalf("expected >=1 Pure-PQ handshake, got %d", accepts)
	}
}

func TestSource_ZAPEndpoint_PreservesPublicOriginAndAudience(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)

	// Fake IAM server for workload token minting.
	iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("resource") != "https://factory.hanzo.test" {
			http.Error(w, "wrong audience: "+r.Form.Get("resource"), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": machineJWT,
			"token_type":   "Bearer",
			"expires_in":   3600,
			"scope":        r.Form.Get("scope"),
		})
	}))
	defer iamSrv.Close()
	nativeWorkload(t, iamSrv.URL)

	var seenHosts sync.Map
	addr, cln := startPurePQZAPForgeMuxServer(t, pki, func(req *fasthttp.Request, s transport.Stream) {
		path := string(req.URI().Path())
		seenHosts.Store(path, string(req.Host()))
		var resp fasthttp.Response
		resp.SetStatusCode(fasthttp.StatusOK)
		resp.Header.SetContentType("application/json")
		switch path {
		case "/v1/identity-authority":
			body, _ := json.Marshal(map[string]any{
				"authority": "hanzo-iam",
				"issuer":    iamSrv.URL,
				"audience":  "https://factory.hanzo.test",
			})
			resp.SetBodyRaw(body)
		case "/v1/repos/hanzoai/cloud":
			resp.SetBodyString(`{"name":"cloud","full_name":"hanzoai/cloud"}`)
		default:
			resp.SetStatusCode(fasthttp.StatusNotFound)
		}
		if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
			_ = s.Send(frame)
		}
	})

	setForgeZAPEnv(t, pki.certFile, pki.keyFile, pki.caFile)
	t.Setenv(ZAPEndpointEnv, "zap+pq://"+addr)
	t.Cleanup(func() { _ = defaultZAPTransport.Close() })
	_ = defaultZAPTransport.Close()

	src := &Source{Host: "https://factory.hanzo.test"}
	c, err := src.Client(context.Background(), &pinOnly{}, "api.hanzo.ai")
	if err != nil {
		t.Fatalf("Source.Client over ZAPEndpoint: %v", err)
	}
	if c.Host() != "factory.hanzo.test" || c.Origin() != "https://factory.hanzo.test" {
		t.Fatalf("public origin drifted: host=%q origin=%q", c.Host(), c.Origin())
	}

	repo, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud")
	if err != nil {
		t.Fatalf("Repo over ZAPEndpoint: %v", err)
	}
	if repo.FullName != "hanzoai/cloud" {
		t.Fatalf("unexpected repo: %+v", repo)
	}

	for _, path := range []string{"/v1/identity-authority", "/v1/repos/hanzoai/cloud"} {
		v, ok := seenHosts.Load(path)
		if !ok || v != "factory.hanzo.test" {
			t.Fatalf("path %s Host header = %v, want factory.hanzo.test", path, v)
		}
	}
	if accepts := cln.accepts.Load(); accepts < 1 || accepts > int64(transport.DefaultLanes()) {
		t.Fatalf("ZAPEndpoint handshakes = %d, want in [1, %d]", accepts, transport.DefaultLanes())
	}

	// Non-ZAP CLOUD_FORGE_ZAP_ENDPOINT (e.g. http://) MUST fail closed.
	t.Setenv(ZAPEndpointEnv, "http://git.hanzo.svc.cluster.local:3000")
	badSrc := &Source{Host: "https://factory.hanzo.test"}
	if _, err := badSrc.Client(context.Background(), &pinOnly{}, "api.hanzo.ai"); err == nil {
		t.Fatal("non-ZAP CLOUD_FORGE_ZAP_ENDPOINT=http:// MUST fail closed")
	}
}

func TestPurePQZAPTransport_RejectsInjectedInsecureSkipVerify(t *testing.T) {
	pki := makeForgeMLDSA65PKI(t)
	addr, cln := startPurePQZAPForgeMuxServer(t, pki, func(req *fasthttp.Request, s transport.Stream) {
		var resp fasthttp.Response
		resp.SetStatusCode(fasthttp.StatusOK)
		resp.SetBodyString(`{"name":"cloud","full_name":"hanzoai/cloud"}`)
		if frame, err := zaphttp.MarshalResponse(&resp); err == nil {
			_ = s.Send(frame)
		}
	})

	tr := NewPurePQZAPTransport()
	tr.tlsConfig = &tls.Config{
		Certificates:       []tls.Certificate{pki.clientCert},
		RootCAs:            pki.caPool,
		InsecureSkipVerify: true,
	}
	defer func() { _ = tr.Close() }()

	if _, err := tr.hardenInjectedTLS(addr); err == nil || !strings.Contains(err.Error(), "refusing InsecureSkipVerify on Pure-PQ ZAP transport") {
		t.Fatalf("hardenInjectedTLS(InsecureSkipVerify=true) err = %v, want refusing InsecureSkipVerify error", err)
	}

	c, err := New("zap+pq://"+addr, "machine-jwt")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.http = &http.Client{Timeout: 3 * time.Second, Transport: tr}
	if _, err := c.Machine().Repo(context.Background(), "hanzoai", "cloud"); err == nil || !strings.Contains(err.Error(), "refusing InsecureSkipVerify on Pure-PQ ZAP transport") {
		t.Fatalf("Repo with InsecureSkipVerify=true err = %v, want fail-closed refusal", err)
	}
	if accepts := cln.accepts.Load(); accepts != 0 {
		t.Fatalf("server accepted %d handshakes despite InsecureSkipVerify refusal, want 0", accepts)
	}
}
