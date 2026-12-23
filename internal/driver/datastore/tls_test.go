// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	datastore "github.com/hanzo-ds/go"
	"hanzo.ai/cloud/internal/driver/pq"
)

type testMLDSABundle struct {
	caPool     *x509.CertPool
	caPEM      []byte
	serverCert tls.Certificate
	cloudDir   string
	o11yDir    string
}

func generateDatastoreMTLSBundle(t *testing.T) testMLDSABundle {
	t.Helper()

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Hanzo Internal Pure-PQ ML-DSA-65 CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create mldsa ca cert: %v", err)
	}
	caParsed, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse mldsa ca cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AddCert(caParsed)

	issue := func(serial int64, cn string, eku x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
		key, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatalf("mldsa leaf key %s: %v", cn, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{Organization: []string{"Hanzo AI"}, CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
			DNSNames:     []string{cn, "localhost", "datastore.hanzo.svc", "datastore.hanzo.svc.cluster.local"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caParsed, key.Public(), caKey)
		if err != nil {
			t.Fatalf("create leaf cert %s: %v", cn, err)
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("parse leaf cert %s: %v", cn, err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatalf("marshal mldsa key %s: %v", cn, err)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
		return tls.Certificate{
			Certificate: [][]byte{der},
			PrivateKey:  key,
			Leaf:        parsed,
		}, certPEM, keyPEM
	}

	writeDir := func(certPEM, keyPEM []byte) string {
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
		return dir
	}

	serverCert, _, _ := issue(2, "datastore.hanzo.svc.cluster.local", x509.ExtKeyUsageServerAuth)
	_, cloudCertPEM, cloudKeyPEM := issue(3, "cloud", x509.ExtKeyUsageClientAuth)
	_, o11yCertPEM, o11yKeyPEM := issue(4, "o11y", x509.ExtKeyUsageClientAuth)

	return testMLDSABundle{
		caPool:     caPool,
		caPEM:      caPEM,
		serverCert: serverCert,
		cloudDir:   writeDir(cloudCertPEM, cloudKeyPEM),
		o11yDir:    writeDir(o11yCertPEM, o11yKeyPEM),
	}
}

func isolateDefaultTLSDirs(t *testing.T, cloudDir, o11yDir string) {
	t.Helper()
	origCloud := defaultTLSDir
	origO11y := defaultO11yTLSDir
	defaultTLSDir = cloudDir
	defaultO11yTLSDir = o11yDir
	t.Cleanup(func() {
		defaultTLSDir = origCloud
		defaultO11yTLSDir = origO11y
	})
	for _, k := range []string{
		envDatastoreTLS,
		envDatastoreTLSDir,
		envDatastoreTLSCert,
		envDatastoreTLSKey,
		envDatastoreTLSCA,
		envDatastoreTLSServerName,
		envO11yDatastoreTLSDir,
		envO11yDatastoreTLSCert,
		envO11yDatastoreTLSKey,
		envO11yDatastoreTLSCA,
		envO11yDatastoreTLSServerName,
		pq.RequirePQEnv,
	} {
		t.Setenv(k, "")
	}
}

func TestDatastoreMTLSAutoDetectionAndPQConfig(t *testing.T) {
	b := generateDatastoreMTLSBundle(t)
	isolateDefaultTLSDirs(t, b.cloudDir, b.o11yDir)

	// 1. Default auto-detected CN=cloud on native TLS port :9440 (zero env vars).
	opt, err := ParseDSN("tcp://datastore.hanzo.svc.cluster.local:9440")
	if err != nil {
		t.Fatalf("ParseDSN(:9440): %v", err)
	}
	if opt.TLS == nil {
		t.Fatal("expected non-nil TLS config for :9440")
	}
	if opt.TLS.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = 0x%04x, want TLS 1.3 (0x%04x)", opt.TLS.MinVersion, tls.VersionTLS13)
	}
	wantCurves := []tls.CurveID{tls.MLKEM1024, tls.X25519MLKEM768}
	if !slices.Equal(opt.TLS.CurvePreferences, wantCurves) {
		t.Fatalf("CurvePreferences = %v, want %v", opt.TLS.CurvePreferences, wantCurves)
	}
	if opt.TLS.ServerName != "datastore.hanzo.svc.cluster.local" {
		t.Fatalf("ServerName = %q, want datastore.hanzo.svc.cluster.local", opt.TLS.ServerName)
	}
	if len(opt.TLS.Certificates) != 1 || opt.TLS.Certificates[0].Leaf == nil {
		t.Fatalf("expected 1 loaded client cert with Leaf, got %d", len(opt.TLS.Certificates))
	}
	if got := opt.TLS.Certificates[0].Leaf.Subject.CommonName; got != "cloud" {
		t.Fatalf("client cert CN = %q, want cloud", got)
	}
	if opt.Auth.Username != "cloud" || opt.Auth.Password != "" {
		t.Fatalf("Auth = (%q, pwSet=%v), want (cloud, false)", opt.Auth.Username, opt.Auth.Password != "")
	}

	// 2. Role=o11y auto-detects CN=o11y from defaultO11yTLSDir.
	o11yOpt, err := ParseDSN("tcp://datastore.hanzo.svc.cluster.local:9440?secure=true&username=o11y&password=stale")
	if err != nil {
		t.Fatalf("ParseDSN(o11y): %v", err)
	}
	if o11yOpt.TLS == nil || len(o11yOpt.TLS.Certificates) != 1 {
		t.Fatal("expected o11y client cert loaded")
	}
	if got := o11yOpt.TLS.Certificates[0].Leaf.Subject.CommonName; got != "o11y" {
		t.Fatalf("o11y client cert CN = %q, want o11y", got)
	}
	// Stale password cleared when Username matches cert CN so ssl_certificates auth succeeds.
	if o11yOpt.Auth.Username != "o11y" || o11yOpt.Auth.Password != "" {
		t.Fatalf("o11y Auth = (%q, pw=%q), want (o11y, empty)", o11yOpt.Auth.Username, o11yOpt.Auth.Password)
	}

	// 3. HTTPS :8443 without explicit secure=true still enables HTTP+PQ mTLS cleanly.
	httpsOpt, err := ParseDSN("https://datastore.hanzo.svc.cluster.local:8443/hanzo")
	if err != nil {
		t.Fatalf("ParseDSN(https): %v", err)
	}
	if httpsOpt.Protocol != datastore.HTTP {
		t.Fatalf("Protocol = %v, want HTTP", httpsOpt.Protocol)
	}
	if httpsOpt.TLS == nil || httpsOpt.Auth.Username != "cloud" || httpsOpt.Auth.Password != "" {
		t.Fatalf("https opt = (TLS=%v, user=%q, pw=%q)", httpsOpt.TLS != nil, httpsOpt.Auth.Username, httpsOpt.Auth.Password)
	}

	// 4. URL query params (tls_cert, tls_key, tls_ca) override defaults and are stripped from Settings.
	qDSN := "tcp://datastore.hanzo.svc.cluster.local:9440?secure=true" +
		"&tls_cert=" + filepath.Join(b.o11yDir, "tls.crt") +
		"&tls_key=" + filepath.Join(b.o11yDir, "tls.key") +
		"&tls_ca=" + filepath.Join(b.o11yDir, "ca.crt")
	qOpt, err := ParseDSN(qDSN)
	if err != nil {
		t.Fatalf("ParseDSN(query params): %v", err)
	}
	if got := qOpt.TLS.Certificates[0].Leaf.Subject.CommonName; got != "o11y" {
		t.Fatalf("query-param cert CN = %q, want o11y", got)
	}
	for _, k := range []string{"tls_cert", "tls_key", "tls_ca", "tls_dir", "tls_server_name"} {
		if _, leaked := qOpt.Settings[k]; leaked {
			t.Fatalf("query param %q leaked into ClickHouse Settings", k)
		}
	}

	// 5. HANZO_DATASTORE_TLS_DIR override works when default dir is absent.
	isolateDefaultTLSDirs(t, filepath.Join(t.TempDir(), "missing-cloud"), filepath.Join(t.TempDir(), "missing-o11y"))
	t.Setenv(envDatastoreTLSDir, b.cloudDir)
	envOpt, err := buildAuditMirrorOptions("datastore.hanzo.svc.cluster.local:9440", "hanzo")
	if err != nil {
		t.Fatalf("buildAuditMirrorOptions(:9440): %v", err)
	}
	if envOpt.TLS == nil || envOpt.Auth.Username != "cloud" || envOpt.Auth.Password != "" {
		t.Fatalf("audit mirror opt = (TLS=%v, user=%q, pw=%q)", envOpt.TLS != nil, envOpt.Auth.Username, envOpt.Auth.Password)
	}
}

func TestDatastoreMTLSFallbackWhenNoCertDirExists(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	isolateDefaultTLSDirs(t, missing, missing)

	// Plaintext local dev native (:9000 / :9010) and HTTP (:8123) stay plaintext without error.
	for _, dsn := range []string{
		"tcp://127.0.0.1:9000?username=default",
		"tcp://datastore.hanzo.svc.cluster.local:9010?username=hanzo&password=dev",
		"http://127.0.0.1:8123?username=default",
	} {
		opt, err := ParseDSN(dsn)
		if err != nil {
			t.Fatalf("ParseDSN(%q): unexpected error: %v", dsn, err)
		}
		if opt.TLS != nil {
			t.Fatalf("ParseDSN(%q): expected nil TLS in local dev fallback", dsn)
		}
	}

	// Plaintext audit mirror falls back cleanly when no certs exist and RequirePQ is false.
	t.Setenv("CLOUD_AUDIT_DATASTORE_USER", "default")
	t.Setenv("CLOUD_AUDIT_DATASTORE_PASSWORD", "")
	mOpt, err := buildAuditMirrorOptions("127.0.0.1:9000", "hanzo")
	if err != nil {
		t.Fatalf("buildAuditMirrorOptions(plaintext): %v", err)
	}
	if mOpt.TLS != nil {
		t.Fatal("expected nil TLS for local plaintext audit mirror")
	}

	// Explicit HANZO_DATASTORE_TLS_DIR pointing to missing dir fails closed.
	t.Setenv(envDatastoreTLSDir, missing)
	if _, err := ParseDSN("tcp://datastore.hanzo.svc.cluster.local:9440"); err == nil {
		t.Fatal("expected fail-closed error when explicit HANZO_DATASTORE_TLS_DIR is missing")
	}
}

func TestDatastoreLivePQMTLSHandshakeNativeAndHTTPS(t *testing.T) {
	b := generateDatastoreMTLSBundle(t)
	isolateDefaultTLSDirs(t, b.cloudDir, b.o11yDir)

	srvTLS := pq.PQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{b.serverCert},
		ClientCAs:    b.caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})

	// 1. Live in-process TLS 1.3 PQ mTLS TCP handshake for CN=cloud and CN=o11y.
	for _, role := range []string{"cloud", "o11y"} {
		t.Run("tcp_"+role, func(t *testing.T) {
			ln, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
			if err != nil {
				t.Fatalf("tls.Listen: %v", err)
			}
			defer func() { _ = ln.Close() }()

			serverGotCN := make(chan string, 1)
			serverErr := make(chan error, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					serverErr <- err
					return
				}
				defer func() { _ = conn.Close() }()
				tc := conn.(*tls.Conn)
				if err := tc.Handshake(); err != nil {
					serverErr <- err
					return
				}
				st := tc.ConnectionState()
				if len(st.PeerCertificates) == 0 {
					serverErr <- errors.New("no client certificate presented")
					return
				}
				serverGotCN <- st.PeerCertificates[0].Subject.CommonName
				_, _ = tc.Write([]byte("ok"))
			}()

			cliTLS, certCN, err := BuildTLSConfig("datastore.hanzo.svc.cluster.local:9440", TLSOptions{Role: role})
			if err != nil {
				t.Fatalf("BuildTLSConfig(%s): %v", role, err)
			}
			if certCN != role {
				t.Fatalf("certCN = %q, want %q", certCN, role)
			}

			conn, err := tls.Dial("tcp", ln.Addr().String(), cliTLS)
			if err != nil {
				t.Fatalf("tls.Dial(%s): %v", role, err)
			}
			defer func() { _ = conn.Close() }()

			buf := make([]byte, 2)
			if _, err := io.ReadFull(conn, buf); err != nil {
				t.Fatalf("read: %v", err)
			}
			st := conn.ConnectionState()
			if err := pq.VerifyPQTLSState(&st); err != nil {
				t.Fatalf("VerifyPQTLSState: %v", err)
			}
			select {
			case err := <-serverErr:
				t.Fatalf("server handshake error: %v", err)
			case gotCN := <-serverGotCN:
				if gotCN != role {
					t.Fatalf("server verified client CN = %q, want %q", gotCN, role)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for server CN verification")
			}
		})
	}

	// 2. Live in-process HTTPS (:8443) mTLS handshake with X-ClickHouse-SSL-Certificate-Auth: on.
	t.Run("https_mtls_headers", func(t *testing.T) {
		var gotUser, gotSSLAuth, gotPeerCN string
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotUser = r.Header.Get("X-ClickHouse-User")
			gotSSLAuth = r.Header.Get("X-ClickHouse-SSL-Certificate-Auth")
			if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
				gotPeerCN = r.TLS.PeerCertificates[0].Subject.CommonName
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("Ok.\n"))
		}))
		srv.TLS = srvTLS.Clone()
		srv.StartTLS()
		defer srv.Close()

		hc, cn, err := NewHTTPClient("datastore.hanzo.svc.cluster.local:8443", TLSOptions{Role: "cloud"}, 5*time.Second)
		if err != nil {
			t.Fatalf("NewHTTPClient: %v", err)
		}
		req, err := http.NewRequest(http.MethodGet, srv.URL+"/ping", nil)
		if err != nil {
			t.Fatal(err)
		}
		ApplyHTTPAuthHeaders(req, cn, "", true)
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("HTTPS GET /ping: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "Ok." {
			t.Fatalf("status=%d body=%q, want 200 Ok.", resp.StatusCode, string(body))
		}
		if gotPeerCN != "cloud" || gotUser != "cloud" || gotSSLAuth != "on" {
			t.Fatalf("server saw peerCN=%q user=%q sslAuth=%q, want (cloud, cloud, on)", gotPeerCN, gotUser, gotSSLAuth)
		}
	})

	// 3. Classical-only TLS server is rejected fail-closed by PQ TLS pinning.
	t.Run("rejects_classical_only_server", func(t *testing.T) {
		classicalCert, _ := generateDSECDSACert(t)
		classicalSrv := &tls.Config{
			Certificates:     []tls.Certificate{classicalCert},
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{tls.X25519},
		}
		ln, err := tls.Listen("tcp", "127.0.0.1:0", classicalSrv)
		if err != nil {
			t.Fatalf("listen classical: %v", err)
		}
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				_ = c.(*tls.Conn).Handshake()
				_ = c.Close()
			}
		}()

		cliTLS, _, err := BuildTLSConfig("127.0.0.1:9440", TLSOptions{Role: "cloud", SkipVerify: true})
		if err != nil {
			t.Fatalf("BuildTLSConfig: %v", err)
		}
		conn, err := tls.Dial("tcp", ln.Addr().String(), cliTLS)
		if err == nil {
			_ = conn.Close()
			t.Fatal("expected PQ client to reject classical-only X25519 server")
		}
	})
}
