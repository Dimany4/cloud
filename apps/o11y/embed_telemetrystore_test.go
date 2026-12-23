// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package o11y

import (
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"hanzo.ai/cloud/internal/driver/pq"
	"hanzo.ai/o11y/pkg/factory"
	"hanzo.ai/o11y/pkg/telemetrystore"
)

func generateO11yMLDSAPKI(t *testing.T) (caPool *x509.CertPool, srvCert tls.Certificate, o11yDir string) {
	t.Helper()
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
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
		t.Fatal(err)
	}
	caParsed, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool = x509.NewCertPool()
	caPool.AddCert(caParsed)

	issue := func(serial int64, cn string, eku x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
		key, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
			DNSNames:     []string{"localhost", "datastore.hanzo.svc", "datastore.hanzo.svc.cluster.local"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caParsed, key.Public(), caKey)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{
			Certificate: [][]byte{der},
			PrivateKey:  key,
			Leaf:        parsed,
		}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	}

	srvCert, _, _ = issue(2, "datastore.hanzo.svc", x509.ExtKeyUsageServerAuth)
	_, certPEM, keyPEM := issue(3, "o11y", x509.ExtKeyUsageClientAuth)
	o11yDir = t.TempDir()
	for name, data := range map[string][]byte{"ca.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM} {
		if err := os.WriteFile(filepath.Join(o11yDir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return caPool, srvCert, o11yDir
}

func TestPQMTLSTelemetryStorePresentsO11yCert(t *testing.T) {
	caPool, srvCert, o11yDir := generateO11yMLDSAPKI(t)
	t.Setenv("O11Y_DATASTORE_TLS_DIR", o11yDir)

	var (
		mu         sync.Mutex
		sawCN      string
		sawUser    string
		sawSSLAuth string
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			sawCN = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		sawUser = r.Header.Get("X-ClickHouse-User")
		sawSSLAuth = r.Header.Get("X-ClickHouse-SSL-Certificate-Auth")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = pq.PQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	srv.StartTLS()
	defer srv.Close()

	cfg := telemetrystore.Config{
		Provider: "datastore",
		Datastore: telemetrystore.DatastoreConfig{
			DSN:     srv.URL,
			Cluster: "insights",
		},
		Connection: telemetrystore.ConnectionConfig{
			DialTimeout: 3 * time.Second,
		},
	}
	ts, err := newPQMTLSTelemetryStore(context.Background(), factory.ProviderSettings{}, cfg)
	if err != nil {
		t.Fatalf("newPQMTLSTelemetryStore: %v", err)
	}
	defer func() { _ = ts.Datastore().Close() }()

	if ts.Cluster() != "insights" {
		t.Fatalf("Cluster = %q, want insights", ts.Cluster())
	}

	// Trigger HTTPS preflight handshake against the PQ mTLS server.
	_ = ts.Datastore().Ping(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if sawCN != "o11y" {
		t.Fatalf("server verified client CN = %q, want o11y", sawCN)
	}
	if sawUser != "o11y" || sawSSLAuth != "on" {
		t.Fatalf("headers = (user=%q, sslAuth=%q), want (o11y, on)", sawUser, sawSSLAuth)
	}
}

func TestDatastoreProbeURLSwitchesToMTLSWhenCertsPresent(t *testing.T) {
	_, _, o11yDir := generateO11yMLDSAPKI(t)

	// Without cert env / mounted default dir -> plaintext local dev fallback.
	t.Setenv("O11Y_DATASTORE_TLS_DIR", "")
	t.Setenv("HANZO_DATASTORE_TLS_DIR", "")
	if got := datastoreProbeURL(); got != datastorePlaintextProbeURL {
		t.Fatalf("datastoreProbeURL without certs = %q, want %q", got, datastorePlaintextProbeURL)
	}

	// With mounted o11y cert dir -> switches automatically to HTTPS :8443/ping.
	t.Setenv("O11Y_DATASTORE_TLS_DIR", o11yDir)
	if got := datastoreProbeURL(); got != datastoreMTLSProbeURL {
		t.Fatalf("datastoreProbeURL with certs = %q, want %q", got, datastoreMTLSProbeURL)
	}
	u, ok := address("datastore")
	if !ok || u != datastoreMTLSProbeURL {
		t.Fatalf("address(datastore) = (%q, %v), want (%q, true)", u, ok, datastoreMTLSProbeURL)
	}
}
