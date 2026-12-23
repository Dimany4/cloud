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
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ds "github.com/hanzo-ds/go"
	"hanzo.ai/cloud/internal/driver/pq"
	ormds "hanzo.ai/orm/datastore"
)

func generateWarehouseMLDSAPKI(t *testing.T) (caPool *x509.CertPool, srvCert tls.Certificate, cloudDir string) {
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
			DNSNames:     []string{"localhost", "datastore.hanzo.svc.cluster.local"},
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

	srvCert, _, _ = issue(2, "datastore.hanzo.svc.cluster.local", x509.ExtKeyUsageServerAuth)
	_, certPEM, keyPEM := issue(3, "cloud", x509.ExtKeyUsageClientAuth)
	cloudDir = t.TempDir()
	for name, data := range map[string][]byte{"ca.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM} {
		if err := os.WriteFile(filepath.Join(cloudDir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return caPool, srvCert, cloudDir
}

func TestBuildWarehouseOptionsPQMTLS(t *testing.T) {
	_, _, dir := generateWarehouseMLDSAPKI(t)
	t.Setenv("HANZO_DATASTORE_TLS_DIR", dir)

	// Bare host:9440 with default orm Env() user ("default") and empty password resolves to CN=cloud.
	opts, db, err := buildWarehouseOptions(ormds.Config{
		Addr:     "datastore.hanzo.svc.cluster.local:9440",
		Database: "hanzo",
		User:     "default",
	})
	if err != nil {
		t.Fatalf("buildWarehouseOptions(:9440): %v", err)
	}
	if db != "hanzo" {
		t.Fatalf("db = %q, want hanzo", db)
	}
	if opts.Protocol != ds.Native {
		t.Fatalf("Protocol = %v, want Native", opts.Protocol)
	}
	if opts.TLS == nil || opts.TLS.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 config, got %+v", opts.TLS)
	}
	if opts.Auth.Username != "cloud" || opts.Auth.Password != "" {
		t.Fatalf("Auth = (%q, pw=%q), want (cloud, empty)", opts.Auth.Username, opts.Auth.Password)
	}

	// HTTPS :8443 resolves to HTTP protocol with TLS 1.3 + CN=cloud.
	hopts, _, err := buildWarehouseOptions(ormds.Config{
		Addr:     "https://datastore.hanzo.svc.cluster.local:8443/hanzo",
		Database: "hanzo",
		User:     "default",
	})
	if err != nil {
		t.Fatalf("buildWarehouseOptions(:8443): %v", err)
	}
	if hopts.Protocol != ds.HTTP || hopts.TLS == nil || hopts.Auth.Username != "cloud" {
		t.Fatalf("https opts = (proto=%v, tls=%v, user=%q)", hopts.Protocol, hopts.TLS != nil, hopts.Auth.Username)
	}
}

func TestMTLSWarehousePresentsClientCertAndHTTPHeader(t *testing.T) {
	caPool, srvCert, dir := generateWarehouseMLDSAPKI(t)
	t.Setenv("HANZO_DATASTORE_TLS_DIR", dir)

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

	// Exercise the built HTTP driver against the PQ mTLS server; Ping will send
	// the HTTPS preflight request over PQ TLS 1.3 with our ML-DSA-65 client cert
	// and X-ClickHouse-SSL-Certificate-Auth: on header.
	opts, _, err := buildWarehouseOptions(ormds.Config{
		Addr:     srv.URL + "/hanzo",
		Database: "hanzo",
		User:     "default",
	})
	if err != nil {
		t.Fatalf("buildWarehouseOptions: %v", err)
	}
	c, err := ds.Open(opts)
	if err != nil {
		t.Fatalf("ds.Open: %v", err)
	}
	defer func() { _ = c.Close() }()
	// Ping hits the test server (which returns empty 200 rather than a ClickHouse
	// native server hello block, so Ping returns a decode error AFTER the TLS
	// handshake and HTTP request have succeeded on the wire).
	_ = c.Ping(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if sawCN != "cloud" {
		t.Fatalf("server saw client cert CN = %q, want cloud", sawCN)
	}
	if sawUser != "cloud" || sawSSLAuth != "on" {
		t.Fatalf("server saw headers user=%q sslAuth=%q, want (cloud, on)", sawUser, sawSSLAuth)
	}
}
