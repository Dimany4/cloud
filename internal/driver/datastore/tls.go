// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	datastore "github.com/hanzo-ds/go"
	"hanzo.ai/cloud/internal/driver/pq"
)

const (
	// DefaultTLSDir is the default read-only Secret mount for cloud Datastore
	// Pure-PQ mTLS 1.3 client certificates (CN=cloud: tls.crt, tls.key, ca.crt).
	DefaultTLSDir = "/etc/hanzo/datastore-tls"

	// DefaultO11yTLSDir is the optional per-client Secret mount for o11y
	// Datastore Pure-PQ mTLS 1.3 client certificates (CN=o11y). When absent,
	// o11y falls back cleanly to DefaultTLSDir.
	DefaultO11yTLSDir = "/etc/hanzo/o11y-datastore-tls"

	envDatastoreTLS           = "DATASTORE_TLS"
	envDatastoreTLSDir        = "HANZO_DATASTORE_TLS_DIR"
	envDatastoreTLSCert       = "HANZO_DATASTORE_TLS_CERT"
	envDatastoreTLSKey        = "HANZO_DATASTORE_TLS_KEY"
	envDatastoreTLSCA         = "HANZO_DATASTORE_TLS_CA"
	envDatastoreTLSServerName = "HANZO_DATASTORE_TLS_SERVER_NAME"

	envO11yDatastoreTLSDir        = "O11Y_DATASTORE_TLS_DIR"
	envO11yDatastoreTLSCert       = "O11Y_DATASTORE_TLS_CERT"
	envO11yDatastoreTLSKey        = "O11Y_DATASTORE_TLS_KEY"
	envO11yDatastoreTLSCA         = "O11Y_DATASTORE_TLS_CA"
	envO11yDatastoreTLSServerName = "O11Y_DATASTORE_TLS_SERVER_NAME"

	portNativeTLS = "9440"
	portHTTPS     = "8443"
	portHTTP      = "8123"
)

// Overridable in unit tests so host filesystems never leak into test runs.
var (
	defaultTLSDir     = DefaultTLSDir
	defaultO11yTLSDir = DefaultO11yTLSDir
)

// TLSOptions configures Datastore PQ mTLS 1.3 certificate discovery.
// Zero value auto-detects mounted client certs with no mandatory env vars.
type TLSOptions struct {
	Role       string // "" / "cloud" or "o11y"
	Dir        string
	CertFile   string
	KeyFile    string
	CAFile     string
	ServerName string
	SkipVerify bool
}

// TLSFiles is the resolved set of PEM paths for a Datastore PQ mTLS client.
type TLSFiles struct {
	CertFile   string
	KeyFile    string
	CAFile     string
	ServerName string
}

// HasExplicitFiles reports whether the caller explicitly pinned a TLS path.
func (o TLSOptions) HasExplicitFiles() bool {
	return strings.TrimSpace(o.Dir) != "" ||
		strings.TrimSpace(o.CertFile) != "" ||
		strings.TrimSpace(o.KeyFile) != "" ||
		strings.TrimSpace(o.CAFile) != ""
}

// IsSecureAddr reports whether addr or DSN requests a TLS Datastore endpoint:
// https://, https+zt://, tcps://, clickhouses://, native TLS port :9440,
// HTTPS port :8443, or query params secure=true / tls_*.
func IsSecureAddr(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return false
		}
		switch strings.ToLower(u.Scheme) {
		case "https", "https+zt", "tcps", "tcps+zt", "clickhouses", "clickhouses+zt":
			return true
		}
		q := u.Query()
		if v := strings.TrimSpace(q.Get("secure")); v != "" {
			if b, err := strconv.ParseBool(v); err == nil && b {
				return true
			}
		} else if q.Has("secure") {
			return true
		}
		for _, k := range []string{"tls_dir", "tls_cert", "tls_key", "tls_ca"} {
			if strings.TrimSpace(q.Get(k)) != "" {
				return true
			}
		}
		if p := u.Port(); p == portNativeTLS || p == portHTTPS {
			return true
		}
		return false
	}
	if _, port, err := net.SplitHostPort(s); err == nil {
		return port == portNativeTLS || port == portHTTPS
	}
	return false
}

// IsHTTPAddr reports whether addr or DSN targets the Datastore HTTP/HTTPS
// interface (http://, https://, :8123, or :8443).
func IsHTTPAddr(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return false
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "https", "http+zt", "https+zt":
			return true
		}
		if p := u.Port(); p == portHTTP || p == portHTTPS {
			return true
		}
		return false
	}
	if _, port, err := net.SplitHostPort(s); err == nil {
		return port == portHTTP || port == portHTTPS
	}
	return false
}

// NeedsTLS reports whether addr + opts should connect over PQ TLS 1.3.
// Plaintext local/legacy addresses (:9000, :9010, :8123) stay plaintext unless
// explicitly opted into TLS via DATASTORE_TLS=true or explicit TLSOptions.
func NeedsTLS(addr string, opts TLSOptions) bool {
	if IsSecureAddr(addr) || opts.HasExplicitFiles() {
		return true
	}
	if v := strings.TrimSpace(os.Getenv(envDatastoreTLS)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil && b {
			return true
		}
	}
	return false
}

// ResolveTLSFiles locates the client cert, key, and CA bundle for Datastore
// PQ mTLS 1.3. Explicit paths/dirs fail closed if unreadable; default mounted
// directories fall back cleanly to (TLSFiles{}, false, nil) when absent.
func ResolveTLSFiles(opts TLSOptions) (TLSFiles, bool, error) {
	role := strings.ToLower(strings.TrimSpace(opts.Role))
	sn := strings.TrimSpace(opts.ServerName)
	if sn == "" && role == "o11y" {
		sn = strings.TrimSpace(os.Getenv(envO11yDatastoreTLSServerName))
	}
	if sn == "" {
		sn = strings.TrimSpace(os.Getenv(envDatastoreTLSServerName))
	}

	// 1. Explicit caller-supplied files or dir.
	if opts.HasExplicitFiles() {
		files, err := loadExplicitTLSFiles(opts.Dir, opts.CertFile, opts.KeyFile, opts.CAFile, sn)
		if err != nil {
			return TLSFiles{}, false, err
		}
		return files, true, nil
	}

	// 2. Role-specific o11y env vars or default mounted o11y cert dir.
	if role == "o11y" {
		oDir := strings.TrimSpace(os.Getenv(envO11yDatastoreTLSDir))
		oCert := strings.TrimSpace(os.Getenv(envO11yDatastoreTLSCert))
		oKey := strings.TrimSpace(os.Getenv(envO11yDatastoreTLSKey))
		oCA := strings.TrimSpace(os.Getenv(envO11yDatastoreTLSCA))
		if oDir != "" || oCert != "" || oKey != "" || oCA != "" {
			files, err := loadExplicitTLSFiles(oDir, oCert, oKey, oCA, sn)
			if err != nil {
				return TLSFiles{}, false, err
			}
			return files, true, nil
		}
		if files, ok := probeTLSDir(defaultO11yTLSDir, sn); ok {
			return files, true, nil
		}
	}

	// 3. Shared env vars (HANZO_DATASTORE_TLS_*).
	eDir := strings.TrimSpace(os.Getenv(envDatastoreTLSDir))
	eCert := strings.TrimSpace(os.Getenv(envDatastoreTLSCert))
	eKey := strings.TrimSpace(os.Getenv(envDatastoreTLSKey))
	eCA := strings.TrimSpace(os.Getenv(envDatastoreTLSCA))
	if eDir != "" || eCert != "" || eKey != "" || eCA != "" {
		files, err := loadExplicitTLSFiles(eDir, eCert, eKey, eCA, sn)
		if err != nil {
			return TLSFiles{}, false, err
		}
		return files, true, nil
	}

	// 4. Default mounted cluster Secret directory (/etc/hanzo/datastore-tls).
	if files, ok := probeTLSDir(defaultTLSDir, sn); ok {
		return files, true, nil
	}

	return TLSFiles{ServerName: sn}, false, nil
}

func loadExplicitTLSFiles(dir, cert, key, ca, serverName string) (TLSFiles, error) {
	dir = strings.TrimSpace(dir)
	cert = strings.TrimSpace(cert)
	key = strings.TrimSpace(key)
	ca = strings.TrimSpace(ca)
	if dir != "" {
		if cert == "" {
			cert = filepath.Join(dir, "tls.crt")
		}
		if key == "" {
			key = filepath.Join(dir, "tls.key")
		}
		if ca == "" {
			cand := filepath.Join(dir, "ca.crt")
			if fileExists(cand) {
				ca = cand
			}
		}
	}
	if (cert == "") != (key == "") {
		return TLSFiles{}, fmt.Errorf("datastore tls: both cert and key must be set (cert=%q, key=%q)", cert, key)
	}
	if cert != "" {
		if !fileExists(cert) {
			return TLSFiles{}, fmt.Errorf("datastore tls: cert not found: %s", cert)
		}
		if !fileExists(key) {
			return TLSFiles{}, fmt.Errorf("datastore tls: key not found: %s", key)
		}
	}
	if ca != "" && !fileExists(ca) {
		return TLSFiles{}, fmt.Errorf("datastore tls: ca not found: %s", ca)
	}
	return TLSFiles{
		CertFile:   cert,
		KeyFile:    key,
		CAFile:     ca,
		ServerName: serverName,
	}, nil
}

func probeTLSDir(dir, serverName string) (TLSFiles, bool) {
	if strings.TrimSpace(dir) == "" {
		return TLSFiles{}, false
	}
	cert := filepath.Join(dir, "tls.crt")
	key := filepath.Join(dir, "tls.key")
	if !fileExists(cert) || !fileExists(key) {
		return TLSFiles{}, false
	}
	ca := filepath.Join(dir, "ca.crt")
	if !fileExists(ca) {
		ca = ""
	}
	return TLSFiles{
		CertFile:   cert,
		KeyFile:    key,
		CAFile:     ca,
		ServerName: serverName,
	}, true
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// BuildTLSConfig constructs a TLS 1.3 post-quantum *tls.Config (offering
// MLKEM1024 first and accepting X25519MLKEM768, rejecting all classical curves,
// via internal/driver/pq.PQTLSConfig) loaded with the discovered client
// certificate, private key, and cluster CA.
//
// It also returns the loaded client certificate CommonName (e.g. "cloud" or
// "o11y") so callers can bind ClickHouse ssl_certificates CN authentication.
func BuildTLSConfig(addr string, opts TLSOptions) (*tls.Config, string, error) {
	files, _, err := ResolveTLSFiles(opts)
	if err != nil {
		return nil, "", err
	}
	base := &tls.Config{
		InsecureSkipVerify: opts.SkipVerify,
	}
	if files.CAFile != "" {
		caPEM, err := os.ReadFile(files.CAFile)
		if err != nil {
			return nil, "", fmt.Errorf("datastore tls: read CA %s: %w", files.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, "", fmt.Errorf("datastore tls: no valid certificates in CA %s", files.CAFile)
		}
		base.RootCAs = pool
	}
	var certCN string
	if files.CertFile != "" && files.KeyFile != "" {
		pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
		if err != nil {
			return nil, "", fmt.Errorf("datastore tls: load client keypair (%s, %s): %w", files.CertFile, files.KeyFile, err)
		}
		if len(pair.Certificate) > 0 {
			leaf, err := x509.ParseCertificate(pair.Certificate[0])
			if err != nil {
				return nil, "", fmt.Errorf("datastore tls: parse client leaf cert %s: %w", files.CertFile, err)
			}
			pair.Leaf = leaf
			certCN = strings.TrimSpace(leaf.Subject.CommonName)
		}
		base.Certificates = []tls.Certificate{pair}
	}
	base.ServerName = resolveServerName(addr, files.ServerName)
	return pq.PQTLSConfig(base), certCN, nil
}

func resolveServerName(addr, explicit string) string {
	if sn := strings.TrimSpace(explicit); sn != "" {
		return sn
	}
	host := extractHost(addr)
	if host == "" || net.ParseIP(host) != nil {
		return ""
	}
	return host
}

func extractHost(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil {
			return u.Hostname()
		}
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		return host
	}
	return s
}

// ApplyAuthForMTLS reconciles ClickHouse username/password with a loaded mTLS
// client certificate CN.
//
// ClickHouse ssl_certificates users (e.g. "cloud", "o11y") authenticate via
// the verified TLS client cert CN and reject non-empty passwords; on HTTP
// (:8443), github.com/hanzo-ds/go sends X-ClickHouse-SSL-Certificate-Auth: on
// whenever TLS is configured and Auth.Password is empty.
func ApplyAuthForMTLS(auth *datastore.Auth, certCN string) {
	if auth == nil || certCN == "" {
		return
	}
	user := strings.TrimSpace(auth.Username)
	if (user == "" || user == "default") && auth.Password == "" {
		auth.Username = certCN
		return
	}
	if user == certCN {
		auth.Password = ""
	}
}

// ConfigureOptions attaches PQ mTLS 1.3 and CN-matched authentication to opt
// when addr/forceTLS/tlsOpts indicate TLS. Plaintext addresses pass through
// untouched unless HANZO_ZAP_REQUIRE_PQ=true is set (which fails closed).
func ConfigureOptions(addr string, opt *datastore.Options, forceTLS bool, tlsOpts TLSOptions) error {
	if opt == nil {
		return nil
	}
	wantTLS := forceTLS || opt.TLS != nil || NeedsTLS(addr, tlsOpts)
	if !wantTLS {
		if _, err := pq.EnforceTLS(nil); err != nil {
			return err
		}
		return nil
	}
	if opt.TLS != nil && opt.TLS.InsecureSkipVerify {
		tlsOpts.SkipVerify = true
	}
	target := addr
	if len(opt.Addr) > 0 && opt.Addr[0] != "" {
		target = opt.Addr[0]
	}
	tlsCfg, certCN, err := BuildTLSConfig(target, tlsOpts)
	if err != nil {
		return err
	}
	opt.TLS = tlsCfg
	ApplyAuthForMTLS(&opt.Auth, certCN)

	// github.com/hanzo-ds/go native conn.go skips tls.DialWithDialer when
	// DialContext is set. Wrap a custom DialContext (e.g. ZT fabric dialer)
	// so the PQ TLS 1.3 handshake still runs over the underlying net.Conn.
	if opt.DialContext != nil && opt.Protocol == datastore.Native {
		baseDial := opt.DialContext
		opt.DialContext = func(ctx context.Context, dialAddr string) (net.Conn, error) {
			rawConn, err := baseDial(ctx, dialAddr)
			if err != nil {
				return nil, err
			}
			cfg := tlsCfg.Clone()
			if cfg.ServerName == "" {
				cfg.ServerName = resolveServerName(dialAddr, "")
			}
			tlsConn := tls.Client(rawConn, cfg)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = rawConn.Close()
				return nil, err
			}
			return tlsConn, nil
		}
	}
	return nil
}

// NewHTTPClient builds an *http.Client configured with Datastore PQ mTLS 1.3
// client credentials when available. Returns the client and loaded client CN.
func NewHTTPClient(addr string, opts TLSOptions, timeout time.Duration) (*http.Client, string, error) {
	tlsCfg, certCN, err := BuildTLSConfig(addr, opts)
	if err != nil {
		return nil, "", err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = tlsCfg
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}, certCN, nil
}

// ApplyHTTPAuthHeaders sets ClickHouse HTTP authentication headers for raw
// HTTP admin/probe requests against :8443 (HTTPS mTLS) or :8123 (HTTP).
func ApplyHTTPAuthHeaders(req *http.Request, user, password string, hasMTLS bool) {
	if req == nil || strings.TrimSpace(user) == "" {
		return
	}
	req.Header.Set("X-ClickHouse-User", user)
	if hasMTLS && password == "" {
		req.Header.Set("X-ClickHouse-SSL-Certificate-Auth", "on")
		return
	}
	if password != "" {
		req.Header.Set("X-ClickHouse-Key", password)
		if hasMTLS {
			req.Header.Set("X-ClickHouse-SSL-Certificate-Auth", "off")
		}
	}
}
