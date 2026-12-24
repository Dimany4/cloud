package bus

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/url"
	"os"
	"strings"

	"hanzo.ai/cloud/sdk/env"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	zaptransport "zap-proto.io/go/transport"
)

const (
	envZAPTLSCert   = "HANZO_ZAP_TLS_CERT"
	envZAPTLSKey    = "HANZO_ZAP_TLS_KEY"
	envZAPTLSCA     = "HANZO_ZAP_TLS_CA"
	envPQTLSDIR     = "HANZO_PQ_TLS_DIR"
	envZAPRequirePQ = "HANZO_ZAP_REQUIRE_PQ"
)

// pqCurves enforces 100% pure post-quantum TLS 1.3 key exchange (FIPS 203
// ML-KEM-1024 only; zero hybrid X25519MLKEM768 and zero classical fallback).
var pqCurves = []tls.CurveID{
	tls.MLKEM1024,
}

// IsPQCurve reports whether c is the approved pure post-quantum TLS 1.3 key exchange.
func IsPQCurve(c tls.CurveID) bool {
	return c == tls.MLKEM1024
}

// URLRequiresTLS reports whether rawURL (which may be a comma-separated list of
// NATS URLs) requests TLS (tls://, nats+tls://, wss://).
func URLRequiresTLS(rawURL string) bool {
	for _, part := range strings.Split(rawURL, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		u, err := url.Parse(part)
		if err != nil {
			continue
		}
		switch strings.ToLower(u.Scheme) {
		case "tls", "nats+tls", "wss", "zt":
			return true
		}
	}
	return false
}

// TLSConfig builds a Pure-PQ TLS 1.3 *tls.Config for dialing pubsub/NATS when
// rawURL uses a TLS scheme (tls://, nats+tls://, wss://) or HANZO_ZAP_REQUIRE_PQ
// is true.
//
// It loads CA and optional client mTLS certs from HANZO_ZAP_TLS_CA,
// HANZO_ZAP_TLS_CERT, and HANZO_ZAP_TLS_KEY (falling back to
// HANZO_PQ_TLS_DIR and canonical /etc/hanzo/pq-zap-tls/{ca.crt,tls.crt,tls.key}).
// Partial cert/key configuration fails closed. Plaintext nats:// URLs return
// (nil, nil) when HANZO_ZAP_REQUIRE_PQ is not true.
func TLSConfig(rawURL string) (*tls.Config, error) {
	requirePQ := env.Bool(envZAPRequirePQ, false)
	if !URLRequiresTLS(rawURL) && !requirePQ {
		return nil, nil
	}

	certFile, keyFile, caFile, err := resolveTLSEnvPaths()
	if err != nil {
		return nil, err
	}

	cfg := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		MaxVersion:             tls.VersionTLS13,
		SessionTicketsDisabled: true,
		CurvePreferences:       append([]tls.CurveID(nil), pqCurves...),
	}

	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("bus pq-tls: read CA %s: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("bus pq-tls: no certificates parsed from CA %s", caFile)
		}
		cfg.RootCAs = pool
	}

	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("bus pq-tls: partial client cert config (%s=%t %s=%t)",
				envZAPTLSCert, certFile != "", envZAPTLSKey, keyFile != "")
		}
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("bus pq-tls: load client keypair (%s, %s): %w", certFile, keyFile, err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}

	// Enforce 100% Pure-PQ TLS 1.3 (MLKEM1024 + FIPS 204 ML-DSA certificates only).
	return zaptransport.PurePQTLSConfig(cfg), nil
}

func resolveTLSEnvPaths() (certFile, keyFile, caFile string, err error) {
	resolved, err := cloudzt.ResolvePQTLSFiles(cloudzt.PQTLSFiles{})
	if err != nil {
		return "", "", "", fmt.Errorf("bus pq-tls: %w", err)
	}
	return resolved.CertFile, resolved.KeyFile, resolved.CAFile, nil
}
