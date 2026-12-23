// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package datastore

import (
	"context"
	"net"
	"net/url"
	"strings"
	"time"

	datastore "github.com/hanzo-ds/go"

	cloudzt "hanzo.ai/cloud/sdk/zt"
)

// ztDialFunc can be overridden in unit tests; production always uses cloudzt.DialContext.
var ztDialFunc = cloudzt.DialContext

// PrepareAddr normalizes a bare Datastore address (e.g. "zt://datastore",
// "datastore.zt", or "datastore.zt:9010") into a driver-parseable host:port
// and returns a DialContext backed by the canonical hanzozt fabric when the
// address targets a Zero-Trust service. Non-ZT addresses return (raw, nil).
func PrepareAddr(raw string) (string, func(ctx context.Context, addr string) (net.Conn, error)) {
	norm, svc, isZT := cloudzt.NormalizeURL(raw, "", "9010")
	if !isZT {
		return strings.TrimSpace(raw), nil
	}
	dialFn := ztDialFunc
	return norm, func(ctx context.Context, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		if cloudzt.IsHost(host) {
			return dialFn(ctx, host)
		}
		return dialFn(ctx, svc)
	}
}

// ParseDSN parses a Datastore DSN (tcp://, tcps://, clickhouse://, clickhouses://,
// http://, https://, zt://, or <proto>+zt://), installs a hanzozt DialContext
// whenever any target host addresses a *.zt logical service, and wires Pure-PQ
// mTLS 1.3 + CN-matched authentication whenever the DSN targets a TLS endpoint.
func ParseDSN(dsn string) (*datastore.Options, error) {
	return ParseDSNForRole(dsn, "")
}

// ParseDSNForRole behaves like ParseDSN while preferring client certificates
// for role (e.g. "o11y" checks O11Y_DATASTORE_TLS_DIR / /etc/hanzo/o11y-datastore-tls
// before falling back to HANZO_DATASTORE_TLS_DIR / /etc/hanzo/datastore-tls).
func ParseDSNForRole(dsn, role string) (*datastore.Options, error) {
	cleaned, defPort, forceTLS, tlsOpts, err := extractDSNTLSParams(dsn, role)
	if err != nil {
		return nil, err
	}
	norm, _, isZT := cloudzt.NormalizeURL(cleaned, "tcp", defPort)
	opt, err := datastore.ParseDSN(norm)
	if err != nil {
		return nil, err
	}
	if !isZT {
		for _, a := range opt.Addr {
			if _, ok := cloudzt.ServiceName(a); ok {
				isZT = true
				break
			}
		}
	}
	if isZT {
		dialFn := ztDialFunc
		fallback := (&net.Dialer{Timeout: 5 * time.Second}).DialContext
		opt.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				host = addr
			}
			if cloudzt.IsHost(host) {
				return dialFn(ctx, host)
			}
			return fallback(ctx, "tcp", addr)
		}
	}
	if tlsOpts.Role == "" && strings.EqualFold(strings.TrimSpace(opt.Auth.Username), "o11y") {
		tlsOpts.Role = "o11y"
	}
	if err := ConfigureOptions(dsn, opt, forceTLS, tlsOpts); err != nil {
		return nil, err
	}
	return opt, nil
}

// extractDSNTLSParams extracts Hanzo TLS query params (tls_dir, tls_cert,
// tls_key, tls_ca, tls_server_name) before github.com/hanzo-ds/go parses the
// DSN so unknown params are never forwarded as ClickHouse server settings, and
// normalizes TLS schemes (https://, tcps://, clickhouses://) so upstream
// ParseDSN sets Protocol=HTTP/Native cleanly.
func extractDSNTLSParams(raw, role string) (cleaned, defPort string, forceTLS bool, opts TLSOptions, err error) {
	opts.Role = strings.TrimSpace(role)
	trimmed := strings.TrimSpace(raw)
	defPort = "9010"

	if !strings.Contains(trimmed, "://") {
		if IsHTTPAddr(trimmed) {
			defPort = portHTTP
		}
		if IsSecureAddr(trimmed) {
			forceTLS = true
			if IsHTTPAddr(trimmed) {
				defPort = portHTTPS
			} else {
				defPort = portNativeTLS
			}
		}
		return trimmed, defPort, forceTLS, opts, nil
	}

	u, parseErr := url.Parse(trimmed)
	if parseErr != nil {
		return trimmed, defPort, false, opts, nil
	}

	q := u.Query()
	strip := func(key string) string {
		v := strings.TrimSpace(q.Get(key))
		q.Del(key)
		return v
	}
	opts.Dir = strip("tls_dir")
	opts.CertFile = strip("tls_cert")
	opts.KeyFile = strip("tls_key")
	opts.CAFile = strip("tls_ca")
	opts.ServerName = strip("tls_server_name")

	if opts.HasExplicitFiles() {
		forceTLS = true
	}

	switch strings.ToLower(u.Scheme) {
	case "http", "http+zt":
		defPort = portHTTP
	case "https", "https+zt":
		defPort = portHTTPS
		forceTLS = true
		// github.com/hanzo-ds/go rejects https:// unless secure=true is present.
		if !q.Has("secure") {
			q.Set("secure", "true")
		}
	case "tcps", "clickhouses":
		u.Scheme = "tcp"
		defPort = portNativeTLS
		forceTLS = true
		if !q.Has("secure") {
			q.Set("secure", "true")
		}
	case "tcps+zt", "clickhouses+zt":
		u.Scheme = "tcp+zt"
		defPort = portNativeTLS
		forceTLS = true
		if !q.Has("secure") {
			q.Set("secure", "true")
		}
	default:
		if p := u.Port(); p == portNativeTLS {
			defPort = portNativeTLS
			forceTLS = true
		} else if p == portHTTPS {
			defPort = portHTTPS
			forceTLS = true
		}
	}

	u.RawQuery = q.Encode()
	return u.String(), defPort, forceTLS, opts, nil
}
