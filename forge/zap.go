// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package forge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"

	"hanzo.ai/cloud/sdk/env"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/valyala/fasthttp"
	"zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
)

const (
	// ZAPEndpointEnv configures the internal Pure-PQ mTLS 1.3 ZAP endpoint
	// (e.g. "zap+pq://git.hanzo.svc.cluster.local:9653") for the deployment's
	// forge while keeping its public origin (Host, Origin, and IAM audience)
	// unchanged. When unset and the forge host is HTTPS, standard HTTPS is used.
	ZAPEndpointEnv = "CLOUD_FORGE_ZAP_ENDPOINT"

	zapStreamALPN          = "zap-stream/1"
	zapStreamMethodHTTP    = uint32(1)
	zapMeshInternalSNI     = "hanzo-pq-zap.internal"
	defaultZAPMaxIdleConns = 64
	defaultZAPTLSCacheTTL  = 5 * time.Second
	frameEndDrainLimit     = 64 << 10
)

var zapReqBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// defaultZAPTransport is shared across forge clients in this process so
// periodic IAM JWT rotations reuse warm striped Pure-PQ mTLS 1.3 lanes and
// cached *tls.Config instances with zero re-handshakes.
var defaultZAPTransport = NewPurePQZAPTransport()

// isZAPScheme reports whether scheme targets a ZAP endpoint. Every ZAP scheme
// enforces Pure-PQ mTLS 1.3 unconditionally (no plaintext or classical fallback).
func isZAPScheme(scheme string) bool {
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "zap", "zaps", "zap+pq", "zap+purepq":
		return true
	default:
		return false
	}
}

// parseZAPEndpoint validates an explicit ZAP endpoint URL (zap+pq://,
// zap+purepq://, zap://, zaps://) and returns its host:port dial target.
// Non-ZAP schemes (including http:// and https://) are rejected fail-closed.
func parseZAPEndpoint(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("forge zap: empty endpoint")
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", fmt.Errorf("forge zap: bad endpoint %q: %w", raw, err)
	}
	if !isZAPScheme(u.Scheme) {
		return "", fmt.Errorf("forge zap: refusing non-ZAP endpoint scheme %q (want zap+pq:// or zap://)", u.Scheme)
	}
	if u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("forge zap: endpoint %q must be scheme://host:port", raw)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" || port == "" {
		return "", fmt.Errorf("forge zap: endpoint %q must include host:port", raw)
	}
	return u.Host, nil
}

type zapPeerMode int

const (
	zapPeerUnknown zapPeerMode = iota
	zapPeerMuxStream
	zapPeerLegacyHTTP
)

type zapPoolEntry struct {
	addr       string
	tr         *zaphttp.Transport
	epoch      atomic.Uint64
	prefetched chan net.Conn // 1-slot handoff of an already-handshaked legacy *tls.Conn

	dialMu  sync.Mutex
	dialing chan struct{} // single-flight gate: no mutex held across network I/O
	mode    zapPeerMode
	mux     transport.Conn
}

type cachedPQTLS struct {
	certFile, keyFile, caFile, serverName string
	certMod, keyMod, caMod                time.Time
	certSize, keySize, caSize             int64
	checkedAt                             time.Time
	cfg                                   *tls.Config
}

// PurePQZAPTransport is a pooled http.RoundTripper that carries forge API
// requests over Pure-PQ mTLS 1.3 ZAP (zap-proto.io/go v1.9.10, ML-KEM-1024 +
// FIPS 204 ML-DSA).
//
// Peers negotiating ALPN "zap-stream/1" multiplex concurrent unary and streamed
// requests over a persistent striped Pure-PQ mTLS 1.3 pool (DefaultLanes lanes,
// single-flight dial, zero per-request handshakes, automatic reconnect on drop).
// Legacy zap-proto.io/http peers fall back to a pooled zaphttp.Transport over
// Pure-PQ mTLS 1.3 with trailing FrameEnd draining so connections stay pooled.
//
// Security is unconditional: classical TLS, hybrid downgrade, non-ML-DSA
// certificates, and plaintext are always rejected fail-closed.
type PurePQZAPTransport struct {
	mu           sync.RWMutex
	pools        map[string]*zapPoolEntry
	lanes        int
	maxIdleConns int
	tlsConfig    *tls.Config
	certEnvs     []string
	keyEnvs      []string
	caEnvs       []string

	tlsMu       sync.RWMutex
	tlsCache    map[string]*cachedPQTLS
	tlsCacheTTL time.Duration
	tlsLoads    atomic.Int64
}

// NewPurePQZAPTransport returns a pooled Pure-PQ mTLS 1.3 ZAP RoundTripper
// loading client credentials from FORGE_ZAP_TLS_{CERT,KEY,CA}, falling back to
// HANZO_ZAP_TLS_{CERT,KEY,CA}, HANZO_PQ_TLS_DIR, and canonical
// /etc/hanzo/pq-zap-tls.
func NewPurePQZAPTransport() *PurePQZAPTransport {
	return &PurePQZAPTransport{
		pools:        make(map[string]*zapPoolEntry),
		lanes:        transport.DefaultLanes(),
		maxIdleConns: defaultZAPMaxIdleConns,
		certEnvs:     []string{"FORGE_ZAP_TLS_CERT", "HANZO_ZAP_TLS_CERT"},
		keyEnvs:      []string{"FORGE_ZAP_TLS_KEY", "HANZO_ZAP_TLS_KEY"},
		caEnvs:       []string{"FORGE_ZAP_TLS_CA", "HANZO_ZAP_TLS_CA"},
		tlsCache:     make(map[string]*cachedPQTLS),
		tlsCacheTTL:  defaultZAPTLSCacheTTL,
	}
}

// forTarget returns an http.RoundTripper that dials targetAddr over Pure-PQ
// mTLS 1.3 ZAP while preserving the caller's original request Host and URI.
func (z *PurePQZAPTransport) forTarget(targetAddr string) http.RoundTripper {
	return &zapTargetTransport{base: z, targetAddr: targetAddr}
}

type zapTargetTransport struct {
	base       *PurePQZAPTransport
	targetAddr string
}

func (t *zapTargetTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.base.roundTripTo(req, t.targetAddr)
}

// RoundTrip executes req over a pooled Pure-PQ mTLS 1.3 ZAP connection to
// req.URL.Host.
func (z *PurePQZAPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("forge zap: nil request or URL")
	}
	return z.roundTripTo(req, req.URL.Host)
}

func (z *PurePQZAPTransport) roundTripTo(req *http.Request, addr string) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("forge zap: nil request or URL")
	}
	if addr == "" {
		return nil, fmt.Errorf("forge zap: empty host in %q", req.URL.String())
	}

	freq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(freq)

	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	freq.Header.SetMethod(method)
	freq.SetRequestURI(req.URL.RequestURI())
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	if host == "" {
		host = addr
	}
	freq.Header.SetHost(host)

	for k, vals := range req.Header {
		for i, v := range vals {
			if i == 0 {
				freq.Header.Set(k, v)
			} else {
				freq.Header.Add(k, v)
			}
		}
	}

	if req.Body != nil {
		body, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("forge zap: read request body: %w", err)
		}
		freq.SetBodyRaw(body)
	}

	entry := z.poolFor(addr)

	muxConn, isMux, err := z.acquireMux(req.Context(), entry)
	if err != nil {
		return nil, err
	}
	if isMux {
		return z.roundTripMux(req, entry, muxConn, freq)
	}
	return z.roundTripLegacy(req, entry, freq)
}

func (z *PurePQZAPTransport) poolFor(addr string) *zapPoolEntry {
	z.mu.RLock()
	if entry, ok := z.pools[addr]; ok {
		z.mu.RUnlock()
		return entry
	}
	z.mu.RUnlock()

	z.mu.Lock()
	defer z.mu.Unlock()
	if entry, ok := z.pools[addr]; ok {
		return entry
	}
	tr := zaphttp.Dial("tcp", addr)
	tr.SetReadTimeout(0)
	maxIdle := z.maxIdleConns
	if maxIdle <= 0 {
		maxIdle = defaultZAPMaxIdleConns
	}
	tr.SetMaxIdleConns(maxIdle)
	entry := &zapPoolEntry{
		addr:       addr,
		tr:         tr,
		prefetched: make(chan net.Conn, 1),
	}
	tr.SetDialContext(func(ctx context.Context, network, dialAddr string) (net.Conn, error) {
		select {
		case c := <-entry.prefetched:
			return c, nil
		default:
			return z.dialPurePQ(ctx, network, dialAddr, nil)
		}
	})
	z.pools[addr] = entry
	return entry
}

func (z *PurePQZAPTransport) acquireMux(ctx context.Context, entry *zapPoolEntry) (transport.Conn, bool, error) {
	for {
		entry.dialMu.Lock()
		if entry.mode == zapPeerLegacyHTTP {
			entry.dialMu.Unlock()
			return nil, false, nil
		}
		if entry.mux != nil && !entry.mux.IsClosed() {
			c := entry.mux
			entry.dialMu.Unlock()
			return c, true, nil
		}
		if ch := entry.dialing; ch != nil {
			entry.dialMu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return nil, false, context.Cause(ctx)
			}
		}
		ch := make(chan struct{})
		entry.dialing = ch
		entry.dialMu.Unlock()

		conn, mode, err := z.dialStripedMux(ctx, entry)

		entry.dialMu.Lock()
		if err == nil {
			entry.mode = mode
			entry.mux = conn
		}
		entry.dialing = nil
		close(ch)
		entry.dialMu.Unlock()

		if err != nil {
			return nil, false, err
		}
		return conn, mode == zapPeerMuxStream, nil
	}
}

func (z *PurePQZAPTransport) dialStripedMux(ctx context.Context, entry *zapPoolEntry) (transport.Conn, zapPeerMode, error) {
	addr := entry.addr
	tlsCfg, err := z.loadClientTLS(addr)
	if err != nil {
		return nil, zapPeerUnknown, err
	}
	alpnCfg := tlsCfg.Clone()
	alpnCfg.NextProtos = []string{zapStreamALPN}

	// Probe lane 0 at the raw Pure-PQ *tls.Conn layer so a legacy zaphttp peer
	// reuses the already-handshaked connection with zero wasted handshake.
	rawFirst, err := z.dialPurePQ(ctx, "tcp", addr, []string{zapStreamALPN})
	if err != nil {
		return nil, zapPeerUnknown, err
	}
	tc := rawFirst.(*tls.Conn)
	if tc.ConnectionState().NegotiatedProtocol != zapStreamALPN {
		select {
		case entry.prefetched <- tc:
		default:
			_ = tc.Close()
		}
		return nil, zapPeerLegacyHTTP, nil
	}
	first := transport.NewStreamConn(tc, nil, nil)

	lanes := z.lanes
	if lanes <= 0 {
		lanes = transport.DefaultLanes()
	}
	if lanes == 1 {
		return first, zapPeerMuxStream, nil
	}

	conns := make([]transport.Conn, lanes)
	conns[0] = first
	var wg sync.WaitGroup
	for i := 1; i < lanes; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, derr := transport.DialContextPurePQ(ctx, "tcp", addr, alpnCfg)
			if derr != nil {
				return
			}
			if st := c.TLS(); st == nil || st.NegotiatedProtocol != zapStreamALPN {
				_ = c.Close()
				return
			}
			conns[idx] = c
		}(i)
	}
	wg.Wait()

	live := make([]transport.Conn, 0, lanes)
	for _, c := range conns {
		if c != nil {
			live = append(live, c)
		}
	}
	return transport.NewStripedConn(live...), zapPeerMuxStream, nil
}

func (z *PurePQZAPTransport) evictMux(entry *zapPoolEntry, dead transport.Conn) {
	entry.dialMu.Lock()
	if entry.mux == dead {
		entry.mux = nil
		_ = dead.Close()
	}
	entry.dialMu.Unlock()
}

func (z *PurePQZAPTransport) roundTripMux(req *http.Request, entry *zapPoolEntry, conn transport.Conn, freq *fasthttp.Request) (*http.Response, error) {
	bp := zapReqBufPool.Get().(*[]byte)
	reqBytes, err := zaphttp.AppendRequest((*bp)[:0], freq)
	if err != nil {
		*bp = (*bp)[:0]
		zapReqBufPool.Put(bp)
		return nil, fmt.Errorf("forge zap: marshal request: %w", err)
	}
	defer func() {
		if cap(reqBytes) <= 1<<20 {
			*bp = reqBytes[:0]
			zapReqBufPool.Put(bp)
		}
	}()

	var stream transport.Stream
	var head []byte
	var stop func() bool

	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			var isMux bool
			conn, isMux, err = z.acquireMux(req.Context(), entry)
			if err != nil {
				return nil, err
			}
			if !isMux {
				return z.roundTripLegacy(req, entry, freq)
			}
		}
		stream, err = conn.OpenStream(zapStreamMethodHTTP, reqBytes)
		if err != nil {
			if attempt == 0 && req.Context().Err() == nil && isStaleZAPConnErr(err) {
				z.evictMux(entry, conn)
				continue
			}
			return nil, err
		}
		stop = context.AfterFunc(req.Context(), func() { _ = stream.CloseSend() })
		head, err = stream.Recv()
		if err != nil {
			stop()
			_ = stream.CloseSend()
			if attempt == 0 && req.Context().Err() == nil && isStaleZAPConnErr(err) {
				z.evictMux(entry, conn)
				continue
			}
			if req.Context().Err() != nil {
				return nil, context.Cause(req.Context())
			}
			return nil, err
		}
		break
	}

	ft, err := zaphttp.FrameTypeOf(head)
	if err != nil {
		stop()
		_ = stream.CloseSend()
		return nil, fmt.Errorf("forge zap: response frame type: %w", err)
	}

	fresp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(fresp)

	if ft == zaphttp.FrameResponseHead {
		if err := zaphttp.UnmarshalResponseHead(head, fresp); err != nil {
			stop()
			_ = stream.CloseSend()
			return nil, fmt.Errorf("forge zap: unmarshal response head: %w", err)
		}
		hdr := copyFastHTTPHeaders(&fresp.Header)
		status := fresp.StatusCode()
		return &http.Response{
			Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
			StatusCode:    status,
			Proto:         "ZAP/1.0",
			ProtoMajor:    1,
			ProtoMinor:    0,
			Header:        hdr,
			ContentLength: -1,
			Request:       req,
			Body: &zapMuxStreamBody{
				s:    stream,
				stop: stop,
			},
		}, nil
	}

	stop()
	_ = stream.CloseSend()
	if err := zaphttp.UnmarshalResponse(head, fresp); err != nil {
		return nil, fmt.Errorf("forge zap: unmarshal response: %w", err)
	}
	hdr := copyFastHTTPHeaders(&fresp.Header)
	status := fresp.StatusCode()
	body := append([]byte(nil), fresp.Body()...)
	return &http.Response{
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		StatusCode:    status,
		Proto:         "ZAP/1.0",
		ProtoMajor:    1,
		ProtoMinor:    0,
		Header:        hdr,
		ContentLength: int64(len(body)),
		Request:       req,
		Body:          io.NopCloser(bytes.NewReader(body)),
	}, nil
}

func (z *PurePQZAPTransport) roundTripLegacy(req *http.Request, entry *zapPoolEntry, freq *fasthttp.Request) (*http.Response, error) {
	fresp := fasthttp.AcquireResponse()
	gen := entry.epoch.Load()
	err := entry.tr.DoContext(req.Context(), freq, fresp)
	if err != nil && req.Context().Err() == nil && isStaleZAPConnErr(err) {
		if entry.epoch.CompareAndSwap(gen, gen+1) {
			entry.tr.CloseIdleConnections()
		}
		fresp.Reset()
		err = entry.tr.DoContext(req.Context(), freq, fresp)
	}
	if err != nil {
		fasthttp.ReleaseResponse(fresp)
		return nil, err
	}

	hdr := copyFastHTTPHeaders(&fresp.Header)
	status := fresp.StatusCode()
	resp := &http.Response{
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		StatusCode:    status,
		Proto:         "ZAP/1.0",
		ProtoMajor:    1,
		ProtoMinor:    0,
		Header:        hdr,
		ContentLength: -1,
		Request:       req,
	}

	if fresp.IsBodyStream() {
		resp.Body = &zapStreamBody{
			rc:   fresp.BodyStream(),
			resp: fresp,
		}
		return resp, nil
	}

	body := append([]byte(nil), fresp.Body()...)
	fasthttp.ReleaseResponse(fresp)
	resp.ContentLength = int64(len(body))
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

func copyFastHTTPHeaders(h *fasthttp.ResponseHeader) http.Header {
	hdr := make(http.Header)
	h.VisitAll(func(k, v []byte) {
		hdr.Add(string(k), string(v))
	})
	return hdr
}

type zapMuxStreamBody struct {
	s         transport.Stream
	stop      func() bool
	rest      []byte
	done      bool
	err       error
	closeOnce sync.Once
}

func (b *zapMuxStreamBody) Read(p []byte) (int, error) {
	if len(b.rest) > 0 {
		n := copy(p, b.rest)
		b.rest = b.rest[n:]
		return n, nil
	}
	if b.done {
		return 0, io.EOF
	}
	if b.err != nil {
		return 0, b.err
	}
	for {
		chunk, err := b.s.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				b.done = true
				return 0, io.EOF
			}
			b.err = err
			return 0, err
		}
		if len(chunk) == 0 {
			continue
		}
		n := copy(p, chunk)
		if n < len(chunk) {
			b.rest = chunk[n:]
		}
		return n, nil
	}
}

func (b *zapMuxStreamBody) Close() error {
	var err error
	b.closeOnce.Do(func() {
		if b.stop != nil {
			b.stop()
		}
		if b.s != nil {
			err = b.s.CloseSend()
		}
	})
	return err
}

// zapStreamBody wraps a legacy zap-proto.io/http streamReader and drains the
// trailing FrameEnd frame on Close so the Pure-PQ connection returns cleanly
// to the idle pool instead of closing and triggering a new PQ handshake.
type zapStreamBody struct {
	rc     io.Reader
	resp   *fasthttp.Response
	eof    bool
	closed bool
}

func (b *zapStreamBody) Read(p []byte) (int, error) {
	if b.rc == nil {
		return 0, io.EOF
	}
	n, err := b.rc.Read(p)
	if errors.Is(err, io.EOF) {
		b.eof = true
	}
	return n, err
}

func (b *zapStreamBody) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	// Drain any trailing FrameEnd (and tiny unread tail) so zaphttp's
	// streamReader marks the stream done and returns the Pure-PQ conn to pool.
	if !b.eof && b.rc != nil {
		_, _ = io.CopyN(io.Discard, b.rc, frameEndDrainLimit)
	}
	var err error
	if c, ok := b.rc.(io.Closer); ok {
		err = c.Close()
	}
	fasthttp.ReleaseResponse(b.resp)
	b.resp = nil
	b.rc = nil
	return err
}

func (z *PurePQZAPTransport) loadClientTLS(addr string) (*tls.Config, error) {
	if z.tlsConfig != nil {
		return z.hardenInjectedTLS(addr)
	}

	resolved, err := cloudzt.ResolvePQTLSFiles(cloudzt.PQTLSFiles{
		CertFile:   env.First(z.certEnvs...),
		KeyFile:    env.First(z.keyEnvs...),
		CAFile:     env.First(z.caEnvs...),
		ServerName: env.First("FORGE_ZAP_TLS_SERVER_NAME", "HANZO_ZAP_TLS_SERVER_NAME"),
	})
	if err != nil {
		return nil, fmt.Errorf("%w: forge zap: %w", transport.ErrPurePQRequired, err)
	}
	certFile, keyFile, caFile := resolved.CertFile, resolved.KeyFile, resolved.CAFile
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, fmt.Errorf("%w: forge zap requires Pure-PQ mTLS cert, key, and CA (set %s, %s, %s, HANZO_PQ_TLS_DIR, or mount %s)",
			transport.ErrPurePQRequired,
			strings.Join(z.certEnvs, "/"),
			strings.Join(z.keyEnvs, "/"),
			strings.Join(z.caEnvs, "/"),
			cloudzt.DefaultPQTLSPath)
	}

	envServerName := resolved.ServerName
	cacheKey := addr + "|" + envServerName

	now := time.Now()
	ttl := z.tlsCacheTTL
	if ttl <= 0 {
		ttl = defaultZAPTLSCacheTTL
	}

	z.tlsMu.RLock()
	cached := z.tlsCache[cacheKey]
	if cached != nil &&
		cached.certFile == certFile && cached.keyFile == keyFile && cached.caFile == caFile &&
		now.Sub(cached.checkedAt) < ttl {
		cfg := cached.cfg
		z.tlsMu.RUnlock()
		return cfg, nil
	}
	z.tlsMu.RUnlock()

	z.tlsMu.Lock()
	defer z.tlsMu.Unlock()
	cached = z.tlsCache[cacheKey]
	if cached != nil &&
		cached.certFile == certFile && cached.keyFile == keyFile && cached.caFile == caFile &&
		now.Sub(cached.checkedAt) < ttl {
		return cached.cfg, nil
	}

	certSt, err := os.Stat(certFile)
	if err != nil {
		return nil, fmt.Errorf("forge zap: stat client cert %q: %w", certFile, err)
	}
	keySt, err := os.Stat(keyFile)
	if err != nil {
		return nil, fmt.Errorf("forge zap: stat client key %q: %w", keyFile, err)
	}
	caSt, err := os.Stat(caFile)
	if err != nil {
		return nil, fmt.Errorf("forge zap: stat CA %q: %w", caFile, err)
	}

	if cached != nil &&
		cached.certFile == certFile && cached.keyFile == keyFile && cached.caFile == caFile &&
		cached.certMod.Equal(certSt.ModTime()) && cached.certSize == certSt.Size() &&
		cached.keyMod.Equal(keySt.ModTime()) && cached.keySize == keySt.Size() &&
		cached.caMod.Equal(caSt.ModTime()) && cached.caSize == caSt.Size() {
		cached.checkedAt = now
		return cached.cfg, nil
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("forge zap: load client keypair: %w", err)
	}
	if err := verifyPQClientCert(cert); err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("forge zap: read CA %q: %w", caFile, err)
	}
	pool, err := parsePQCAPool(caPEM)
	if err != nil {
		return nil, err
	}

	serverName := resolveZAPServerName(addr, envServerName, cert)
	base := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   serverName,
	}
	cfg := transport.PurePQTLSConfig(base)
	z.tlsLoads.Add(1)
	z.tlsCache[cacheKey] = &cachedPQTLS{
		certFile:   certFile,
		keyFile:    keyFile,
		caFile:     caFile,
		serverName: serverName,
		certMod:    certSt.ModTime(),
		keyMod:     keySt.ModTime(),
		caMod:      caSt.ModTime(),
		certSize:   certSt.Size(),
		keySize:    keySt.Size(),
		caSize:     caSt.Size(),
		checkedAt:  now,
		cfg:        cfg,
	}
	return cfg, nil
}

func (z *PurePQZAPTransport) hardenInjectedTLS(addr string) (*tls.Config, error) {
	cacheKey := "injected|" + addr
	z.tlsMu.RLock()
	if cached := z.tlsCache[cacheKey]; cached != nil {
		cfg := cached.cfg
		z.tlsMu.RUnlock()
		return cfg, nil
	}
	z.tlsMu.RUnlock()

	z.tlsMu.Lock()
	defer z.tlsMu.Unlock()
	if cached := z.tlsCache[cacheKey]; cached != nil {
		return cached.cfg, nil
	}
	if z.tlsConfig.InsecureSkipVerify {
		return nil, errors.New("refusing InsecureSkipVerify on Pure-PQ ZAP transport")
	}
	for i := range z.tlsConfig.Certificates {
		if err := verifyPQClientCert(z.tlsConfig.Certificates[i]); err != nil {
			return nil, err
		}
	}
	base := z.tlsConfig.Clone()
	if base.ServerName == "" {
		var cert tls.Certificate
		if len(base.Certificates) > 0 {
			cert = base.Certificates[0]
		}
		base.ServerName = resolveZAPServerName(addr, "", cert)
	}
	cfg := transport.PurePQTLSConfig(base)
	z.tlsLoads.Add(1)
	z.tlsCache[cacheKey] = &cachedPQTLS{cfg: cfg, checkedAt: time.Now()}
	return cfg, nil
}

func (z *PurePQZAPTransport) dialPurePQ(ctx context.Context, network, addr string, nextProtos []string) (net.Conn, error) {
	tlsCfg, err := z.loadClientTLS(addr)
	if err != nil {
		return nil, err
	}
	if len(nextProtos) > 0 {
		tlsCfg = tlsCfg.Clone()
		tlsCfg.NextProtos = nextProtos
	}
	nd := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	rawConn, err := nd.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if tcp, ok := rawConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetKeepAlivePeriod(30 * time.Second)
	}
	tc := tls.Client(rawConn, tlsCfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	cs := tc.ConnectionState()
	if err := transport.VerifyPurePQTLSState(&cs); err != nil {
		_ = tc.Close()
		return nil, fmt.Errorf("forge zap: pure-pq verification failed: %w", err)
	}
	return tc, nil
}

// CloseIdleConnections closes all idle pooled ZAP connections across targets.
func (z *PurePQZAPTransport) CloseIdleConnections() {
	z.mu.RLock()
	entries := make([]*zapPoolEntry, 0, len(z.pools))
	for _, e := range z.pools {
		entries = append(entries, e)
	}
	z.mu.RUnlock()
	for _, e := range entries {
		e.tr.CloseIdleConnections()
		e.dialMu.Lock()
		if e.mux != nil {
			_ = e.mux.Close()
			e.mux = nil
		}
		e.dialMu.Unlock()
	}
}

// Close tears down all pooled connections and clears cached TLS configs.
func (z *PurePQZAPTransport) Close() error {
	z.CloseIdleConnections()
	z.tlsMu.Lock()
	clear(z.tlsCache)
	z.tlsMu.Unlock()
	return nil
}

func resolveZAPServerName(addr, envServerName string, cert tls.Certificate) string {
	if envServerName != "" {
		return envServerName
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	isCrossNSSvc := (strings.HasSuffix(h, ".svc.cluster.local") || strings.HasSuffix(h, ".svc")) &&
		!strings.HasSuffix(h, ".hanzo.svc.cluster.local") &&
		!strings.HasSuffix(h, ".hanzo.svc")
	isBareLogical := h != "" && !strings.Contains(h, ".") && h != "localhost"
	if (isCrossNSSvc || isBareLogical) && len(cert.Certificate) > 0 {
		if leaf, perr := x509.ParseCertificate(cert.Certificate[0]); perr == nil && leaf.Subject.CommonName == zapMeshInternalSNI {
			return zapMeshInternalSNI
		}
	}
	return host
}

func verifyPQClientCert(cert tls.Certificate) error {
	if len(cert.Certificate) == 0 {
		if cert.Leaf != nil && transport.IsPQCert(cert.Leaf) {
			return nil
		}
		return fmt.Errorf("%w: forge zap empty client certificate", transport.ErrPurePQRequired)
	}
	for i, der := range cert.Certificate {
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("%w: forge zap parse client cert[%d]: %v", transport.ErrPurePQRequired, i, err)
		}
		if !transport.IsPQCert(parsed) {
			return fmt.Errorf("%w: forge zap client cert[%d] uses %v/%v, want FIPS 204 ML-DSA",
				transport.ErrPurePQRequired, i, parsed.PublicKeyAlgorithm, parsed.SignatureAlgorithm)
		}
	}
	return nil
}

func parsePQCAPool(caPEM []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	rest := caPEM
	found := 0
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		parsed, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%w: forge zap parse CA cert[%d]: %v", transport.ErrPurePQRequired, found, err)
		}
		if !transport.IsPQCert(parsed) {
			return nil, fmt.Errorf("%w: forge zap CA cert[%d] uses %v/%v, want FIPS 204 ML-DSA",
				transport.ErrPurePQRequired, found, parsed.PublicKeyAlgorithm, parsed.SignatureAlgorithm)
		}
		pool.AddCert(parsed)
		found++
	}
	if found == 0 {
		return nil, fmt.Errorf("%w: forge zap CA bundle contains no certificates", transport.ErrPurePQRequired)
	}
	return pool, nil
}

func isStaleZAPConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, transport.ErrClosed) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "use of closed network connection")
}
