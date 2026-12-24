// Copyright © 2026 Hanzo AI. Apache-2.0 License.

package plane

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
	"hanzo.ai/fabric"
	zaptransport "zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
	"zap-proto.io/zip"
)

const (
	// ZapStreamALPN is the canonical ALPN protocol identifier for multiplexed
	// HTTP-over-ZAP streams over Pure-PQ mTLS 1.3 (zap-proto.io/go/transport).
	ZapStreamALPN = "zap-stream/1"

	// zapStreamMethodHTTP is the RPC stream method ordinal carrying
	// zap-proto.io/http binary frames on ALPN "zap-stream/1".
	zapStreamMethodHTTP uint32 = 1

	envZAPTLSCert = "HANZO_ZAP_TLS_CERT"
	envZAPTLSKey  = "HANZO_ZAP_TLS_KEY"
	envZAPTLSCA   = "HANZO_ZAP_TLS_CA"

	zapHandshakeTimeout = 10 * time.Second
)

// newPlaneZAPServer constructs the ZAP server for addr.
//
//   - Unix sockets delegate to zip.NewZAPServer unchanged (preserving SocketMode).
//   - TCP without HANZO_ZAP_TLS_*, HANZO_PQ_TLS_DIR, or canonical
//     /etc/hanzo/pq-zap-tls delegates to zip.NewZAPServer (preserving loopback
//     local dev and fail-closed non-loopback plaintext refusal).
//   - TCP with resolved Pure-PQ credentials (HANZO_ZAP_TLS_{CERT,KEY,CA},
//     HANZO_PQ_TLS_DIR, or fabric.DefaultPQTLSPath) serves unconditional
//     Pure-PQ mTLS 1.3 (ML-KEM-1024 + FIPS 204 ML-DSA) with ALPN dispatch:
//   - ALPN "zap-stream/1" → zap-proto.io/go/transport multiplexed HTTP-over-ZAP
//   - empty ALPN ""       → legacy zap-proto.io/http server (zero breakage)
func newPlaneZAPServer(addr string, h fasthttp.RequestHandler) zip.Server {
	if Network(addr) == "unix" {
		return zip.NewZAPServer(addr, h)
	}
	certVal := strings.TrimSpace(os.Getenv(envZAPTLSCert))
	keyVal := strings.TrimSpace(os.Getenv(envZAPTLSKey))
	caVal := strings.TrimSpace(os.Getenv(envZAPTLSCA))
	if certVal == "" && keyVal == "" && caVal == "" {
		// Delegate to fabric.ResolvePQTLSFiles (the canonical resolver backing
		// sdk/zt.ResolvePQTLSFiles) so HANZO_PQ_TLS_DIR and fabric.DefaultPQTLSPath
		// (/etc/hanzo/pq-zap-tls) are auto-loaded with zero env vars.
		resolved, err := fabric.ResolvePQTLSFiles(fabric.PQTLSFiles{})
		if err != nil {
			return &alpnZAPServer{
				addr:       addr,
				handler:    h,
				resolveErr: fmt.Errorf("plane: resolve ZAP Pure-PQ mTLS bundle for %q: %w", addr, err),
			}
		}
		if resolved.CertFile == "" && resolved.KeyFile == "" && resolved.CAFile == "" {
			return zip.NewZAPServer(addr, h)
		}
		certVal, keyVal, caVal = resolved.CertFile, resolved.KeyFile, resolved.CAFile
	}
	return &alpnZAPServer{
		addr:    addr,
		handler: h,
		certVal: certVal,
		keyVal:  keyVal,
		caVal:   caVal,
	}
}

type alpnZAPServer struct {
	addr       string
	handler    fasthttp.RequestHandler
	certVal    string
	keyVal     string
	caVal      string
	resolveErr error

	mu       sync.Mutex
	ln       net.Listener
	legacyLn *chanListener
	legacy   *zaphttp.Server
	muxSrvs  map[*zaptransport.Server]struct{}
	closed   bool
}

func (s *alpnZAPServer) ListenAndServe() error {
	if s.resolveErr != nil {
		return s.resolveErr
	}
	tlsCfg, err := loadPurePQServerTLSConfig(s.addr, s.certVal, s.keyVal, s.caVal)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	return s.serve(ln, tlsCfg)
}

func (s *alpnZAPServer) serve(ln net.Listener, tlsCfg *tls.Config) error {
	legacyLn := newChanListener(ln.Addr())
	legacySrv := &zaphttp.Server{Handler: s.handler}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		_ = legacyLn.Close()
		return nil
	}
	s.ln = ln
	s.legacyLn = legacyLn
	s.legacy = legacySrv
	s.muxSrvs = make(map[*zaptransport.Server]struct{})
	s.mu.Unlock()

	go func() { _ = legacySrv.Serve(legacyLn) }()

	for {
		raw, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var nerr net.Error
			if errors.As(err, &nerr) && nerr.Timeout() {
				continue
			}
			return err
		}
		go s.handleConn(raw, tlsCfg, legacyLn)
	}
}

func (s *alpnZAPServer) handleConn(raw net.Conn, tlsCfg *tls.Config, legacyLn *chanListener) {
	if tc, ok := raw.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	tc := tls.Server(raw, tlsCfg)
	ctx, cancel := context.WithTimeout(context.Background(), zapHandshakeTimeout)
	err := tc.HandshakeContext(ctx)
	cancel()
	if err != nil {
		_ = tc.Close()
		return
	}
	st := tc.ConnectionState()
	if err := zaptransport.VerifyPurePQTLSState(&st); err != nil {
		_ = tc.Close()
		return
	}

	switch st.NegotiatedProtocol {
	case ZapStreamALPN:
		peer := &peerAddrConn{local: tc.LocalAddr(), remote: tc.RemoteAddr()}
		var muxSrv *zaptransport.Server
		var rmOnce sync.Once
		onClose := func() {
			rmOnce.Do(func() {
				s.mu.Lock()
				delete(s.muxSrvs, muxSrv)
				s.mu.Unlock()
			})
		}
		wrapped := &closeHookConn{Conn: tc, onClose: onClose}
		oneLn := newOneConnListener(wrapped)

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = tc.Close()
			return
		}
		muxSrv = zaptransport.ServeStream(oneLn, nil, func(method uint32, init []byte, stream zaptransport.Stream) {
			s.serveStream(peer, method, init, stream)
		})
		s.muxSrvs[muxSrv] = struct{}{}
		s.mu.Unlock()

	case "":
		if !legacyLn.deliver(tc) {
			_ = tc.Close()
		}

	default:
		_ = tc.Close()
	}
}

func (s *alpnZAPServer) serveStream(peer net.Conn, method uint32, init []byte, stream zaptransport.Stream) {
	if method != zapStreamMethodHTTP {
		return
	}
	ctx := &fasthttp.RequestCtx{}
	ctx.Init2(peer, nil, false)
	defer func() { _ = ctx.Response.CloseBodyStream() }()

	if err := zaphttp.UnmarshalRequest(init, &ctx.Request); err != nil {
		var errResp fasthttp.Response
		errResp.SetStatusCode(fasthttp.StatusBadRequest)
		errResp.Header.SetContentType("text/plain; charset=utf-8")
		errResp.SetBodyString("malformed request frame: " + err.Error())
		if frame, merr := zaphttp.MarshalResponse(&errResp); merr == nil {
			_ = stream.Send(frame)
		}
		return
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				ctx.Response.Reset()
				ctx.Response.SetStatusCode(fasthttp.StatusInternalServerError)
				log.Printf("plane zap-stream: handler panic on %s %s: %v", ctx.Method(), ctx.RequestURI(), r)
			}
		}()
		s.handler(ctx)
	}()

	if ctx.Response.IsBodyStream() {
		head, err := zaphttp.MarshalResponseHead(&ctx.Response)
		if err != nil {
			return
		}
		if err := stream.Send(head); err != nil {
			return
		}
		cw := &zapStreamChunkWriter{stream: stream}
		if err := ctx.Response.BodyWriteTo(cw); err != nil || cw.err != nil {
			return
		}
		_ = stream.Send(zaphttp.MarshalEnd(nil))
		return
	}

	frame, err := zaphttp.MarshalResponse(&ctx.Response)
	if err != nil {
		return
	}
	_ = stream.Send(frame)
}

func (s *alpnZAPServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ln := s.ln
	legacyLn := s.legacyLn
	legacy := s.legacy
	muxSrvs := make([]*zaptransport.Server, 0, len(s.muxSrvs))
	for ms := range s.muxSrvs {
		muxSrvs = append(muxSrvs, ms)
	}
	s.muxSrvs = nil
	s.mu.Unlock()

	var firstErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			firstErr = err
		}
	}
	if legacyLn != nil {
		_ = legacyLn.Close()
	}
	if legacy != nil {
		_ = legacy.Close()
	}
	for _, ms := range muxSrvs {
		_ = ms.Close()
	}
	return firstErr
}

type zapStreamChunkWriter struct {
	stream zaptransport.Stream
	err    error
}

func (w *zapStreamChunkWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if err := w.stream.Context().Err(); err != nil {
		w.err = err
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	chunk := make([]byte, len(p))
	copy(chunk, p)
	if err := w.stream.Send(zaphttp.MarshalData(chunk)); err != nil {
		w.err = err
		return 0, err
	}
	return len(p), nil
}

func loadPurePQServerTLSConfig(addr, certVal, keyVal, caVal string) (*tls.Config, error) {
	if certVal == "" || keyVal == "" || caVal == "" {
		return nil, fmt.Errorf("plane: incomplete ZAP Pure-PQ mTLS config for %q: %s, %s, and %s must all be set",
			addr, envZAPTLSCert, envZAPTLSKey, envZAPTLSCA)
	}
	certPEM, err := readPEMOrFile(certVal, envZAPTLSCert)
	if err != nil {
		return nil, err
	}
	keyPEM, err := readPEMOrFile(keyVal, envZAPTLSKey)
	if err != nil {
		return nil, err
	}
	caPEM, err := readPEMOrFile(caVal, envZAPTLSCA)
	if err != nil {
		return nil, err
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("plane: load ZAP TLS keypair: %w", err)
	}
	if len(cert.Certificate) == 0 {
		return nil, fmt.Errorf("%w: plane: empty ZAP server certificate chain", zaptransport.ErrPurePQRequired)
	}
	for i, der := range cert.Certificate {
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, fmt.Errorf("%w: plane: parse server certificate[%d]: %v", zaptransport.ErrPurePQRequired, i, err)
		}
		if !zaptransport.IsPQCert(parsed) {
			return nil, fmt.Errorf("%w: plane: server certificate[%d] uses %v/%v, want FIPS 204 ML-DSA",
				zaptransport.ErrPurePQRequired, i, parsed.PublicKeyAlgorithm, parsed.SignatureAlgorithm)
		}
	}

	caPool, err := parsePurePQCAPool(caPEM)
	if err != nil {
		return nil, err
	}

	return zaptransport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{ZapStreamALPN},
	}), nil
}

func readPEMOrFile(val, envName string) ([]byte, error) {
	if strings.Contains(val, "-----BEGIN") {
		return []byte(val), nil
	}
	b, err := os.ReadFile(val)
	if err != nil {
		return nil, fmt.Errorf("plane: read %s (%s): %w", envName, val, err)
	}
	return b, nil
}

func parsePurePQCAPool(caPEM []byte) (*x509.CertPool, error) {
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
			return nil, fmt.Errorf("%w: plane: parse CA certificate[%d]: %v", zaptransport.ErrPurePQRequired, found, err)
		}
		if !zaptransport.IsPQCert(parsed) {
			return nil, fmt.Errorf("%w: plane: CA certificate[%d] uses %v/%v, want FIPS 204 ML-DSA",
				zaptransport.ErrPurePQRequired, found, parsed.PublicKeyAlgorithm, parsed.SignatureAlgorithm)
		}
		pool.AddCert(parsed)
		found++
	}
	if found == 0 {
		return nil, fmt.Errorf("%w: plane: CA bundle contains no certificates", zaptransport.ErrPurePQRequired)
	}
	return pool, nil
}

// chanListener adapts accepted connections into a net.Listener for zaphttp.Server.
type chanListener struct {
	addr   net.Addr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener(addr net.Addr) *chanListener {
	return &chanListener{
		addr:   addr,
		conns:  make(chan net.Conn, 64),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) deliver(c net.Conn) bool {
	select {
	case l.conns <- c:
		return true
	case <-l.closed:
		return false
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return l.addr }

// oneConnListener hands one already-handshaked *tls.Conn to zaptransport.ServeStream
// and immediately returns net.ErrClosed on the second Accept so acceptLoop exits
// without holding an idle goroutine for the lifetime of the connection.
type oneConnListener struct {
	addr net.Addr
	mu   sync.Mutex
	conn net.Conn
}

func newOneConnListener(c net.Conn) *oneConnListener {
	return &oneConnListener{addr: c.LocalAddr(), conn: c}
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	c := l.conn
	l.conn = nil
	l.mu.Unlock()
	if c == nil {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l *oneConnListener) Close() error {
	l.mu.Lock()
	c := l.conn
	l.conn = nil
	l.mu.Unlock()
	if c != nil {
		return c.Close()
	}
	return nil
}

func (l *oneConnListener) Addr() net.Addr { return l.addr }

type closeHookConn struct {
	net.Conn
	onClose func()
}

func (c *closeHookConn) Close() error {
	err := c.Conn.Close()
	if c.onClose != nil {
		c.onClose()
	}
	return err
}

// peerAddrConn supplies LocalAddr/RemoteAddr to fasthttp.RequestCtx.Init2
// without touching the underlying multiplexed TLS connection.
type peerAddrConn struct {
	local  net.Addr
	remote net.Addr
}

func (c *peerAddrConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c *peerAddrConn) Write([]byte) (int, error)        { return 0, io.ErrClosedPipe }
func (c *peerAddrConn) Close() error                     { return nil }
func (c *peerAddrConn) LocalAddr() net.Addr              { return c.local }
func (c *peerAddrConn) RemoteAddr() net.Addr             { return c.remote }
func (c *peerAddrConn) SetDeadline(time.Time) error      { return nil }
func (c *peerAddrConn) SetReadDeadline(time.Time) error  { return nil }
func (c *peerAddrConn) SetWriteDeadline(time.Time) error { return nil }
