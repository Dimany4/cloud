// Copyright © 2026 Hanzo AI. Apache-2.0 License.

package plane

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	"hanzo.ai/fabric"
	zaptransport "zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
)

func genPlaneMLDSA65PKI(t *testing.T, dir string) (caFile, srvCertFile, srvKeyFile, cliCertFile, cliKeyFile string, caPool *x509.CertPool, cliPair tls.Certificate) {
	t.Helper()
	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa.GenerateKey(CA): %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "plane-purepq-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA: %v", err)
	}
	caFile = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	caPool = x509.NewCertPool()
	caPool.AddCert(caCert)

	makeLeaf := func(name string) (string, string, tls.Certificate) {
		k, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatalf("mldsa.GenerateKey(%s): %v", name, err)
		}
		tpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tpl, caCert, k.Public(), caKey)
		if err != nil {
			t.Fatalf("create leaf %s: %v", name, err)
		}
		kb, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatalf("marshal key %s: %v", name, err)
		}
		cf := filepath.Join(dir, name+".crt")
		kf := filepath.Join(dir, name+".key")
		if err := os.WriteFile(cf, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(kf, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kb}), 0o600); err != nil {
			t.Fatal(err)
		}
		pair, err := tls.LoadX509KeyPair(cf, kf)
		if err != nil {
			t.Fatal(err)
		}
		return cf, kf, pair
	}

	srvCertFile, srvKeyFile, _ = makeLeaf("cloud-server")
	cliCertFile, cliKeyFile, cliPair = makeLeaf("ingress-client")
	return
}

func TestALPNZapStreamServer_PurePQMuxUnarySSEAndLegacyCompat(t *testing.T) {
	dir := t.TempDir()
	caFile, srvCertFile, srvKeyFile, _, _, caPool, cliPair := genPlaneMLDSA65PKI(t, dir)

	t.Setenv(envZAPTLSCert, srvCertFile)
	t.Setenv(envZAPTLSKey, srvKeyFile)
	t.Setenv(envZAPTLSCA, caFile)

	handler := func(ctx *fasthttp.RequestCtx) {
		switch string(ctx.Path()) {
		case "/v1/echo":
			ctx.SetStatusCode(fasthttp.StatusCreated)
			ctx.Response.Header.Set("Content-Type", "application/json")
			ctx.Response.Header.Set("X-Server", "cloud-9653")
			_ = ctx.Response.Header.AddTrailer("X-Trail")
			ctx.Response.Header.Set("X-Trail", "ok")
			b, _ := json.Marshal(map[string]string{
				"method": string(ctx.Method()),
				"xff":    string(ctx.Request.Header.Peek("X-Forwarded-For")),
				"remote": ctx.RemoteAddr().String(),
				"body":   string(ctx.PostBody()),
			})
			ctx.SetBody(b)
		case "/v1/sse":
			id := string(ctx.QueryArgs().Peek("id"))
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.Response.Header.Set("Content-Type", "text/event-stream")
			ctx.SetBodyStreamWriter(func(w *bufio.Writer) {
				_, _ = fmt.Fprintf(w, "data: %s-1\n\n", id)
				_ = w.Flush()
				_, _ = fmt.Fprintf(w, "data: %s-2\n\n", id)
				_ = w.Flush()
			})
		default:
			ctx.SetStatusCode(fasthttp.StatusNotFound)
		}
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := rawLn.Addr().String()

	tlsCfg, err := loadPurePQServerTLSConfig(addr, srvCertFile, srvKeyFile, caFile)
	if err != nil {
		t.Fatalf("loadPurePQServerTLSConfig: %v", err)
	}
	srv := &alpnZAPServer{addr: addr, handler: handler}
	go func() { _ = srv.serve(rawLn, tlsCfg) }()
	defer srv.Close()

	// 1. Striped Pure-PQ mTLS 1.3 client with ALPN "zap-stream/1": 50 concurrent unary + SSE calls.
	cliTLS := &tls.Config{
		Certificates: []tls.Certificate{cliPair},
		RootCAs:      caPool,
		NextProtos:   []string{ZapStreamALPN},
	}
	conn, err := zaptransport.DialStripedPurePQ("tcp", addr, cliTLS, 4)
	if err != nil {
		t.Fatalf("DialStripedPurePQ: %v", err)
	}
	defer conn.Close()

	st := conn.TLS()
	if st == nil || st.CurveID != tls.MLKEM1024 || st.NegotiatedProtocol != ZapStreamALPN {
		t.Fatalf("unexpected TLS state: %+v", st)
	}

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			freq := fasthttp.AcquireRequest()
			defer fasthttp.ReleaseRequest(freq)
			if idx%3 == 0 {
				freq.Header.SetMethod(fasthttp.MethodGet)
				freq.SetRequestURI("/v1/sse?id=" + strconv.Itoa(idx))
				frame, err := zaphttp.MarshalRequest(freq)
				if err != nil {
					t.Errorf("marshal sse req: %v", err)
					return
				}
				s, err := conn.OpenStream(zapStreamMethodHTTP, frame)
				if err != nil {
					t.Errorf("open sse stream %d: %v", idx, err)
					return
				}
				defer s.CloseSend()
				headFrame, err := s.Recv()
				if err != nil {
					t.Errorf("recv sse head %d: %v", idx, err)
					return
				}
				ft, err := zaphttp.FrameTypeOf(headFrame)
				if err != nil || ft != zaphttp.FrameResponseHead {
					t.Errorf("sse %d head frame type = %#x, err=%v", idx, ft, err)
					return
				}
				var got bytes.Buffer
				var sawEnd bool
				for {
					f, err := s.Recv()
					if err != nil {
						t.Errorf("sse %d recv: %v", idx, err)
						return
					}
					sft, _ := zaphttp.FrameTypeOf(f)
					if sft == zaphttp.FrameEnd {
						sawEnd = true
						break
					}
					chunk, err := zaphttp.DataChunkOf(f)
					if err != nil {
						t.Errorf("sse %d chunk: %v", idx, err)
						return
					}
					got.Write(chunk)
				}
				want := fmt.Sprintf("data: %d-1\n\ndata: %d-2\n\n", idx, idx)
				if !sawEnd || got.String() != want {
					t.Errorf("sse %d got=%q sawEnd=%v want=%q", idx, got.String(), sawEnd, want)
				}
				return
			}

			payload := "hello-" + strconv.Itoa(idx)
			freq.Header.SetMethod(fasthttp.MethodPost)
			freq.SetRequestURI("/v1/echo")
			freq.Header.Set("X-Forwarded-For", "198.51.100.7")
			freq.SetBodyString(payload)
			frame, err := zaphttp.MarshalRequest(freq)
			if err != nil {
				t.Errorf("marshal unary req: %v", err)
				return
			}
			s, err := conn.OpenStream(zapStreamMethodHTTP, frame)
			if err != nil {
				t.Errorf("open unary stream %d: %v", idx, err)
				return
			}
			defer s.CloseSend()
			respFrame, err := s.Recv()
			if err != nil {
				t.Errorf("recv unary %d: %v", idx, err)
				return
			}
			fresp := fasthttp.AcquireResponse()
			defer fasthttp.ReleaseResponse(fresp)
			if err := zaphttp.UnmarshalResponse(respFrame, fresp); err != nil {
				t.Errorf("unmarshal unary %d: %v", idx, err)
				return
			}
			if fresp.StatusCode() != fasthttp.StatusCreated {
				t.Errorf("status %d = %d, want 201", idx, fresp.StatusCode())
				return
			}
			var out map[string]string
			if err := json.Unmarshal(fresp.Body(), &out); err != nil {
				t.Errorf("json %d: %v", idx, err)
				return
			}
			if out["body"] != payload || out["xff"] != "198.51.100.7" || !strings.HasPrefix(out["remote"], "127.0.0.1:") {
				t.Errorf("echo %d = %+v", idx, out)
			}
		}(i)
	}
	wg.Wait()

	// 2. Legacy empty-ALPN Pure-PQ zaphttp client works on the SAME listener.
	legacyTLS := zaptransport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cliPair},
		RootCAs:      caPool,
		ServerName:   "127.0.0.1",
	})
	rawLegacy, err := (&tls.Dialer{Config: legacyTLS}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("legacy Pure-PQ dial: %v", err)
	}
	defer rawLegacy.Close()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(fasthttp.MethodPost)
	req.SetRequestURI("/v1/echo")
	req.SetBodyString("legacy-ok")
	wire, err := zaphttp.MarshalRequest(req)
	if err != nil {
		t.Fatalf("marshal legacy req: %v", err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(wire)))
	if _, err := rawLegacy.Write(hdr[:]); err != nil {
		t.Fatalf("write legacy hdr: %v", err)
	}
	if _, err := rawLegacy.Write(wire); err != nil {
		t.Fatalf("write legacy wire: %v", err)
	}
	if _, err := io.ReadFull(rawLegacy, hdr[:]); err != nil {
		t.Fatalf("read legacy resp hdr: %v", err)
	}
	respBuf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
	if _, err := io.ReadFull(rawLegacy, respBuf); err != nil {
		t.Fatalf("read legacy resp body: %v", err)
	}
	lresp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(lresp)
	if err := zaphttp.UnmarshalResponse(respBuf, lresp); err != nil {
		t.Fatalf("unmarshal legacy resp: %v", err)
	}
	if !strings.Contains(string(lresp.Body()), "legacy-ok") {
		t.Fatalf("legacy resp = %q, want legacy-ok", lresp.Body())
	}

	// 3. Classical X25519 / hybrid X25519MLKEM768 / ECDSA client certs MUST be rejected!
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ecTpl := &x509.Certificate{
		SerialNumber: big.NewInt(99),
		Subject:      pkix.Name{CommonName: "ec-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	ecDER, _ := x509.CreateCertificate(rand.Reader, ecTpl, ecTpl, &ecKey.PublicKey, ecKey)
	ecPair := tls.Certificate{Certificate: [][]byte{ecDER}, PrivateKey: ecKey}

	badConfigs := map[string]*tls.Config{
		"classical-x25519": {
			Certificates:     []tls.Certificate{cliPair},
			RootCAs:          caPool,
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{tls.X25519},
			NextProtos:       []string{ZapStreamALPN},
		},
		"hybrid-x25519mlkem768": {
			Certificates:     []tls.Certificate{cliPair},
			RootCAs:          caPool,
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
			NextProtos:       []string{ZapStreamALPN},
		},
		"ecdsa-client-cert": {
			Certificates:     []tls.Certificate{ecPair},
			RootCAs:          caPool,
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{tls.MLKEM1024},
			NextProtos:       []string{ZapStreamALPN},
		},
	}
	for name, cfg := range badConfigs {
		c, err := tls.Dial("tcp", addr, cfg)
		if err == nil {
			// TLS 1.3 post-handshake client-cert alert arrives on first read.
			_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			var one [1]byte
			_, rerr := c.Read(one[:])
			_ = c.Close()
			if rerr == nil {
				t.Fatalf("server MUST reject %s client", name)
			}
		}
	}
}

func TestALPNZapStreamServer_DefaultPQTLSPathFallback(t *testing.T) {
	dir := t.TempDir()
	caFile, srvCertFile, srvKeyFile, _, _, caPool, cliPair := genPlaneMLDSA65PKI(t, dir)
	// Place server keypair at canonical tls.crt/tls.key alongside ca.crt.
	certBytes, err := os.ReadFile(srvCertFile)
	if err != nil {
		t.Fatal(err)
	}
	keyBytes, err := os.ReadFile(srvKeyFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), certBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.key"), keyBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	_ = caFile

	t.Setenv(envZAPTLSCert, "")
	t.Setenv(envZAPTLSKey, "")
	t.Setenv(envZAPTLSCA, "")
	t.Setenv("HANZO_PQ_TLS_DIR", "")
	t.Cleanup(fabric.SetDefaultPQTLSPathForTest(dir))

	// Reserve a free loopback port, then let newPlaneZAPServer bind it.
	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probeLn.Addr().String()
	_ = probeLn.Close()

	srv := newPlaneZAPServer(addr, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString("zero-env-ok")
	})
	if _, ok := srv.(*alpnZAPServer); !ok {
		t.Fatalf("expected *alpnZAPServer from DefaultPQTLSPath, got %T", srv)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	t.Cleanup(func() { _ = srv.Close() })

	cliTLS := &tls.Config{
		Certificates: []tls.Certificate{cliPair},
		RootCAs:      caPool,
		NextProtos:   []string{ZapStreamALPN},
	}
	var conn zaptransport.Conn
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn, err = zaptransport.DialStripedPurePQ("tcp", addr, cliTLS, 1)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("DialStripedPurePQ zero-env server: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	defer conn.Close()

	freq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(freq)
	freq.Header.SetMethod(fasthttp.MethodGet)
	freq.SetRequestURI("/ping")
	frame, err := zaphttp.MarshalRequest(freq)
	if err != nil {
		t.Fatal(err)
	}
	s, err := conn.OpenStream(zapStreamMethodHTTP, frame)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer s.CloseSend()
	respFrame, err := s.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	fresp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(fresp)
	if err := zaphttp.UnmarshalResponse(respFrame, fresp); err != nil {
		t.Fatalf("UnmarshalResponse: %v", err)
	}
	if string(fresp.Body()) != "zero-env-ok" {
		t.Fatalf("body = %q, want zero-env-ok", fresp.Body())
	}

	// Partial keypair in DefaultPQTLSPath MUST fail closed on ListenAndServe.
	partialDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(partialDir, "tls.crt"), certBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fabric.SetDefaultPQTLSPathForTest(partialDir))
	badSrv := newPlaneZAPServer("127.0.0.1:0", func(*fasthttp.RequestCtx) {})
	if err := badSrv.ListenAndServe(); err == nil {
		_ = badSrv.Close()
		t.Fatal("expected partial DefaultPQTLSPath to fail closed")
	}

	// Absent DefaultPQTLSPath delegates cleanly to zip.NewZAPServer.
	t.Cleanup(fabric.SetDefaultPQTLSPathForTest(filepath.Join(t.TempDir(), "missing")))
	plainSrv := newPlaneZAPServer("127.0.0.1:0", func(*fasthttp.RequestCtx) {})
	if _, isALPN := plainSrv.(*alpnZAPServer); isALPN {
		t.Fatalf("expected zip.NewZAPServer when no TLS bundle exists, got *alpnZAPServer")
	}
}
