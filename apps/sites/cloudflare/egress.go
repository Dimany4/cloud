package cloudflare

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"

	"hanzo.ai/cloud/sdk/egress"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
	cloudzt "hanzo.ai/cloud/sdk/zt"
	luxlog "lux.network/log"
	"zap-proto.io/go/transport"
	zaphttp "zap-proto.io/http"
)

const (
	defaultEgressIAM      = "https://hanzo.id"
	defaultEgressAudience = "hanzo-egress"
	egressTokenMargin     = 60 * time.Second
	cloudflareRoutePrefix = "/v1/route/cloudflare/client/v4"
)

// EgressConfigured reports whether HANZO_EGRESS_URL (or EGRESS_URL) is set to
// a valid hanzo-egress endpoint URL.
func EgressConfigured() bool {
	_, err := parseEgressBaseURL(firstEnv("HANZO_EGRESS_URL", "EGRESS_URL"))
	return err == nil
}

// EgressEnforced reports whether HANZO_EGRESS_ENFORCE (or EGRESS_ENFORCE) is
// enabled alongside a valid HANZO_EGRESS_URL.
func EgressEnforced() bool {
	if !EgressConfigured() {
		return false
	}
	v := strings.ToLower(firstEnv("HANZO_EGRESS_ENFORCE", "EGRESS_ENFORCE"))
	return v == "1" || v == "true" || v == "yes"
}

// WithEgress constructs an Edge that routes Cloudflare v4 API calls through
// hanzo-egress (<HANZO_EGRESS_URL>/v1/route/cloudflare/client/v4/...) over
// Pure-PQ mTLS 1.3 ZAP (:9653) or PQ TLS 1.3 HTTP, authenticating with a
// short-lived Hanzo IAM JWT (aud=hanzo-egress) instead of a raw CF_API_TOKEN.
// When HANZO_EGRESS_URL is unset or invalid, returns an unconfigured Edge.
func WithEgress(zoneID string, log luxlog.Logger) *Edge {
	ec := newEgressClientFromEnv()
	if ec == nil {
		return WithEndpoint("", zoneID, "", nil, log)
	}
	apiBase := strings.TrimRight(ec.baseURL.String(), "/") + cloudflareRoutePrefix
	client := &http.Client{
		Timeout:   15 * time.Second,
		Transport: newEgressRoundTripper(http.DefaultTransport),
	}
	e := WithEndpoint("", zoneID, apiBase, client, log)
	e.egress = ec
	return e
}

type egressClient struct {
	mu       sync.Mutex
	baseURL  *url.URL
	iamURL   string
	appID    string
	appKey   string
	audience string
	static   string

	token   string
	expires time.Time
	http    *http.Client
	now     func() time.Time
}

func newEgressClientFromEnv() *egressClient {
	base, err := parseEgressBaseURL(firstEnv("HANZO_EGRESS_URL", "EGRESS_URL"))
	if err != nil {
		return nil
	}
	iamURL := strings.TrimRight(firstEnv("EGRESS_IAM_URL", "HANZO_IAM_URL", "IAM_ENDPOINT"), "/")
	if iamURL == "" {
		iamURL = defaultEgressIAM
	}
	aud := firstEnv("EGRESS_AUDIENCE", "HANZO_EGRESS_AUDIENCE")
	if aud == "" {
		aud = defaultEgressAudience
	}
	return &egressClient{
		baseURL:  base,
		iamURL:   iamURL,
		appID:    firstEnv("EGRESS_CLIENT_ID", "IAM_CLIENT_ID"),
		appKey:   firstEnv("EGRESS_CLIENT_SECRET", "IAM_CLIENT_SECRET"),
		audience: aud,
		static:   firstEnv("EGRESS_TOKEN"),
		http:     &http.Client{Timeout: 10 * time.Second, Transport: cloudzt.HTTPTransport(nil)},
		now:      time.Now,
	}
}

func (c *egressClient) bearer(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.token != "" && c.now().Add(egressTokenMargin).Before(c.expires) {
		tok := c.token
		c.mu.Unlock()
		return tok, nil
	}
	iamURL, appID, appKey, aud, staticTok, hc := c.iamURL, c.appID, c.appKey, c.audience, c.static, c.http
	c.mu.Unlock()

	if appID == "" || appKey == "" {
		if staticTok != "" {
			return staticTok, nil
		}
		return "", fmt.Errorf("cloudflare egress: IAM credentials not configured")
	}

	form := url.Values{
		"grant_type": {"client_credentials"},
		"resource":   {aud},
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, iamURL+"/v1/iam/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(appID, appKey)

	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("cloudflare egress: iam token %s", resp.Status)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.AccessToken == "" {
		return "", fmt.Errorf("cloudflare egress: iam token response missing access_token")
	}
	ttl := time.Duration(out.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	c.mu.Lock()
	c.token = out.AccessToken
	c.expires = c.now().Add(ttl)
	c.mu.Unlock()
	return out.AccessToken, nil
}

func parseEgressBaseURL(raw string) (*url.URL, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("cloudflare egress: empty URL")
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("cloudflare egress: invalid URL %q", raw)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if u.Scheme != "http" && u.Scheme != "https" && !isZAPScheme(u.Scheme) {
		return nil, fmt.Errorf("cloudflare egress: unsupported scheme %q", u.Scheme)
	}
	u.Path = strings.TrimSuffix(strings.TrimRight(u.Path, "/"), "/v1/relay")
	u.RawQuery = ""
	u.Fragment = ""
	return u, nil
}

func isZAPScheme(scheme string) bool {
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "zap", "zaps", "zap+pq", "zap+purepq", "zt", "zap+pq+zt", "zap+purepq+zt", "zap+zt":
		return true
	default:
		return false
	}
}

func firstEnv(names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(getenv(n)); v != "" {
			return v
		}
	}
	return ""
}

func resolveEgressPQTLSFiles() (cloudzt.PQTLSFiles, error) {
	return cloudzt.ResolvePQTLSFiles(cloudzt.PQTLSFiles{
		CAFile:     firstEnv("EGRESS_TLS_CA", "HANZO_ZAP_TLS_CA"),
		CertFile:   firstEnv("EGRESS_TLS_CERT", "HANZO_ZAP_TLS_CERT"),
		KeyFile:    firstEnv("EGRESS_TLS_KEY", "HANZO_ZAP_TLS_KEY"),
		ServerName: firstEnv("EGRESS_TLS_SERVER_NAME", "HANZO_ZAP_TLS_SERVER_NAME"),
	})
}

type egressRoundTripper struct {
	base    http.RoundTripper
	once    sync.Once
	pq      http.RoundTripper
	zapOnce sync.Once
	zap     *purePQZAPTransport
}

func newEgressRoundTripper(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &egressRoundTripper{base: base}
}

func (e *egressRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req != nil && req.URL != nil && isZAPScheme(req.URL.Scheme) {
		e.zapOnce.Do(func() {
			e.zap = &purePQZAPTransport{pools: make(map[string]*zaphttp.Transport)}
		})
		return e.zap.RoundTrip(req)
	}
	if req != nil && req.URL != nil && strings.EqualFold(req.URL.Scheme, "https") {
		e.once.Do(func() {
			if tlsCfg, err := egressHTTPTLSConfig(); err == nil && tlsCfg != nil {
				var tr *http.Transport
				if bt, ok := e.base.(*http.Transport); ok && bt != nil {
					tr = bt.Clone()
				} else {
					tr = egress.CloneTransport()
				}
				tr.TLSClientConfig = tlsCfg
				e.pq = tr
			}
		})
		if e.pq != nil {
			return e.pq.RoundTrip(req)
		}
	}
	return e.base.RoundTrip(req)
}

func egressHTTPTLSConfig() (*tls.Config, error) {
	files, err := resolveEgressPQTLSFiles()
	if err != nil {
		return nil, fmt.Errorf("cloudflare egress: %w", err)
	}
	caFile, certFile, keyFile := files.CAFile, files.CertFile, files.KeyFile
	if caFile == "" && certFile == "" && keyFile == "" {
		return nil, nil
	}
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("cloudflare egress: EGRESS_TLS_CERT and EGRESS_TLS_KEY must both be set")
	}
	cfg := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		MaxVersion:             tls.VersionTLS13,
		SessionTicketsDisabled: true,
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("cloudflare egress: parse CA %q: no certificates found", caFile)
		}
		cfg.RootCAs = pool
	}
	if certFile != "" {
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return transport.PurePQTLSConfig(cfg), nil
}

// purePQZAPTransport dials zap://, zaps://, zap+pq://, zap+purepq://, zt://,
// zap+pq+zt://, zap+purepq+zt://, and zap+zt:// hanzo-egress endpoints strictly
// over Pure-PQ mTLS 1.3 (MLKEM1024 + ML-DSA-65/87). Logical ZT services (e.g.
// zt://egress) dial through the shared hanzo.ai/cloud/sdk/zt fabric dialer.
// Fails closed if client cert, key, or CA are missing or invalid.
type purePQZAPTransport struct {
	mu     sync.Mutex
	pools  map[string]*zaphttp.Transport
	ztDial func(context.Context, string) (net.Conn, error)
}

func (z *purePQZAPTransport) dialZT(ctx context.Context, service string) (net.Conn, error) {
	if z.ztDial != nil {
		return z.ztDial(ctx, service)
	}
	return cloudzt.DialContext(ctx, service)
}

func (z *purePQZAPTransport) poolFor(addr, ztSvc string) *zaphttp.Transport {
	key := addr
	if ztSvc != "" {
		key = "zt://" + ztSvc
	}
	z.mu.Lock()
	defer z.mu.Unlock()
	if tr, ok := z.pools[key]; ok {
		return tr
	}
	tr := zaphttp.Dial("tcp", key)
	tr.SetReadTimeout(0)
	tr.SetDialContext(func(ctx context.Context, network, dialAddr string) (net.Conn, error) {
		return z.dialPurePQZAP(ctx, network, dialAddr, ztSvc)
	})
	z.pools[key] = tr
	return tr
}

func (z *purePQZAPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("cloudflare zap transport: nil request or URL")
	}
	addr := req.URL.Host
	if addr == "" {
		return nil, fmt.Errorf("cloudflare zap transport: empty host in %q", req.URL.String())
	}
	ztSvc, _ := cloudzt.ServiceName(req.URL.Scheme + "://" + addr)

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
			return nil, fmt.Errorf("cloudflare zap transport: read request body: %w", err)
		}
		freq.SetBodyRaw(body)
	}

	fresp := fasthttp.AcquireResponse()
	if err := z.poolFor(addr, ztSvc).DoContext(req.Context(), freq, fresp); err != nil {
		fasthttp.ReleaseResponse(fresp)
		return nil, err
	}

	hdr := make(http.Header)
	fresp.Header.VisitAll(func(k, v []byte) {
		hdr.Add(string(k), string(v))
	})
	status := fresp.StatusCode()
	body := append([]byte(nil), fresp.Body()...)
	fasthttp.ReleaseResponse(fresp)

	return &http.Response{
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		StatusCode:    status,
		Proto:         "ZAP/1.0",
		ProtoMajor:    1,
		ProtoMinor:    0,
		Header:        hdr,
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(bytes.NewReader(body)),
		Request:       req,
	}, nil
}

func (z *purePQZAPTransport) dialPurePQZAP(ctx context.Context, network, addr, ztSvc string) (net.Conn, error) {
	files, err := resolveEgressPQTLSFiles()
	if err != nil {
		return nil, fmt.Errorf("cloudflare zap transport: %w", err)
	}
	certFile, keyFile, caFile := files.CertFile, files.KeyFile, files.CAFile
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, fmt.Errorf("cloudflare zap transport: Pure-PQ mTLS requires EGRESS_TLS/HANZO_ZAP_TLS cert, key, and CA")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("cloudflare zap transport: load client keypair: %w", err)
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("cloudflare zap transport: read CA %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("cloudflare zap transport: parse CA %q: no certificates found", caFile)
	}
	serverName := files.ServerName
	if serverName == "" {
		if ztSvc != "" {
			serverName = cloudzt.MeshServerName(ztSvc, cert)
		} else {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				host = addr
			}
			serverName = host
		}
	}
	tlsCfg := transport.PurePQTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   serverName,
	})
	var tc *tls.Conn
	if ztSvc != "" {
		rawConn, err := z.dialZT(ctx, ztSvc)
		if err != nil {
			return nil, fmt.Errorf("cloudflare zap transport: zt dial %s: %w", ztSvc, err)
		}
		tc = tls.Client(rawConn, tlsCfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
	} else {
		dialer := &tls.Dialer{
			NetDialer: &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second},
			Config:    tlsCfg,
		}
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		var ok bool
		tc, ok = conn.(*tls.Conn)
		if !ok {
			_ = conn.Close()
			return nil, fmt.Errorf("cloudflare zap transport: expected *tls.Conn")
		}
	}
	cs := tc.ConnectionState()
	if err := transport.VerifyPurePQTLSState(&cs); err != nil {
		_ = tc.Close()
		return nil, fmt.Errorf("cloudflare zap transport: pure-pq verification failed: %w", err)
	}
	return tc, nil
}
