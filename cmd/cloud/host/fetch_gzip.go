package host

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"

	s3driver "hanzo.ai/cloud/internal/driver/s3"
	"hanzo.ai/cloud/sdk/egress"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultGzipFetchAttempts = 8
	defaultGzipRetryBase     = 250 * time.Millisecond
	defaultGzipRetryCap      = 5 * time.Second
	defaultGzipFetchTimeout  = 15 * time.Minute
)

var installGzipFetchOnce sync.Once

// installGzipFetchTransport wraps http.DefaultTransport so zip.fetch's
// http.Get(spec.URL) transparently downloads .gz plugin packs with HTTP/1.1
// Range-resume/retry, singleflight deduplication, and on-the-fly gunzip while
// zip still verifies the SHA-256 of the decompressed executable bytes.
func installGzipFetchTransport() {
	installGzipFetchOnce.Do(func() {
		base := http.DefaultTransport
		if tr, ok := base.(*http.Transport); ok {
			base = s3driver.WrapHTTPTransport(tr)
		}
		http.DefaultTransport = newGzipFetchTransport(base)
	})
}

// defaultHTTPTransport returns the underlying *http.Transport beneath any
// gzipFetchTransport installed on http.DefaultTransport.
func defaultHTTPTransport() *http.Transport {
	rt := http.DefaultTransport
	if gz, ok := rt.(*gzipFetchTransport); ok {
		rt = gz.base
	}
	if tr, ok := rt.(*http.Transport); ok {
		return tr
	}
	return egress.CloneTransport()
}

type gzipFetchTransport struct {
	base            http.RoundTripper
	fetchRT         http.RoundTripper
	tempDir         string
	maxAttempts     int
	retryBaseDelay  time.Duration
	downloadTimeout time.Duration

	mu       sync.Mutex
	inflight map[string]*gzipFetchCall
}

type gzipFetchCall struct {
	done       chan struct{}
	waiters    int
	file       *sharedGzipFile
	statusCode int
	status     string
	header     http.Header
	errBody    []byte
	err        error
}

type sharedGzipFile struct {
	path string
	refs atomic.Int64
}

func (f *sharedGzipFile) release() {
	if f != nil && f.refs.Add(-1) == 0 {
		_ = os.Remove(f.path)
	}
}

type gzipFileBody struct {
	gr     *gzip.Reader
	f      *os.File
	shared *sharedGzipFile
	closed atomic.Bool
}

func (b *gzipFileBody) Read(p []byte) (int, error) {
	return b.gr.Read(p)
}

func (b *gzipFileBody) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	err1 := b.gr.Close()
	err2 := b.f.Close()
	b.shared.release()
	return errors.Join(err1, err2)
}

func newGzipFetchTransport(base http.RoundTripper) *gzipFetchTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	fetchRT := base
	if tr, ok := base.(*http.Transport); ok {
		// Disable HTTP/2 for large .gz plugin downloads so CDN HTTP/2 stream
		// idle/duration caps cannot kill slow downloads mid-stream, and disable
		// transparent net/http gzip so byte ranges match the .gz payload.
		c := tr.Clone()
		c.ForceAttemptHTTP2 = false
		c.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
		if c.TLSClientConfig != nil {
			c.TLSClientConfig = c.TLSClientConfig.Clone()
		} else {
			c.TLSClientConfig = &tls.Config{}
		}
		c.TLSClientConfig.MinVersion = tls.VersionTLS13
		c.TLSClientConfig.MaxVersion = tls.VersionTLS13
		c.TLSClientConfig.CurvePreferences = []tls.CurveID{tls.MLKEM1024, tls.X25519MLKEM768}
		c.TLSClientConfig.CipherSuites = nil
		// Force ALPN to HTTP/1.1 only; tr.Clone() preserves NextProtos=["h2","http/1.1"]
		// after net/http upgrades base to HTTP/2, which otherwise makes TLS negotiate h2
		// while TLSNextProto={} tries to parse h2 SETTINGS frames as HTTP/1.1.
		c.TLSClientConfig.NextProtos = []string{"http/1.1"}
		c.DisableCompression = true
		if c.ResponseHeaderTimeout == 0 {
			c.ResponseHeaderTimeout = 60 * time.Second
		}
		fetchRT = c
	}
	return &gzipFetchTransport{
		base:            base,
		fetchRT:         fetchRT,
		maxAttempts:     defaultGzipFetchAttempts,
		retryBaseDelay:  defaultGzipRetryBase,
		downloadTimeout: defaultGzipFetchTimeout,
	}
}

func (t *gzipFetchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.Method != http.MethodGet || req.URL == nil || !strings.HasSuffix(req.URL.Path, ".gz") {
		return t.base.RoundTrip(req)
	}

	key := req.URL.String()
	t.mu.Lock()
	if t.inflight == nil {
		t.inflight = make(map[string]*gzipFetchCall)
	}
	call, joined := t.inflight[key]
	if joined {
		call.waiters++
		t.mu.Unlock()
	} else {
		call = &gzipFetchCall{done: make(chan struct{}), waiters: 1}
		t.inflight[key] = call
		t.mu.Unlock()
		go t.runDownload(key, req, call)
	}

	select {
	case <-call.done:
	case <-req.Context().Done():
		go func() {
			<-call.done
			call.file.release()
		}()
		return nil, req.Context().Err()
	}

	if call.err != nil {
		return nil, call.err
	}
	if call.statusCode != http.StatusOK {
		hdr := http.Header{}
		if call.header != nil {
			hdr = call.header.Clone()
		}
		return &http.Response{
			StatusCode:    call.statusCode,
			Status:        call.status,
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        hdr,
			Body:          io.NopCloser(bytes.NewReader(call.errBody)),
			ContentLength: int64(len(call.errBody)),
			Request:       req,
		}, nil
	}

	f, err := os.Open(call.file.path)
	if err != nil {
		call.file.release()
		return nil, err
	}
	gr, err := gzip.NewReader(f)
	if err != nil {
		_ = f.Close()
		call.file.release()
		return nil, err
	}
	hdr := http.Header{}
	if call.header != nil {
		hdr = call.header.Clone()
	}
	hdr.Del("Content-Length")
	hdr.Del("Content-Encoding")
	hdr.Del("Content-Range")
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          &gzipFileBody{gr: gr, f: f, shared: call.file},
		ContentLength: -1,
		Request:       req,
	}, nil
}

func (t *gzipFetchTransport) runDownload(key string, origReq *http.Request, call *gzipFetchCall) {
	file, code, status, hdr, errBody, err := t.download(origReq)
	t.mu.Lock()
	delete(t.inflight, key)
	if file != nil {
		file.refs.Store(int64(call.waiters))
	}
	call.file = file
	call.statusCode = code
	call.status = status
	call.header = hdr
	call.errBody = errBody
	call.err = err
	close(call.done)
	t.mu.Unlock()
}

func (t *gzipFetchTransport) stagingDir() string {
	if t.tempDir != "" {
		return t.tempDir
	}
	if d := strings.TrimSpace(os.Getenv("CLOUD_PLUGIN_CACHE_DIR")); d != "" {
		return d
	}
	if d := strings.TrimSpace(os.Getenv("CLOUD_DATA_DIR")); d != "" {
		return filepath.Join(d, "plugins")
	}
	if d := strings.TrimSpace(os.Getenv("ZIP_RUNTIME_DIR")); d != "" {
		return d
	}
	return os.TempDir()
}

func (t *gzipFetchTransport) download(origReq *http.Request) (*sharedGzipFile, int, string, http.Header, []byte, error) {
	dir := t.stagingDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		dir = os.TempDir()
		if err2 := os.MkdirAll(dir, 0o700); err2 != nil {
			return nil, 0, "", nil, nil, fmt.Errorf("fetch %s: staging dir: %w", origReq.URL, err)
		}
	}
	tmp, err := os.CreateTemp(dir, "fetch-*.gz.part")
	if err != nil {
		return nil, 0, "", nil, nil, fmt.Errorf("fetch %s: temp file: %w", origReq.URL, err)
	}
	tmpPath := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	attempts := t.maxAttempts
	if attempts < 1 {
		attempts = defaultGzipFetchAttempts
	}
	baseDelay := t.retryBaseDelay
	if baseDelay <= 0 {
		baseDelay = defaultGzipRetryBase
	}
	timeout := t.downloadTimeout
	if timeout <= 0 {
		timeout = defaultGzipFetchTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var (
		written    int64
		total      int64 = -1
		lastErr    error
		lastHeader http.Header
	)

	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			shift := min(attempt-1, 4)
			delay := min(baseDelay<<shift, defaultGzipRetryCap)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, 0, "", nil, nil, fmt.Errorf("fetch %s: %w", origReq.URL, ctx.Err())
			case <-timer.C:
			}
		}

		req := origReq.Clone(ctx)
		req.Header.Set("Accept-Encoding", "identity")
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		} else {
			req.Header.Del("Range")
		}

		resp, err := t.fetchRT.RoundTrip(req)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode >= 500 {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("fetch %s: %s", origReq.URL, resp.Status)
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			_ = resp.Body.Close()
			if total > 0 && written == total {
				if err := tmp.Close(); err != nil {
					return nil, 0, "", nil, nil, err
				}
				keep = true
				return &sharedGzipFile{path: tmpPath}, http.StatusOK, "200 OK", lastHeader, nil, nil
			}
			if err := resetTempFile(tmp); err != nil {
				return nil, 0, "", nil, nil, err
			}
			written = 0
			total = -1
			lastErr = fmt.Errorf("fetch %s: %s", origReq.URL, resp.Status)
			continue
		}

		switch {
		case resp.StatusCode == http.StatusPartialContent && written > 0:
			if cr := resp.Header.Get("Content-Range"); cr != "" {
				if start, tot, ok := parseContentRange(cr); ok {
					if start != written {
						_ = resp.Body.Close()
						if err := resetTempFile(tmp); err != nil {
							return nil, 0, "", nil, nil, err
						}
						lastErr = fmt.Errorf("fetch %s: unexpected Content-Range %q at offset %d", origReq.URL, cr, written)
						written = 0
						total = -1
						continue
					}
					if tot > 0 {
						total = tot
					}
				}
			}
			if total < 0 && resp.ContentLength > 0 {
				total = written + resp.ContentLength
			}
			lastHeader = resp.Header.Clone()

		case resp.StatusCode == http.StatusOK:
			if written > 0 {
				if err := resetTempFile(tmp); err != nil {
					_ = resp.Body.Close()
					return nil, 0, "", nil, nil, err
				}
				written = 0
			}
			total = resp.ContentLength
			lastHeader = resp.Header.Clone()

		default:
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			return nil, resp.StatusCode, resp.Status, resp.Header.Clone(), errBody, nil
		}

		n, copyErr := io.Copy(tmp, resp.Body)
		_ = resp.Body.Close()
		written += n
		if copyErr != nil {
			lastErr = copyErr
			continue
		}
		if total > 0 && written < total {
			lastErr = io.ErrUnexpectedEOF
			continue
		}
		if total < 0 {
			if err := verifyGzipFile(tmp); err != nil {
				if rerr := resetTempFile(tmp); rerr != nil {
					return nil, 0, "", nil, nil, rerr
				}
				written = 0
				lastErr = err
				continue
			}
		}
		if err := tmp.Close(); err != nil {
			return nil, 0, "", nil, nil, err
		}
		keep = true
		return &sharedGzipFile{path: tmpPath}, http.StatusOK, "200 OK", lastHeader, nil, nil
	}

	return nil, 0, "", nil, nil, fmt.Errorf("fetch %s failed after %d attempts: %w", origReq.URL, attempts, lastErr)
}

func resetTempFile(f *os.File) error {
	if err := f.Truncate(0); err != nil {
		return err
	}
	_, err := f.Seek(0, io.SeekStart)
	return err
}

func verifyGzipFile(f *os.File) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	gr, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, gr); err != nil {
		_ = gr.Close()
		return err
	}
	return gr.Close()
}

// parseContentRange parses "bytes <start>-<end>/<total>" (or "/*").
func parseContentRange(v string) (start, total int64, ok bool) {
	v = strings.TrimSpace(v)
	if !strings.HasPrefix(v, "bytes ") {
		return 0, -1, false
	}
	rest := strings.TrimSpace(strings.TrimPrefix(v, "bytes "))
	rangePart, totalPart, found := strings.Cut(rest, "/")
	if !found {
		return 0, -1, false
	}
	startStr, _, found := strings.Cut(rangePart, "-")
	if !found {
		return 0, -1, false
	}
	s, err := strconv.ParseInt(strings.TrimSpace(startStr), 10, 64)
	if err != nil || s < 0 {
		return 0, -1, false
	}
	tot := int64(-1)
	totalPart = strings.TrimSpace(totalPart)
	if totalPart != "*" {
		t, err := strconv.ParseInt(totalPart, 10, 64)
		if err != nil || t < 0 {
			return 0, -1, false
		}
		tot = t
	}
	return s, tot, true
}
