package datastore

// The datastore OLAP mirror — a best-effort projection of the audit
// trail for fleet-wide, long-retention, cross-deployment query. It implements
// audit.Mirror.
//
// The datastore is the natural OLAP audit sink: the table is a MergeTree, which
// is INSERT-ONLY by engine — datastore rejects UPDATE/DELETE against it at parse
// time ("MergeTree does not support mutations"), so the mirror is append-only at
// the storage layer, matching the local chain's discipline. We create the table
// idempotently on first connect (CREATE TABLE IF NOT EXISTS) and insert via the
// canonical datastore-go PrepareBatch → Append → Send idiom (the same the
// provisioning subsystem uses; the driver is already in cloud's module graph, so
// this adds no dependency).
//
// This mirror is NEVER the integrity authority — the local SQLite hash-chain is.
// Its rows carry the same seq + hash so an operator CAN cross-check the OLAP copy
// against the chain, but a mirror gap is a query-completeness issue, not a
// tamper-evidence one. Every mirror error is logged and dropped by the Recorder;
// the request path never sees it.

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	datastore "github.com/hanzo-ds/go"
	"hanzo.ai/cloud/sdk/audit"
	luxlog "lux.network/log"
)

const (
	mirrorQueueSize   = 1024
	mirrorBatchMax    = 128
	mirrorFlushEvery  = 500 * time.Millisecond
	mirrorFlushWithin = 10 * time.Second
	mirrorDropLogMin  = 10 * time.Second
)

// mirror writes audit records to a datastore MergeTree table in bounded async batches.
type mirror struct {
	conn       datastore.Conn
	table      string
	log        luxlog.Logger
	ch         chan audit.Record
	done       chan struct{}
	stopOnce   sync.Once
	closeMu    sync.RWMutex
	closed     bool
	dropped    atomic.Int64
	lastDropNs atomic.Int64
	flushFn    func(context.Context, []audit.Record) error
	breaker    *Breaker
	flushEvery time.Duration
	batchMax   int
}

// newAuditMirror builds the OLAP mirror from operator config, or returns nil when
// no datastore is configured (mirroring is optional — the local chain is the
// authority). It connects lazily-validated (a Ping) and ensures the table exists.
//
// Config (all from env / KMS-injected secrets, never hard-coded):
//
//	CLOUD_AUDIT_DATASTORE_ADDR      host:9000 of the datastore native port
//	CLOUD_AUDIT_DATASTORE_DB        database (default "hanzo")
//	CLOUD_AUDIT_DATASTORE_TABLE     table (default "audit_log")
//	CLOUD_AUDIT_DATASTORE_USER      user
//	CLOUD_AUDIT_DATASTORE_PASSWORD  password (KMS-backed secret)
//
// auditEnv reads CLOUD_AUDIT_DATASTORE_<suffix>; auditEnvOr adds a default when unset.
func auditEnv(suffix string) string {
	return os.Getenv("CLOUD_AUDIT_DATASTORE_" + suffix)
}

func auditEnvOr(suffix, def string) string {
	if v := auditEnv(suffix); v != "" {
		return v
	}
	return def
}

func New(log luxlog.Logger) (audit.Mirror, error) {
	addr := strings.TrimSpace(auditEnv("ADDR"))
	if addr == "" {
		return nil, nil // no datastore configured — local chain only.
	}
	db := auditEnvOr("DB", "hanzo")
	table := auditEnvOr("TABLE", "audit_log")

	var (
		conn datastore.Conn
		err  error
	)
	if IsZAPURL(addr) {
		opts, parseErr := ParseZAPURL(addr)
		if parseErr != nil {
			return nil, fmt.Errorf("audit mirror: %w", parseErr)
		}
		if opts.Auth.Database == "" {
			opts.Auth.Database = db
		}
		if opts.Auth.User == "" {
			opts.Auth.User = auditEnv("USER")
		}
		if opts.Auth.Password == "" {
			opts.Auth.Password = auditEnv("PASSWORD")
		}
		opts.DialTimeout = 5 * time.Second
		zc, zerr := NewZAPClient(opts)
		if zerr != nil {
			return nil, fmt.Errorf("audit mirror: %w", zerr)
		}
		conn = zc.DriverConn()
	} else {
		opts, oerr := buildAuditMirrorOptions(addr, db)
		if oerr != nil {
			return nil, fmt.Errorf("audit mirror: %w", oerr)
		}
		conn, err = datastore.Open(opts)
		if err != nil {
			return nil, fmt.Errorf("audit mirror: open: %w", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("audit mirror: ping %s: %w", addr, err)
	}

	qualified := db + "." + table
	m := newMirror(conn, qualified, log, nil)
	if err := m.ensureTable(ctx); err != nil {
		_ = m.Close()
		return nil, err
	}
	if log != nil {
		log.Info("audit OLAP mirror connected", "addr", addr, "table", qualified, "zap", IsZAPURL(addr))
	}
	return m, nil
}

func buildAuditMirrorOptions(addr, db string) (*datastore.Options, error) {
	explicitTLS := false
	if v := strings.TrimSpace(auditEnv("TLS")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil && b {
			explicitTLS = true
		}
	}
	if strings.Contains(addr, "://") {
		opts, err := ParseDSNForRole(addr, "cloud")
		if err != nil {
			return nil, err
		}
		if opts.Auth.Database == "" {
			opts.Auth.Database = db
		}
		if opts.Auth.Username == "" {
			opts.Auth.Username = auditEnv("USER")
		}
		if opts.Auth.Password == "" {
			opts.Auth.Password = auditEnv("PASSWORD")
		}
		if opts.DialTimeout <= 0 {
			opts.DialTimeout = 5 * time.Second
		}
		if explicitTLS && opts.TLS == nil {
			if err := ConfigureOptions(addr, opts, true, TLSOptions{Role: "cloud"}); err != nil {
				return nil, err
			}
		} else if opts.TLS != nil && len(opts.TLS.Certificates) > 0 && opts.TLS.Certificates[0].Leaf != nil {
			ApplyAuthForMTLS(&opts.Auth, strings.TrimSpace(opts.TLS.Certificates[0].Leaf.Subject.CommonName))
		}
		return opts, nil
	}

	dialAddr, ztDial := PrepareAddr(addr)
	opts := &datastore.Options{
		Addr: []string{dialAddr},
		Auth: datastore.Auth{
			Database: db,
			Username: auditEnv("USER"),
			Password: auditEnv("PASSWORD"),
		},
		DialContext: ztDial,
		DialTimeout: 5 * time.Second,
	}
	if IsHTTPAddr(addr) {
		opts.Protocol = datastore.HTTP
	}
	if err := ConfigureOptions(addr, opts, explicitTLS, TLSOptions{Role: "cloud"}); err != nil {
		return nil, err
	}
	return opts, nil
}

type mirrorConfig struct {
	flushEvery time.Duration
	batchMax   int
	breaker    *Breaker
}

func newMirror(conn datastore.Conn, table string, log luxlog.Logger, flushFn func(context.Context, []audit.Record) error) *mirror {
	return newMirrorWithConfig(conn, table, log, flushFn, mirrorConfig{})
}

func newMirrorWithConfig(conn datastore.Conn, table string, log luxlog.Logger, flushFn func(context.Context, []audit.Record) error, cfg mirrorConfig) *mirror {
	if cfg.flushEvery <= 0 {
		cfg.flushEvery = mirrorFlushEvery
	}
	if cfg.batchMax <= 0 {
		cfg.batchMax = mirrorBatchMax
	}
	if cfg.breaker == nil {
		cfg.breaker = sharedBreaker
	}
	m := &mirror{
		conn:       conn,
		table:      table,
		log:        log,
		ch:         make(chan audit.Record, mirrorQueueSize),
		done:       make(chan struct{}),
		breaker:    cfg.breaker,
		flushEvery: cfg.flushEvery,
		batchMax:   cfg.batchMax,
	}
	if flushFn != nil {
		m.flushFn = flushFn
	} else {
		m.flushFn = m.flushBatch
	}
	go m.loop()
	return m
}

// ensureTable creates the append-only audit table if it does not exist. MergeTree
// = insert-only (mutations rejected at parse time). Partitioned by month and
// ordered for the (org, time) query pattern; seq + hash are carried so the OLAP
// copy is cross-checkable against the local chain.
func (m *mirror) ensureTable(ctx context.Context) error {
	ddl := fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
  seq        UInt64,
  ts         DateTime64(3, 'UTC'),
  actor_org  LowCardinality(String),
  actor_sub  String,
  actor_email String,
  action     LowCardinality(String),
  res_type   LowCardinality(String),
  res_id     String,
  auth_method LowCardinality(String),
  is_admin   UInt8,
  result     LowCardinality(String),
  status     UInt16,
  reason     String,
  source_ip  String,
  user_agent String,
  request_id String,
  method     LowCardinality(String),
  path       String,
  prev_hash  String,
  hash       String
) ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (actor_org, ts, seq)`, m.table)
	if err := m.conn.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("audit mirror: ensure table: %w", err)
	}
	return nil
}

// Append queues one record for best-effort batched delivery to the OLAP mirror.
// The before/after diffs are DELIBERATELY not mirrored — the OLAP copy is for
// query/analytics over the event stream, and keeping the (already-redacted but
// still payload-bearing) diffs out of the fleet warehouse minimizes the blast
// radius of a warehouse compromise. The full record (with diffs) lives only in
// the local, access-controlled chain.
func (m *mirror) Append(_ context.Context, r audit.Record) error {
	if m == nil {
		return nil
	}
	m.closeMu.RLock()
	defer m.closeMu.RUnlock()
	if m.closed {
		return nil
	}
	select {
	case m.ch <- r:
		return nil
	default:
		n := m.dropped.Add(1)
		m.logDrop(n)
		return nil
	}
}

// Close flushes queued audit mirror records and closes the datastore connection.
func (m *mirror) Close() error {
	if m == nil {
		return nil
	}
	var closeErr error
	m.stopOnce.Do(func() {
		m.closeMu.Lock()
		m.closed = true
		close(m.ch)
		m.closeMu.Unlock()
		<-m.done
		if m.conn != nil {
			closeErr = m.conn.Close()
		}
	})
	return closeErr
}

func (m *mirror) loop() {
	defer close(m.done)
	batch := make([]audit.Record, 0, m.batchMax)
	timer := time.NewTimer(m.flushEvery)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	for {
		r, ok := <-m.ch
		if !ok {
			return
		}
		batch = append(batch[:0], r)
		timer.Reset(m.flushEvery)
		closed := false
		for len(batch) < m.batchMax {
			select {
			case next, ok := <-m.ch:
				if !ok {
					closed = true
					goto flush
				}
				batch = append(batch, next)
			case <-timer.C:
				goto flush
			}
		}
	flush:
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if err := m.breaker.Allow(); err != nil {
			if closed {
				return
			}
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), mirrorFlushWithin)
		if err := m.flushFn(ctx, batch); err != nil {
			tripped, shouldLog, suppressed, cooldown := m.breaker.RecordFailure(err)
			if m.log != nil && shouldLog {
				m.log.Warn("audit OLAP mirror batch flush failed",
					"count", len(batch),
					"tripped", tripped,
					"cooldown", cooldown.Round(time.Millisecond),
					"suppressed", suppressed,
					"err", err)
			}
		} else {
			m.breaker.RecordSuccess()
		}
		cancel()
		if closed {
			return
		}
	}
}

func (m *mirror) logDrop(total int64) {
	if m.log == nil {
		return
	}
	now := time.Now().UnixNano()
	prev := m.lastDropNs.Load()
	if now-prev >= int64(mirrorDropLogMin) && m.lastDropNs.CompareAndSwap(prev, now) {
		m.log.Warn("audit OLAP mirror queue full; dropping best-effort mirror record", "dropped_total", total)
	}
}

func (m *mirror) flushBatch(ctx context.Context, recs []audit.Record) error {
	batch, err := m.conn.PrepareBatch(ctx, "INSERT INTO "+m.table+` (
  seq, ts, actor_org, actor_sub, actor_email, action, res_type, res_id,
  auth_method, is_admin, result, status, reason, source_ip, user_agent,
  request_id, method, path, prev_hash, hash)`)
	if err != nil {
		return fmt.Errorf("audit mirror: prepare: %w", err)
	}
	for _, r := range recs {
		if err := batch.Append(
			r.Seq, r.Time.UTC(), r.Actor.Org, r.Actor.Sub, r.Actor.Email,
			r.Action, r.Resource.Type, r.Resource.ID,
			r.Auth.Method, boolToUint8(r.Auth.IsAdmin),
			r.Outcome.Result, uint16(r.Outcome.Status), r.Outcome.Reason,
			r.SourceIP, r.UserAgent, r.RequestID, r.Method, r.Path,
			r.PrevHash, r.Hash,
		); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("audit mirror: append: %w", err)
		}
	}
	return batch.Send()
}

// Checkpoint persists a head-digest checkpoint to an INDEPENDENT digest table in
// the datastore — the AU-9 tail-truncation anchor. Because this lives in a store
// SEPARATE from the local SQLite chain, truncating the chain cannot also rewrite
// the checkpoint history: an external monitor querying this table sees the count
// series and alerts on any regression. Best-effort; a failure is dropped by the
// Recorder (the structured log carries the same digest). Implements
// audit.CheckpointSink.
func (m *mirror) Checkpoint(ctx context.Context, cp audit.Checkpoint) error {
	if err := m.ensureCheckpointTable(ctx); err != nil {
		return err
	}
	batch, err := m.conn.PrepareBatch(ctx, "INSERT INTO "+m.table+"_checkpoints (ts, count, head)")
	if err != nil {
		return fmt.Errorf("audit mirror: checkpoint prepare: %w", err)
	}
	if err := batch.Append(cp.Time.UTC(), cp.Count, cp.Head); err != nil {
		_ = batch.Abort()
		return fmt.Errorf("audit mirror: checkpoint append: %w", err)
	}
	return batch.Send()
}

// ensureCheckpointTable creates the append-only checkpoint digest table. A plain
// MergeTree ordered by time — the monitor reads the latest rows and checks that
// count never decreases.
func (m *mirror) ensureCheckpointTable(ctx context.Context) error {
	ddl := fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s_checkpoints (
  ts    DateTime64(3, 'UTC'),
  count UInt64,
  head  String
) ENGINE = MergeTree
ORDER BY ts`, m.table)
	if err := m.conn.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("audit mirror: ensure checkpoint table: %w", err)
	}
	return nil
}

func boolToUint8(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}
