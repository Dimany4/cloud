package postgres

// remote.go — a child's side of hanzo-sql: no connection of its own.
//
// A plugin child opens no socket but its session to the host. Every *sql.DB this package
// hands it is a database/sql pool whose connections are streams to the host's "sql"
// service (broker.go). A pooled connection is a stream and costs the server nothing: the
// host takes a backend for the length of a statement or a transaction and gives it back.
// Registry questions (make a store, ask its state, lease it, list stores) are typed
// requests the host answers after checking them against the app that is asking.
//
// Nothing here dials, authenticates or speaks TLS; the process needs the host and nothing
// else, and reaches hanzo-sql the first time it runs a statement, not when it starts.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	link "hanzo.ai/cloud/internal/session"
	"hanzo.ai/cloud/manifest"
	"hanzo.ai/cloud/sdk/dialect"
	"hanzo.ai/namespace"
)

// errHostMoves is what an operation the host alone performs answers in a child: a file
// store moves to hanzo-sql in a process that holds the file and a server connection.
var errHostMoves = errors.New("postgres: a plugin child does not move stores to hanzo-sql; the host does")

func init() { dialect.Server(remoteDriver{}) }

// inSession reports whether this process reaches hanzo-sql through the host: it was
// started by one (it has a socket and runtime dir from it) and the host explicitly
// placed the session marker in CLOUD_SQL_DSN. When the host preserves the real DSN
// (direct SQL mode), the child connects to hanzo-sql directly instead of routing
// through an unconfigured broker.
func inSession() bool {
	return isPluginSubprocess() &&
		strings.TrimSpace(os.Getenv("ZIP_RUNTIME_DIR")) != "" &&
		DSN() == manifest.SQLSessionMarker
}

var (
	childSlotsOnce sync.Once
	childSlots     chan struct{}
)

// hostSession is the process's one connection to the host, shared by every service.
func hostSession() (*link.Conn, error) { return link.Host() }

func slotsHere() chan struct{} {
	childSlotsOnce.Do(func() { childSlots = make(chan struct{}, Budget()) })
	return childSlots
}

// remoteDriver is the driver of every store handle over the session. boot is the
// handle's open window (see Booting); the zero driver, which only names the type, has none.
type remoteDriver struct{ boot *atomic.Bool }

func (remoteDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("postgres: a session connection opens through its connector")
}

// IsPostgres lets hanzo.ai/orm detect PostgreSQL over the host-session proxy
// without importing pgx into plugin children.
func (remoteDriver) IsPostgres() bool { return true }

type remoteConnector struct {
	kind   int64
	schema string
	boot   *atomic.Bool
}

func (c remoteConnector) Driver() driver.Driver { return remoteDriver{boot: c.boot} }

func (c remoteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	h, err := hostSession()
	if err != nil {
		return nil, err
	}
	slots := slotsHere()
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	st, err := h.Open(ctx, Service, msg{op: opConn, n: c.kind, text: c.schema}.bytes())
	if err != nil {
		<-slots
		return nil, err
	}
	return &remoteConn{st: st, slots: slots, boot: c.boot}, nil
}

// remoteDB is a pool over the session for the store in schema (kindStore) or for locks.
func remoteDB(kind int64, schema string) *sql.DB {
	db := sql.OpenDB(remoteConnector{kind: kind, schema: schema, boot: new(atomic.Bool)})
	db.SetMaxOpenConns(poolMax)
	db.SetMaxIdleConns(poolIdle)
	db.SetConnMaxIdleTime(pluginSharedIdleFor)
	return db
}

type remoteConn struct {
	st    *link.Stream
	slots chan struct{}
	seq   uint32
	bad   atomic.Bool
	once  sync.Once
	// txRef is the reference the open transaction was begun under. The transaction is
	// one caller's, so a statement inside it that carries no reference of its own
	// (a migration that runs on the context it was handed, not the one it began with)
	// is that caller's too. It is empty outside a transaction.
	txRef string
	// boot is the handle's open window: while it is set, a statement that carries no
	// reference of its own runs under the "migrate" grant.
	boot *atomic.Bool
}

// ErrOutcomeUnknown is what a statement answers when its connection to the host ended
// after the statement was sent: it may have run, a transaction it was part of is gone, and
// nothing here repeats it. It is never driver.ErrBadConn, which database/sql answers by
// running the statement again on another connection.
var ErrOutcomeUnknown = errors.New("postgres: the connection to the host ended before the statement's outcome was known")

func (c *remoteConn) send(ctx context.Context, m msg) (uint32, error) {
	if !c.IsValid() {
		return 0, driver.ErrBadConn // nothing of this statement was sent: a retry is safe
	}
	c.seq++
	m.seq = c.seq
	if err := c.st.Send(ctx, m.bytes()); err != nil {
		c.bad.Store(true)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%w: %v", ErrOutcomeUnknown, err)
	}
	return m.seq, nil
}

func (c *remoteConn) recv() (msg, error) {
	b, err := c.st.Recv(context.Background())
	if err != nil {
		c.bad.Store(true)
		return msg{}, fmt.Errorf("%w: %v", ErrOutcomeUnknown, err)
	}
	return parseMsg(b)
}

// call is one request and its single answer. A context that ends while it waits asks the
// host to stop the statement, and the connection is not reused after.
func (c *remoteConn) call(ctx context.Context, m msg) (msg, error) {
	if err := ctx.Err(); err != nil {
		return msg{}, err
	}
	if m.ref = refOf(ctx); m.ref == "" {
		m.ref = c.txRef
	}
	if m.ref == "" && c.boot != nil && c.boot.Load() {
		m.ref = "system:migrate"
	}
	seq, err := c.send(ctx, m)
	if err != nil {
		return msg{}, err
	}
	stop := context.AfterFunc(ctx, func() { c.cancel(seq) })
	r, err := c.recv()
	stop()
	if err != nil {
		return msg{}, err
	}
	if r.op == opErr {
		if cerr := ctx.Err(); cerr != nil {
			c.bad.Store(true)
			return msg{}, cerr
		}
		return msg{}, parseErr(r)
	}
	return r, nil
}

func (c *remoteConn) cancel(seq uint32) {
	c.bad.Store(true)
	_ = c.st.Send(context.Background(), msg{op: opCancel, seq: seq}.bytes())
}

func (c *remoteConn) Prepare(q string) (driver.Stmt, error) { return &remoteStmt{c: c, q: q}, nil }
func (c *remoteConn) PrepareContext(_ context.Context, q string) (driver.Stmt, error) {
	return &remoteStmt{c: c, q: q}, nil
}

func (c *remoteConn) Close() error {
	c.once.Do(func() {
		_ = c.st.Close()
		<-c.slots
	})
	return nil
}

func (c *remoteConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *remoteConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	m := msg{op: opBegin, n: int64(o.Isolation)}
	if o.ReadOnly {
		m.blob = []byte{1}
	}
	if _, err := c.call(ctx, m); err != nil {
		return nil, err
	}
	c.txRef = refOf(ctx)
	return remoteTx{c}, nil
}

func (c *remoteConn) Ping(context.Context) error {
	if c.bad.Load() || c.st.Context().Err() != nil {
		return driver.ErrBadConn
	}
	return nil
}

func (c *remoteConn) IsValid() bool { return !c.bad.Load() && c.st.Context().Err() == nil }

func (c *remoteConn) ResetSession(context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	return nil
}

// CheckNamedValue leaves argument conversion to database/sql, whose values are the ones
// the wire carries.
func (c *remoteConn) CheckNamedValue(*driver.NamedValue) error { return driver.ErrSkip }

func (c *remoteConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	blob, err := appendNamed(nil, args)
	if err != nil {
		return nil, err
	}
	r, err := c.call(ctx, msg{op: opExec, text: q, blob: blob})
	if err != nil {
		return nil, err
	}
	return remoteResult(r.n), nil
}

func (c *remoteConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	blob, err := appendNamed(nil, args)
	if err != nil {
		return nil, err
	}
	r, err := c.call(ctx, msg{op: opQuery, text: q, blob: blob})
	if err != nil {
		return nil, err
	}
	if r.op != opCols {
		c.bad.Store(true)
		return nil, fmt.Errorf("postgres: the host answered %d to a query", r.op)
	}
	names, err := readStrings(r.blob)
	if err != nil || len(names)%2 != 0 {
		c.bad.Store(true)
		return nil, errors.New("postgres: the host sent malformed columns")
	}
	half := len(names) / 2
	return &remoteRows{c: c, seq: c.seq, cols: names[:half], types: names[half:]}, nil
}

type remoteResult int64

func (remoteResult) LastInsertId() (int64, error) {
	return 0, errors.New("postgres: LastInsertId is not supported; use RETURNING")
}
func (r remoteResult) RowsAffected() (int64, error) { return int64(r), nil }

type remoteTx struct{ c *remoteConn }

func (t remoteTx) Commit() error {
	_, err := t.c.call(context.Background(), msg{op: opCommit})
	t.c.txRef = ""
	return err
}

func (t remoteTx) Rollback() error {
	_, err := t.c.call(context.Background(), msg{op: opRollback})
	t.c.txRef = ""
	return err
}

// remoteStmt is a statement kept by its text: the host runs every statement unnamed.
type remoteStmt struct {
	c *remoteConn
	q string
}

func (s *remoteStmt) Close() error  { return nil }
func (s *remoteStmt) NumInput() int { return -1 }
func (s *remoteStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("postgres: use ExecContext")
}
func (s *remoteStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("postgres: use QueryContext")
}
func (s *remoteStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.ExecContext(ctx, s.q, args)
}
func (s *remoteStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.QueryContext(ctx, s.q, args)
}

type remoteRows struct {
	c     *remoteConn
	seq   uint32
	cols  []string
	types []string
	batch []byte
	left  int
	done  bool
}

func (r *remoteRows) Columns() []string { return r.cols }

func (r *remoteRows) ColumnTypeDatabaseTypeName(i int) string {
	if i < len(r.types) {
		return r.types[i]
	}
	return ""
}

func (r *remoteRows) Next(dest []driver.Value) error {
	for r.left == 0 {
		if r.done {
			return io.EOF
		}
		m, err := r.c.recv()
		if err != nil {
			r.done = true
			return err
		}
		switch m.op {
		case opRows:
			r.batch, r.left = m.blob, int(m.n)
		case opDone:
			r.done = true
		case opErr:
			r.done = true
			return parseErr(m)
		default:
			r.done = true
			r.c.bad.Store(true)
			return fmt.Errorf("postgres: the host sent %d among rows", m.op)
		}
	}
	if len(r.batch) < 2 {
		r.c.bad.Store(true)
		return errShort
	}
	width := int(r.batch[0])<<8 | int(r.batch[1])
	r.batch = r.batch[2:]
	if width != len(dest) {
		r.c.bad.Store(true)
		return fmt.Errorf("postgres: a row of %d values for %d columns", width, len(dest))
	}
	for i := range dest {
		v, rest, err := readValue(r.batch)
		if err != nil {
			r.c.bad.Store(true)
			return err
		}
		dest[i], r.batch = v, rest
	}
	r.left--
	return nil
}

// Close stops a result that was not read to its end and reads what the host had already
// sent, so the next statement finds the stream at an answer and not in a result.
func (r *remoteRows) Close() error {
	if r.done {
		return nil
	}
	_ = r.c.st.Send(context.Background(), msg{op: opCancel, seq: r.seq}.bytes())
	for !r.done {
		m, err := r.c.recv()
		if err != nil {
			r.done = true
			return nil
		}
		if m.op == opDone || m.op == opErr {
			r.done = true
		}
	}
	return nil
}

// ask is one typed request to the host: a stream that carries it and its answer.
func ask(ctx context.Context, m msg) (msg, error) {
	h, err := hostSession()
	if err != nil {
		return msg{}, err
	}
	st, err := h.Open(ctx, Service, m.bytes())
	if err != nil {
		return msg{}, err
	}
	defer func() { _ = st.Close() }()
	b, err := st.Recv(ctx)
	if err != nil {
		return msg{}, err
	}
	r, err := parseMsg(b)
	if err != nil {
		return msg{}, err
	}
	if r.op == opErr {
		return msg{}, parseErr(r)
	}
	return r, nil
}

func nsKey(ns namespace.Namespace, subsystem string) string { return ns.String() + "\x00" + subsystem }

func remoteEnsure(ctx context.Context, ns namespace.Namespace, subsystem string) (string, error) {
	r, err := ask(ctx, msg{op: opEnsure, text: nsKey(ns, subsystem)})
	return r.text, err
}

func remoteState(ctx context.Context, schema string) (string, int64, error) {
	r, err := ask(ctx, msg{op: opState, text: schema})
	return r.text, r.n, err
}

func remoteExists(ns namespace.Namespace, subsystem string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	r, err := ask(ctx, msg{op: opExists, text: nsKey(ns, subsystem)})
	return r.n == 1, err
}

func remoteNames(m msg) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	r, err := ask(ctx, m)
	if err != nil {
		return nil, err
	}
	return readStrings(r.blob)
}

func remoteLease(ns namespace.Namespace, subsystem, holder string, ttl time.Duration) (bool, time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	r, err := ask(ctx, msg{op: opLease, text: nsKey(ns, subsystem) + "\x00" + holder, n: int64(ttl / time.Second)})
	if err != nil {
		return false, 0, err
	}
	retry, _ := time.ParseDuration(r.text)
	return r.n == 1, retry, nil
}

func remoteUnlease(holder string) error {
	ctx, cancel := context.WithTimeout(context.Background(), unleaseWithin)
	defer cancel()
	_, err := ask(ctx, msg{op: opUnlease, text: holder})
	return err
}

var sharedFacades sync.Map // schema -> *sql.DB

// remoteShared is the one pool a schema's callers share, as Shared's contract says.
func remoteShared(schema string) *sql.DB {
	if db, ok := sharedFacades.Load(schema); ok {
		return db.(*sql.DB)
	}
	db, _ := sharedFacades.LoadOrStore(schema, remoteDB(kindStore, schema))
	return db.(*sql.DB)
}

// refOf is what a statement tells the host about whose it is: the request reference on
// ctx, else the system grant, else nothing.
func refOf(ctx context.Context) string {
	if r := link.RefOf(ctx); r != "" {
		return string(r)
	}
	if g := link.GrantOf(ctx); g != "" {
		return "system:" + g
	}
	return ""
}

// Booting opens db's open window and returns the call that closes it. A store's open
// creates its schema through libraries that issue statements on a context of their
// own, with no way to hand them one; inside the window those statements run under the
// "migrate" grant, which the host allows only to an app that holds it and only on the
// store this handle was made for. A statement with a reference of its own is not
// affected, and nothing outside the window gains anything.
func Booting(db *sql.DB) (end func()) {
	d, ok := db.Driver().(remoteDriver)
	if !ok || d.boot == nil {
		return func() {}
	}
	d.boot.Store(true)
	return func() { d.boot.Store(false) }
}
