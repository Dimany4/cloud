package research

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	pgxstdlib "github.com/hanzoai/pgx/v5/stdlib"

	"hanzo.ai/cloud/internal/sqltest"
)

// recordingPgxConnector presents the exact github.com/hanzoai/pgx/v5/stdlib
// driver type that internal/driver/postgres returns for PostgreSQL pools,
// capturing every SQL statement issued by openStore so regressions in
// orm.AdaptSQL dialect detection fail even when CLOUD_TEST_SQL_DSN is unset.
type recordingPgxConnector struct {
	mu    sync.Mutex
	stmts []string
}

func (c *recordingPgxConnector) Connect(context.Context) (driver.Conn, error) {
	return &recordingPgxConn{rec: c}, nil
}

func (c *recordingPgxConnector) Driver() driver.Driver {
	return pgxstdlib.GetDefaultDriver()
}

func (c *recordingPgxConnector) record(q string) {
	c.mu.Lock()
	c.stmts = append(c.stmts, q)
	c.mu.Unlock()
}

type recordingPgxConn struct{ rec *recordingPgxConnector }

func (c *recordingPgxConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *recordingPgxConn) Close() error                        { return nil }
func (c *recordingPgxConn) Begin() (driver.Tx, error)           { return recordingPgxTx{}, nil }
func (c *recordingPgxConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return recordingPgxTx{}, nil
}

func (c *recordingPgxConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.rec.record(query)
	return driver.RowsAffected(1), nil
}

func (c *recordingPgxConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.rec.record(query)
	q := strings.ToLower(strings.TrimSpace(query))
	switch {
	case strings.Contains(q, "pg_advisory_xact_lock"):
		return &staticRows{cols: []string{"pg_advisory_xact_lock"}, rows: [][]driver.Value{{nil}}}, nil
	case strings.HasPrefix(q, "select exists"):
		return &staticRows{cols: []string{"exists"}, rows: [][]driver.Value{{false}}}, nil
	case strings.Contains(q, "from sqlite_master") || strings.Contains(q, "count(*)"):
		return &staticRows{cols: []string{"count"}, rows: [][]driver.Value{{int64(0)}}}, nil
	default:
		return &staticRows{cols: []string{"data"}}, nil
	}
}

type recordingPgxTx struct{}

func (recordingPgxTx) Commit() error   { return nil }
func (recordingPgxTx) Rollback() error { return nil }

type staticRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *staticRows) Columns() []string { return r.cols }
func (r *staticRows) Close() error      { return nil }
func (r *staticRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

// TestOpenStoreDetectsHanzoPgxAsPostgres guards against orm.AdaptSQL falling back
// to SQLite DDL (DATETIME) on github.com/hanzoai/pgx/v5/stdlib pools, which fails
// on PostgreSQL 19 with SQLSTATE 42704 (type "datetime" does not exist).
func TestOpenStoreDetectsHanzoPgxAsPostgres(t *testing.T) {
	rec := &recordingPgxConnector{}
	raw := sql.OpenDB(rec)
	st, err := openStore(raw)
	if err != nil {
		t.Fatalf("openStore over hanzoai/pgx/v5/stdlib: %v", err)
	}
	defer func() { _ = st.Close() }()

	var createDDL string
	for _, stmt := range rec.stmts {
		upper := strings.ToUpper(stmt)
		if strings.Contains(upper, "DATETIME") {
			t.Errorf("PostgreSQL store emitted SQLite DATETIME type: %s", stmt)
		}
		if strings.Contains(upper, "AUTOINCREMENT") || strings.Contains(upper, "UNIXEPOCH") {
			t.Errorf("PostgreSQL store emitted SQLite-only syntax: %s", stmt)
		}
		if strings.Contains(upper, "CREATE TABLE") && strings.Contains(stmt, "_entities") {
			createDDL = stmt
		}
	}
	if createDDL == "" {
		t.Fatalf("expected CREATE TABLE _entities DDL, recorded %d statements: %v", len(rec.stmts), rec.stmts)
	}
	for _, want := range []string{"TIMESTAMPTZ", "JSONB", "BOOLEAN"} {
		if !strings.Contains(strings.ToUpper(createDDL), want) {
			t.Errorf("_entities DDL missing PostgreSQL type %s:\n%s", want, createDDL)
		}
	}
}

// TestPostResearchEvidencePostgresInit verifies POST /v1/research/evidence opens
// the research store cleanly and persists evidence across both SQLite and PostgreSQL.
func TestPostResearchEvidencePostgresInit(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)

		const uri = "req://pg19/schema-init"
		code, out := as(t, app, "key", http.MethodPost, "/v1/research/evidence", Evidence{
			URI:     uri,
			Kind:    "requirement",
			Content: json.RawMessage(`{"note":"orm.AdaptSQL uses PostgreSQL TIMESTAMPTZ/JSONB DDL on hanzoai/pgx/v5"}`),
		})
		if code != http.StatusOK {
			t.Fatalf("POST /v1/research/evidence: got %d %v, want 200", code, out)
		}

		code, listed := as(t, app, "key", http.MethodGet, "/v1/research/evidence?uri="+uri, nil)
		if code != http.StatusOK {
			t.Fatalf("GET /v1/research/evidence: got %d %v, want 200", code, listed)
		}
		if got := rows(listed); len(got) != 1 {
			t.Fatalf("GET /v1/research/evidence count = %d (%v), want 1", len(got), listed)
		}
	})
}
