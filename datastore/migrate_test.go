package datastore

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func names(cols []column) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.name
	}
	return strings.Join(out, ",")
}

func TestAdditive(t *testing.T) {
	for _, tc := range []struct {
		name, stmt, table, cols string
	}{
		{"one column", "ALTER TABLE hanzo.cloud_usage ADD COLUMN IF NOT EXISTS byo UInt8", "hanzo.cloud_usage", "byo"},
		{"default with quotes", "ALTER TABLE hanzo.research_run ADD COLUMN IF NOT EXISTS agent_model LowCardinality(String) DEFAULT ''", "hanzo.research_run", "agent_model"},
		{"comma inside the type", "ALTER TABLE hanzo.eval_traces ADD COLUMN IF NOT EXISTS start_time DateTime64(3, 'UTC')", "hanzo.eval_traces", "start_time"},
		{"many clauses over lines", "\nALTER TABLE hanzo.compute_samples\n  ADD COLUMN IF NOT EXISTS cpu_util        Float32,\n  ADD COLUMN IF NOT EXISTS model           LowCardinality(String),\n  ADD COLUMN IF NOT EXISTS kv_cache        Float32", "hanzo.compute_samples", "cpu_util,model,kv_cache"},
		{"quoted names", "alter table `hanzo`.`t` add column if not exists `a` String", "`hanzo`.`t`", "a"},
	} {
		table, cols, ok := additive(tc.stmt)
		if !ok || table != tc.table || names(cols) != tc.cols {
			t.Errorf("%s: additive = %q %q %v, want %q %q", tc.name, table, names(cols), ok, tc.table, tc.cols)
		}
	}
}

// A statement that does anything but add columns is executed as written: rewriting
// it could drop the other command along with a column that is already there.
func TestAdditiveLeavesOtherStatements(t *testing.T) {
	for _, stmt := range []string{
		"CREATE TABLE IF NOT EXISTS hanzo.t (a UInt8) ENGINE = MergeTree ORDER BY a",
		"CREATE DATABASE IF NOT EXISTS hanzo",
		"ALTER TABLE hanzo.t ADD COLUMN a UInt8",
		"ALTER TABLE hanzo.t ADD COLUMN IF NOT EXISTS a UInt8, MODIFY COLUMN b String",
		"ALTER TABLE hanzo.t DROP COLUMN IF EXISTS a",
		"ALTER TABLE hanzo.t ADD INDEX IF NOT EXISTS i a TYPE minmax",
		"ALTER TABLE hanzo.t ON CLUSTER c ADD COLUMN IF NOT EXISTS a UInt8",
		"ALTER TABLE hanzo.t MODIFY SETTING parts_to_throw_insert = 3000",
		"ALTER TABLE hanzo.t ADD COLUMN IF NOT EXISTS a",
		"INSERT INTO hanzo.t (a) VALUES (?)",
	} {
		if table, cols, ok := additive(stmt); ok {
			t.Errorf("additive(%q) = %q %q, want it left alone", stmt, table, names(cols))
		}
	}
}

func TestMissing(t *testing.T) {
	_, cols, ok := additive("ALTER TABLE hanzo.t ADD COLUMN IF NOT EXISTS a UInt8, ADD COLUMN IF NOT EXISTS at DateTime64(3, 'UTC'), ADD COLUMN IF NOT EXISTS c String DEFAULT ''")
	if !ok {
		t.Fatal("additive refused an additive statement")
	}
	for _, tc := range []struct {
		name string
		have []string
		want string
	}{
		{"every column present sends nothing", []string{"a", "at", "c", "other"}, ""},
		{"only the absent ones are sent, in one statement", []string{"a"}, "ALTER TABLE hanzo.t ADD COLUMN IF NOT EXISTS at DateTime64(3, 'UTC'), ADD COLUMN IF NOT EXISTS c String DEFAULT ''"},
		{"a table with no columns gets the whole statement", nil, "ALTER TABLE hanzo.t ADD COLUMN IF NOT EXISTS a UInt8, ADD COLUMN IF NOT EXISTS at DateTime64(3, 'UTC'), ADD COLUMN IF NOT EXISTS c String DEFAULT ''"},
	} {
		have := map[string]bool{}
		for _, h := range tc.have {
			have[h] = true
		}
		if got := missing("hanzo.t", cols, have); got != tc.want {
			t.Errorf("%s:\n got %q\nwant %q", tc.name, got, tc.want)
		}
	}
}

func TestCloudUsageColumnMigrationIsSingleAdditiveStatement(t *testing.T) {
	table, cols, ok := additive(cloudUsageColumnMigration)
	if !ok {
		t.Fatal("cloudUsageColumnMigration must parse as one additive statement")
	}
	wantCols := "byo,fee_cents,account,cost_nano,billed_nano,margin_nano,unpriced,project,cache_saved_nano"
	if table != "hanzo.cloud_usage" || names(cols) != wantCols {
		t.Fatalf("additive(cloudUsageColumnMigration) = %q %q, want hanzo.cloud_usage %q", table, names(cols), wantCols)
	}
}

func TestMigrateRetriesCode517AndConverges(t *testing.T) {
	prevQuery, prevExec := migrateQuery, migrateExec
	prevAttempts, prevWait := migrateAttempts, migrateBaseWait
	t.Cleanup(func() {
		migrateQuery, migrateExec = prevQuery, prevExec
		migrateAttempts, migrateBaseWait = prevAttempts, prevWait
	})
	migrateAttempts = 4
	migrateBaseWait = time.Millisecond

	code517 := errors.New("code: 517, message: Metadata on replica is not up to date with common metadata in Zookeeper")
	stmt := "ALTER TABLE hanzo.eval_traces ADD COLUMN IF NOT EXISTS run_id String, ADD COLUMN IF NOT EXISTS study_id String"

	// Case 1: Code 517 on first ALTER; replica catches up from peer before retry,
	// so re-reading system.columns sees both columns and returns nil without re-ALTERing.
	var queryCalls, execCalls int
	migrateQuery = func(_ context.Context, _ string, _ ...any) ([]map[string]any, error) {
		queryCalls++
		if queryCalls == 1 {
			return []map[string]any{{"name": "id"}}, nil
		}
		return []map[string]any{{"name": "id"}, {"name": "run_id"}, {"name": "study_id"}}, nil
	}
	migrateExec = func(_ context.Context, _ string, _ ...any) error {
		execCalls++
		return code517
	}
	if err := Migrate(context.Background(), stmt); err != nil {
		t.Fatalf("Migrate should converge when peer applies columns after 517, got: %v", err)
	}
	if queryCalls != 2 || execCalls != 1 {
		t.Fatalf("converged retry counts: query=%d exec=%d, want 2, 1", queryCalls, execCalls)
	}

	// Case 2: Code 517 on first ALTER; retry still needs ALTER and succeeds.
	queryCalls, execCalls = 0, 0
	migrateQuery = func(_ context.Context, _ string, _ ...any) ([]map[string]any, error) {
		queryCalls++
		return []map[string]any{{"name": "id"}}, nil
	}
	migrateExec = func(_ context.Context, _ string, _ ...any) error {
		execCalls++
		if execCalls == 1 {
			return code517
		}
		return nil
	}
	if err := Migrate(context.Background(), stmt); err != nil {
		t.Fatalf("Migrate should succeed on retry after transient 517, got: %v", err)
	}
	if queryCalls != 2 || execCalls != 2 {
		t.Fatalf("retry success counts: query=%d exec=%d, want 2, 2", queryCalls, execCalls)
	}

	// Case 3: Non-517 error must fail immediately without retrying.
	execCalls = 0
	otherErr := errors.New("code: 60, message: Unknown table")
	migrateExec = func(_ context.Context, _ string, _ ...any) error {
		execCalls++
		return otherErr
	}
	if err := Migrate(context.Background(), stmt); !errors.Is(err, otherErr) {
		t.Fatalf("Migrate non-517 error = %v, want %v", err, otherErr)
	}
	if execCalls != 1 {
		t.Fatalf("non-517 error retried %d times, want 1", execCalls)
	}
}

func TestEnsureCloudUsageSerializesConcurrentCallersAndBatchesAlter(t *testing.T) {
	prevQuery, prevExec := migrateQuery, migrateExec
	prevAttempts, prevWait := migrateAttempts, migrateBaseWait
	prevUp, prevCUExec := cloudUsageIsUp, cloudUsageExec
	prevReady := cloudUsageReady.Swap(false)
	t.Cleanup(func() {
		migrateQuery, migrateExec = prevQuery, prevExec
		migrateAttempts, migrateBaseWait = prevAttempts, prevWait
		cloudUsageIsUp, cloudUsageExec = prevUp, prevCUExec
		cloudUsageReady.Store(prevReady)
	})

	migrateAttempts = 3
	migrateBaseWait = time.Millisecond
	cloudUsageIsUp = func() bool { return true }

	var createDBCalls, createTableCalls, alterCalls atomic.Int32
	var lastAlter atomic.Value

	cloudUsageExec = func(_ context.Context, stmt string, _ ...any) error {
		switch {
		case strings.Contains(stmt, "CREATE DATABASE"):
			createDBCalls.Add(1)
		case strings.Contains(stmt, "CREATE TABLE"):
			createTableCalls.Add(1)
		}
		time.Sleep(2 * time.Millisecond)
		return nil
	}
	migrateQuery = func(_ context.Context, _ string, _ ...any) ([]map[string]any, error) {
		// Legacy table missing multiple newer columns.
		return []map[string]any{{"name": "id"}, {"name": "byo"}}, nil
	}
	migrateExec = func(_ context.Context, stmt string, _ ...any) error {
		alterCalls.Add(1)
		lastAlter.Store(stmt)
		return nil
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- EnsureCloudUsage(context.Background())
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("EnsureCloudUsage concurrent call failed: %v", err)
		}
	}

	if got := createDBCalls.Load(); got != 1 {
		t.Errorf("CREATE DATABASE ran %d times, want 1", got)
	}
	if got := createTableCalls.Load(); got != 1 {
		t.Errorf("CREATE TABLE ran %d times, want 1", got)
	}
	if got := alterCalls.Load(); got != 1 {
		t.Errorf("ALTER TABLE ran %d times, want 1 batched ALTER", got)
	}
	alter, _ := lastAlter.Load().(string)
	if strings.Contains(alter, "ADD COLUMN IF NOT EXISTS byo") {
		t.Errorf("batched ALTER re-sent existing column byo: %q", alter)
	}
	for _, col := range []string{"fee_cents", "cost_nano", "project", "cache_saved_nano"} {
		if !strings.Contains(alter, "ADD COLUMN IF NOT EXISTS "+col) {
			t.Errorf("batched ALTER missing column %q: %q", col, alter)
		}
	}
}
