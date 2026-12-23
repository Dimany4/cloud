package datastore

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

var (
	// migrateMu serializes schema migrations in-process so concurrent callers
	// never race replicated ALTER TABLEs on the same replica (ClickHouse code 517).
	migrateMu sync.Mutex

	// Overridable hooks for unit tests.
	migrateQuery    = Query
	migrateExec     = Exec
	migrateAttempts = 5
	migrateBaseWait = 200 * time.Millisecond
)

// Migrate runs one schema statement so that repeating it costs nothing.
//
// CREATE ... IF NOT EXISTS already has that property. ALTER TABLE ... ADD COLUMN
// IF NOT EXISTS does not on a replicated table: the store commits a new metadata
// version and every replica applies it, whether or not the column was there. An
// ensure pass that replays its additive migrations therefore issues a replicated
// schema change per statement per pass, and the statement waits for every replica
// to apply it.
//
// Migrate reads the table's columns first and sends only the clauses whose column
// is absent — one ALTER for all of them — and nothing when none is. A statement of
// any other shape is executed as written.
//
// When a replicated table answers ClickHouse code 517 (replica metadata behind
// Keeper), Migrate backs off and re-reads system.columns so columns applied by
// another replica converge cleanly without erroring the caller.
func Migrate(ctx context.Context, stmt string) error {
	migrateMu.Lock()
	defer migrateMu.Unlock()

	table, cols, isAdditive := additive(stmt)
	attempts := max(migrateAttempts, 1)
	wait := migrateBaseWait

	for attempt := 0; attempt < attempts; attempt++ {
		toRun := stmt
		if isAdditive {
			have, err := columnsOf(ctx, table)
			if err != nil {
				return fmt.Errorf("read columns of %s: %w", table, err)
			}
			toRun = missing(table, cols, have)
			if toRun == "" {
				return nil
			}
		}
		err := migrateExec(ctx, toRun)
		if err == nil {
			return nil
		}
		if !isReplicaMetadataLag(err) || attempt == attempts-1 {
			return err
		}
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			wait *= 2
		}
	}
	return nil
}

// isReplicaMetadataLag reports ClickHouse code 517 ("Metadata on replica is not
// up to date with common metadata in Zookeeper"), a transient condition while a
// replica applies a concurrent or recent ALTER from Keeper.
func isReplicaMetadataLag(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "code: 517") ||
		strings.Contains(msg, "Metadata on replica is not up to date")
}

// column is one ADD COLUMN IF NOT EXISTS clause: the column's name and its whole
// definition (name, type, default) as written.
type column struct {
	name string
	def  string
}

var (
	alterTable = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s+(\S+)\s+(.+)$`)
	addColumn  = regexp.MustCompile(`(?i)\bADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+`)
	// otherChange is any ALTER command that is not an additive column. A statement
	// carrying one is never rewritten.
	otherChange = regexp.MustCompile(`(?i)\b(MODIFY|DROP|RENAME|CLEAR|MATERIALIZE|UPDATE|DELETE|ATTACH|DETACH|FREEZE|INDEX|PROJECTION|CONSTRAINT|CLUSTER|SETTING|SETTINGS)\b`)
)

// additive reports the table and columns of a statement made only of
// ADD COLUMN IF NOT EXISTS clauses. ok is false for every other statement.
func additive(stmt string) (table string, cols []column, ok bool) {
	m := alterTable.FindStringSubmatch(stmt)
	if m == nil {
		return "", nil, false
	}
	table, body := m[1], m[2]
	if otherChange.MatchString(body) {
		return "", nil, false
	}
	parts := addColumn.Split(body, -1)
	// Everything before the first clause must be empty, or the statement opens
	// with a command this function does not know.
	if len(parts) < 2 || strings.TrimSpace(parts[0]) != "" {
		return "", nil, false
	}
	for _, p := range parts[1:] {
		def := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(p), ",;"))
		fields := strings.Fields(def)
		if len(fields) < 2 {
			return "", nil, false
		}
		cols = append(cols, column{name: unquote(fields[0]), def: def})
	}
	return table, cols, true
}

// missing is the one ALTER that adds the columns have lacks, or "" when it lacks none.
func missing(table string, cols []column, have map[string]bool) string {
	var add []string
	for _, c := range cols {
		if !have[c.name] {
			add = append(add, "ADD COLUMN IF NOT EXISTS "+c.def)
		}
	}
	if len(add) == 0 {
		return ""
	}
	return "ALTER TABLE " + table + " " + strings.Join(add, ", ")
}

// columnsOf is the set of column names the store holds for table, which is
// "database.table" or a bare table in the connection's database. A table that does
// not exist has none, so its statement is sent whole and fails as it always did.
func columnsOf(ctx context.Context, table string) (map[string]bool, error) {
	query, args := "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = ?", []any{unquote(table)}
	if db, name, qualified := strings.Cut(table, "."); qualified {
		query, args = "SELECT name FROM system.columns WHERE database = ? AND table = ?", []any{unquote(db), unquote(name)}
	}
	rows, err := migrateQuery(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	have := make(map[string]bool, len(rows))
	for _, r := range rows {
		if name, ok := r["name"].(string); ok {
			have[name] = true
		}
	}
	return have, nil
}

func unquote(ident string) string { return strings.Trim(ident, "`\"") }
