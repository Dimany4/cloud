package governance

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"hanzo.ai/cloud/sdk/dialect"
	"hanzo.ai/cloud/sdk/locus"
	"hanzo.ai/namespace"

	// hanzo.ai/sqlite is the canonical Hanzo SQLite driver. The blank import
	// registers the "sqlite" database/sql name; nothing here imports modernc.
	_ "hanzo.ai/sqlite"
)

const (
	storeBootTimeout = 10 * time.Second
	storeMaxAttempts = 8
)

// store is the durable per-org governance metastore. It keeps one row per org
// in the canonical hanzo-sql/SQLite locus and scopes every statement with
// `WHERE org=$1`. A write loads the state in a transaction, applies a pure
// mutation and updates with an optimistic version check, so two replicas can
// never silently overwrite each other.
type store struct {
	db *sql.DB
}

func openGovernanceStore(dir string) (*store, error) {
	if dir == "" {
		return nil, errors.New("governance: empty data directory")
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeBootTimeout)
	defer cancel()
	return locus.Use(ctx, nil, namespace.System(), "governance", dir, func(db *sql.DB) (*store, error) {
		s := &store{db: db}
		if err := s.migrate(); err != nil {
			return nil, err
		}
		return s, nil
	})
}

func (s *store) migrate() error {
	const ddl = `
CREATE TABLE IF NOT EXISTS governance_state (
  org        TEXT PRIMARY KEY,
  version    BIGINT NOT NULL,
  state      TEXT NOT NULL,
  updated_at BIGINT NOT NULL
);`
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return dialect.Of(s.db).Migrate(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("governance migrate: %w", err)
		}
		return nil
	})
}

func (s *store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *store) Create(ctx context.Context, org string, st *state) error {
	if st == nil || st.Org != org {
		return errors.New("governance store: state org mismatch")
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("governance store: encode state: %w", err)
	}
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO governance_state (org, version, state, updated_at)
		 VALUES ($1, 1, $2, $3)
		 ON CONFLICT (org) DO NOTHING`, org, string(raw), st.UpdatedAt)
	if err != nil {
		return fmt.Errorf("governance store: create: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("governance store: create rows: %w", err)
	}
	if n == 0 {
		return errAlreadyExists
	}
	return nil
}

func (s *store) Get(ctx context.Context, org string) (*state, error) {
	var raw string
	err := s.db.QueryRowContext(ctx,
		`SELECT state FROM governance_state WHERE org=$1`, org).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNoDAO
	}
	if err != nil {
		return nil, fmt.Errorf("governance store: load: %w", err)
	}
	var st state
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, fmt.Errorf("governance store: decode state: %w", err)
	}
	if st.Org != org {
		return nil, errors.New("governance store: stored org mismatch")
	}
	return &st, nil
}

func (s *store) Update(ctx context.Context, org string, fn func(*state) error) error {
	for attempt := 0; attempt < storeMaxAttempts; attempt++ {
		ok, err := s.updateOnce(ctx, org, fn)
		if err == nil && ok {
			return nil
		}
		if errors.Is(err, errOptimistic) {
			continue
		}
		return err
	}
	return refuse(503, "governance store is busy; retry")
}

func (s *store) updateOnce(ctx context.Context, org string, fn func(*state) error) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("governance store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var version int64
	var raw string
	err = tx.QueryRowContext(ctx,
		`SELECT version, state FROM governance_state WHERE org=$1`, org).Scan(&version, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, errNoDAO
	}
	if err != nil {
		return false, fmt.Errorf("governance store: load for update: %w", err)
	}
	var st state
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return false, fmt.Errorf("governance store: decode state for update: %w", err)
	}
	if st.Org != org {
		return false, errors.New("governance store: stored org mismatch")
	}
	if err := fn(&st); err != nil {
		return false, err
	}
	out, err := json.Marshal(&st)
	if err != nil {
		return false, fmt.Errorf("governance store: encode state for update: %w", err)
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE governance_state SET version=$2, state=$3, updated_at=$4
		  WHERE org=$1 AND version=$5`, org, version+1, string(out), st.UpdatedAt, version)
	if err != nil {
		return false, fmt.Errorf("governance store: update: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("governance store: update rows: %w", err)
	}
	if n == 0 {
		return false, errOptimistic
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("governance store: commit: %w", err)
	}
	return true, nil
}
