package ci

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"hanzo.ai/authz"
	upstream "hanzo.ai/ci"
	"hanzo.ai/cloud/client"
	autoclient "hanzo.ai/cloud/client/auto"
	"hanzo.ai/cloud/forge"
	"hanzo.ai/cloud/internal/cluster"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/dialect"
	"hanzo.ai/cloud/sdk/plane"
	"hanzo.ai/cloud/sdk/principal"
	"zap-proto.io/zip"
)

const (
	// EventNameRunCompleted is the canonical durable product event emitted when
	// any CI workflow run reaches a terminal state.
	EventNameRunCompleted = "ci.run.completed"

	// EventNameDependencySatisfied is the canonical durable product event emitted
	// once per upstream commit when every workflow on that commit qualifies a
	// declared downstream dependency.
	EventNameDependencySatisfied = "ci.dependency.satisfied"

	// EventSourceCI is the producing capability name on client.ProductEvent.
	EventSourceCI = "ci"

	// maxWebhookReplaySkew bounds acceptable clock skew on signed webhook timestamps.
	maxWebhookReplaySkew = 5 * time.Minute

	// eventRecoveryTick bounds how quickly pending events recover after transient
	// peer failure or process restart (<5s SLO).
	eventRecoveryTick = 2 * time.Second

	// forgeRead bounds the poller's read of one run from the Forge, so a Forge
	// that does not answer holds that run for a tick and stalls nothing else.
	forgeRead = 5 * time.Second
)

var webhookSigHeaders = []string{"X-Git-Signature", "X-Gitea-Signature", "X-Hub-Signature-256"}

type eventEmitter func(ctx context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error)

func defaultEmitEvent(ctx context.Context, ev *client.ProductEvent) (*client.ProductEventDelivered, error) {
	return autoclient.AutoEventDeliver(ctx, ev)
}

// RunCompletedEventIn is the canonical payload accepted by POST /v1/ci/events/run-completed.
type RunCompletedEventIn struct {
	// RunID is the Forge workflow run identifier.
	RunID int64 `json:"runId"`
	// Attempt is the 1-based attempt number for this run (defaults to 1 when omitted).
	Attempt int `json:"attempt,omitempty"`
	// Org is the Forge organization/namespace owning the repository (optional if Repo is "owner/name").
	Org string `json:"org,omitempty"`
	// Repo is the repository name ("name" or "owner/name").
	Repo string `json:"repo"`
	// Ref is the git branch or tag ref built by this run.
	Ref string `json:"ref,omitempty"`
	// SHA is the git commit SHA built by this run.
	SHA string `json:"sha"`
	// Workflow is the workflow filename or name that completed.
	Workflow string `json:"workflow,omitempty"`
	// Status is the run lifecycle status (must be "completed").
	Status string `json:"status,omitempty"`
	// Conclusion is the terminal conclusion (success, failure, cancelled, skipped, timed_out).
	Conclusion string `json:"conclusion"`
	// SupersededBy is the Forge run that superseded this one by cancelling its
	// queued jobs, and 0 when none did. A superseded run's conclusion reads
	// cancelled like any other cancel; this tells them apart.
	SupersededBy int64 `json:"supersededBy,omitempty"`
	// Actor is the Forge login that triggered the run.
	Actor string `json:"actor,omitempty"`
	// URL is the run's web URL on the Forge.
	URL string `json:"url,omitempty"`
	// DurationMs is the execution duration in milliseconds when known.
	DurationMs int64 `json:"durationMs,omitempty"`
}

// RunCompletedReceipt is returned by POST /v1/ci/events/run-completed.
type RunCompletedReceipt struct {
	// Event is the canonical event name ("ci.run.completed").
	Event string `json:"event"`
	// IdempotencyKey is the deterministic deduplication key ("run_id:attempt:sha").
	IdempotencyKey string `json:"idempotencyKey"`
	// Org is the IAM org whose durable automation plane received the event.
	Org string `json:"org"`
	// Repo is the full repository slug ("owner/name").
	Repo string `json:"repo"`
	// RunID is the Forge workflow run identifier.
	RunID int64 `json:"runId"`
	// Attempt is the 1-based attempt number.
	Attempt int `json:"attempt"`
	// SHA is the commit SHA.
	SHA string `json:"sha"`
	// Conclusion is the run's terminal conclusion.
	Conclusion string `json:"conclusion"`
	// Provenance records how the event was authenticated (webhook:hmac, poller:forge, or principal:<id>).
	Provenance string `json:"provenance"`
	// Duplicate is true when this idempotency key had already been ingested.
	Duplicate bool `json:"duplicate"`
	// DeliveryState is pending or delivered.
	DeliveryState string `json:"deliveryState"`
	// MatchedFlows is how many downstream automation workflows were triggered.
	MatchedFlows int `json:"matchedFlows"`
	// LastError records the most recent transient delivery error when DeliveryState is pending.
	LastError string `json:"lastError,omitempty"`
}

// EventsQuery narrows GET /v1/ci/events.
type EventsQuery struct {
	// Repo filters events by repository ("owner/name" or "name").
	Repo string `json:"repo,omitempty"`
	// State filters events by delivery state (pending, delivered).
	State string `json:"state,omitempty"`
	// Limit caps the number of returned events (default 50, max 200).
	Limit int `json:"limit,omitempty"`
}

// RunEventRecord is one persisted durable ci.run.completed event and its delivery status.
type RunEventRecord struct {
	// IdempotencyKey is the canonical "run_id:attempt:sha" deduplication key.
	IdempotencyKey string `json:"idempotencyKey"`
	// Event is the canonical event name ("ci.run.completed").
	Event string `json:"event"`
	// Org is the IAM tenant org.
	Org string `json:"org"`
	// Repo is the full repository slug ("owner/name").
	Repo string `json:"repo"`
	// RunID is the Forge workflow run identifier.
	RunID int64 `json:"runId"`
	// Attempt is the 1-based attempt number.
	Attempt int `json:"attempt"`
	// SHA is the git commit SHA.
	SHA string `json:"sha"`
	// Ref is the git branch or tag ref.
	Ref string `json:"ref,omitempty"`
	// Workflow is the workflow filename.
	Workflow string `json:"workflow,omitempty"`
	// Conclusion is the terminal run conclusion.
	Conclusion string `json:"conclusion"`
	// SupersededBy is the Forge run that superseded this one, or 0.
	SupersededBy int64 `json:"supersededBy,omitempty"`
	// Provenance records the verified ingress source.
	Provenance string `json:"provenance"`
	// DeliveryState is pending or delivered.
	DeliveryState string `json:"deliveryState"`
	// MatchedFlows is how many downstream automation flows matched.
	MatchedFlows int `json:"matchedFlows"`
	// Attempts is the number of emission attempts made.
	Attempts int `json:"attempts"`
	// LastError holds the latest delivery error when pending.
	LastError string `json:"lastError,omitempty"`
	// CreatedAt is when the event was durably ingested.
	CreatedAt time.Time `json:"createdAt"`
	// DeliveredAt is when downstream delivery succeeded, zero while pending.
	DeliveredAt time.Time `json:"deliveredAt,omitempty"`
}

// RunEventsResponse lists persisted durable ci.run.completed events.
type RunEventsResponse struct {
	// Events lists matching persisted events, newest first.
	Events []RunEventRecord `json:"events"`
	// Pending is the count of events currently awaiting delivery or retry.
	Pending int `json:"pending"`
	// Delivered is the count of events durably delivered to Hanzo Auto.
	Delivered int `json:"delivered"`
}

// ── durable SQL store ─────────────────────────────────────────────────────────

type observedKey struct {
	runID int64
	sha   string
}

type runAttemptState struct {
	attempt       int
	conclusion    string
	deliveryState string
}

const maxDeliveredCache = 8192

type eventStore struct {
	db *sql.DB
	d  dialect.Dialect
	mu sync.Mutex

	deliveredMu sync.RWMutex
	delivered   map[observedKey]string
}

func normalizeObservedKey(runID int64, sha string) observedKey {
	return observedKey{
		runID: runID,
		sha:   strings.ToLower(strings.TrimSpace(sha)),
	}
}

func (s *eventStore) isDelivered(runID int64, sha, conclusion string) bool {
	want := strings.ToLower(strings.TrimSpace(conclusion))
	if want == "" {
		return false
	}
	k := normalizeObservedKey(runID, sha)
	s.deliveredMu.RLock()
	got, ok := s.delivered[k]
	s.deliveredMu.RUnlock()
	return ok && got == want
}

func (s *eventStore) rememberDelivered(runID int64, sha, conclusion string) {
	c := strings.ToLower(strings.TrimSpace(conclusion))
	if c == "" {
		return
	}
	k := normalizeObservedKey(runID, sha)
	s.deliveredMu.Lock()
	if s.delivered == nil {
		s.delivered = make(map[observedKey]string)
	} else if len(s.delivered) >= maxDeliveredCache {
		clear(s.delivered)
	}
	s.delivered[k] = c
	s.deliveredMu.Unlock()
}

func (s *eventStore) forgetDelivered(runID int64, sha string) {
	k := normalizeObservedKey(runID, sha)
	s.deliveredMu.Lock()
	delete(s.delivered, k)
	s.deliveredMu.Unlock()
}

func openEventStore(db *sql.DB) (*eventStore, error) {
	s := &eventStore{db: db, d: dialect.Of(db)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const schema = `
CREATE TABLE IF NOT EXISTS ci_run_events (
	idempotency_key TEXT PRIMARY KEY,
	org             TEXT NOT NULL,
	repo            TEXT NOT NULL,
	run_id          INTEGER NOT NULL,
	attempt         INTEGER NOT NULL,
	sha             TEXT NOT NULL,
	ref             TEXT NOT NULL DEFAULT '',
	workflow        TEXT NOT NULL DEFAULT '',
	status          TEXT NOT NULL DEFAULT 'completed',
	conclusion      TEXT NOT NULL,
	superseded_by   INTEGER NOT NULL DEFAULT 0,
	provenance      TEXT NOT NULL,
	payload_json    TEXT NOT NULL,
	delivery_state  TEXT NOT NULL DEFAULT 'pending',
	matched_flows   INTEGER NOT NULL DEFAULT 0,
	attempts        INTEGER NOT NULL DEFAULT 0,
	last_error      TEXT NOT NULL DEFAULT '',
	created_at      INTEGER NOT NULL,
	delivered_at    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_ci_run_events_state ON ci_run_events (delivery_state, created_at);
CREATE INDEX IF NOT EXISTS idx_ci_run_events_run_id ON ci_run_events (run_id);
CREATE INDEX IF NOT EXISTS idx_ci_run_events_repo_sha ON ci_run_events (repo, sha);
CREATE TABLE IF NOT EXISTS ci_deps (
	id            TEXT PRIMARY KEY,
	org           TEXT NOT NULL,
	upstream      TEXT NOT NULL,
	downstream    TEXT NOT NULL,
	qualification TEXT NOT NULL,
	ref           TEXT NOT NULL DEFAULT '',
	created_by    TEXT NOT NULL,
	created_at    INTEGER NOT NULL,
	UNIQUE (upstream, downstream, qualification)
);
CREATE TABLE IF NOT EXISTS ci_satisfied (
	dep          TEXT NOT NULL,
	commit_sha   TEXT NOT NULL,
	key          TEXT NOT NULL,
	fired_at     INTEGER NOT NULL,
	delivered_at INTEGER NOT NULL DEFAULT 0,
	tries        INTEGER NOT NULL DEFAULT 0,
	last_error   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (dep, commit_sha)
);
CREATE TABLE IF NOT EXISTS ci_attestations (
	id         TEXT PRIMARY KEY,
	org        TEXT NOT NULL,
	repo       TEXT NOT NULL,
	commit_sha TEXT NOT NULL,
	kind       TEXT NOT NULL,
	subject    TEXT NOT NULL DEFAULT '',
	service    TEXT NOT NULL DEFAULT '',
	note       TEXT NOT NULL DEFAULT '',
	by_user    TEXT NOT NULL,
	at         INTEGER NOT NULL,
	UNIQUE (repo, commit_sha, kind, subject)
);
`
	if err := s.d.Migrate(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		// superseded_by came after the first schema: a store from before gains it
		// here, every run it recorded superseded by nothing.
		has, err := s.d.HasColumn(ctx, tx, "ci_run_events", "superseded_by")
		if err != nil {
			return fmt.Errorf("read ci_run_events columns: %w", err)
		}
		if !has {
			if _, err := tx.ExecContext(ctx, `ALTER TABLE ci_run_events ADD COLUMN superseded_by INTEGER NOT NULL DEFAULT 0`); err != nil {
				return fmt.Errorf("add ci_run_events.superseded_by: %w", err)
			}
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("ci event store schema: %w", err)
	}
	return s, nil
}

func (s *eventStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

var errIdempotencyConflict = errors.New("ci: idempotency key already recorded with conflicting run metadata")

func (s *state) storeFor(org string) (*eventStore, error) {
	if s == nil || s.stores == nil {
		return nil, errors.New("ci event store is not configured")
	}
	ns, err := principal.OrgNamespace(org, "")
	if err != nil {
		return nil, err
	}
	return s.stores.For(ns)
}

// record stores rec with its payload, once per idempotency key. It returns the
// event as stored and the payload to deliver: rec's when it is new, and the one
// stored with it when the key is a duplicate, so a delivery retried from a later
// observation sends what was first recorded rather than what was observed again.
func (s *eventStore) record(ctx context.Context, rec RunEventRecord, payloadJSON string) (existing *RunEventRecord, payload string, duplicate bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var cur RunEventRecord
	var createdUnix, deliveredUnix int64
	row := s.db.QueryRowContext(ctx, `
		SELECT idempotency_key, org, repo, run_id, attempt, sha, ref, workflow, conclusion, superseded_by,
		       provenance, delivery_state, matched_flows, attempts, last_error, created_at, delivered_at, payload_json
		FROM ci_run_events WHERE idempotency_key = $1`, rec.IdempotencyKey)
	scanErr := row.Scan(
		&cur.IdempotencyKey, &cur.Org, &cur.Repo, &cur.RunID, &cur.Attempt, &cur.SHA,
		&cur.Ref, &cur.Workflow, &cur.Conclusion, &cur.SupersededBy, &cur.Provenance, &cur.DeliveryState,
		&cur.MatchedFlows, &cur.Attempts, &cur.LastError, &createdUnix, &deliveredUnix, &payload,
	)
	if scanErr == nil {
		cur.Event = EventNameRunCompleted
		cur.CreatedAt = time.Unix(createdUnix, 0).UTC()
		if deliveredUnix > 0 {
			cur.DeliveredAt = time.Unix(deliveredUnix, 0).UTC()
		}
		if !strings.EqualFold(cur.Repo, rec.Repo) || !strings.EqualFold(cur.Conclusion, rec.Conclusion) {
			return &cur, payload, true, errIdempotencyConflict
		}
		if cur.DeliveryState == "delivered" {
			s.rememberDelivered(cur.RunID, cur.SHA, cur.Conclusion)
		}
		return &cur, payload, true, nil
	}
	if !errors.Is(scanErr, sql.ErrNoRows) {
		return nil, "", false, scanErr
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO ci_run_events (
			idempotency_key, org, repo, run_id, attempt, sha, ref, workflow, status,
			conclusion, superseded_by, provenance, payload_json, delivery_state, matched_flows,
			attempts, last_error, created_at, delivered_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'completed', $9, $10, $11, $12, 'pending', 0, 0, '', $13, 0)`,
		rec.IdempotencyKey, rec.Org, rec.Repo, rec.RunID, rec.Attempt, rec.SHA,
		rec.Ref, rec.Workflow, rec.Conclusion, rec.SupersededBy, rec.Provenance, payloadJSON,
		rec.CreatedAt.Unix(),
	)
	if err != nil {
		return nil, "", false, err
	}
	s.forgetDelivered(rec.RunID, rec.SHA)
	rec.Event = EventNameRunCompleted
	rec.DeliveryState = "pending"
	return &rec, payloadJSON, false, nil
}

// latestAttempts loads the newest recorded attempt for each runID in runIDs
// keyed by (run_id, lower(sha)) in batched queries, avoiding N+1 roundtrips
// when the completion poller scans a snapshot on a cold cache.
func (s *eventStore) latestAttempts(ctx context.Context, runIDs []int64) (map[observedKey]runAttemptState, error) {
	out := make(map[observedKey]runAttemptState, len(runIDs))
	if len(runIDs) == 0 {
		return out, nil
	}
	unique := make([]int64, 0, len(runIDs))
	seen := make(map[int64]struct{}, len(runIDs))
	for _, id := range runIDs {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	const chunkSize = 200
	for start := 0; start < len(unique); start += chunkSize {
		end := min(start+chunkSize, len(unique))
		chunk := unique[start:end]
		var b strings.Builder
		b.WriteString(`SELECT run_id, lower(sha), attempt, conclusion, delivery_state FROM ci_run_events WHERE run_id IN (`)
		args := make([]any, len(chunk))
		for i, id := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(i + 1))
			args[i] = id
		}
		b.WriteString(`) ORDER BY run_id ASC, attempt DESC`)
		rows, err := s.db.QueryContext(ctx, b.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var (
				runID         int64
				sha           string
				attempt       int
				conclusion    string
				deliveryState string
			)
			if err := rows.Scan(&runID, &sha, &attempt, &conclusion, &deliveryState); err != nil {
				_ = rows.Close()
				return nil, err
			}
			k := observedKey{runID: runID, sha: sha}
			if cur, exists := out[k]; !exists || attempt > cur.attempt {
				out[k] = runAttemptState{
					attempt:       attempt,
					conclusion:    conclusion,
					deliveryState: deliveryState,
				}
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// latestAttempt is the newest attempt of run recorded on sha, and its
// conclusion; found is false when no attempt of it is recorded.
func (s *eventStore) latestAttempt(ctx context.Context, run int64, sha string) (attempt int, conclusion string, found bool, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT attempt, conclusion FROM ci_run_events
		WHERE run_id = $1 AND lower(sha) = lower($2)
		ORDER BY attempt DESC LIMIT 1`, run, sha).Scan(&attempt, &conclusion)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, nil
	}
	return attempt, conclusion, err == nil, err
}

func (s *eventStore) markDelivered(ctx context.Context, key string, matched int, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE ci_run_events
		SET delivery_state = 'delivered', matched_flows = $1, attempts = attempts + 1,
		    last_error = '', delivered_at = $2
		WHERE idempotency_key = $3`,
		matched, at.Unix(), key,
	)
	return err
}

func (s *eventStore) markAttemptFailed(ctx context.Context, key string, cause string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(cause) > 512 {
		cause = cause[:512]
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE ci_run_events
		SET delivery_state = 'pending', attempts = attempts + 1, last_error = $1
		WHERE idempotency_key = $2`,
		cause, key,
	)
	return err
}

type pendingRow struct {
	rec     RunEventRecord
	payload string
}

func (s *eventStore) listPending(ctx context.Context, limit int) ([]pendingRow, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT idempotency_key, org, repo, run_id, attempt, sha, ref, workflow, conclusion,
		       provenance, delivery_state, matched_flows, attempts, last_error, created_at, delivered_at, payload_json
		FROM ci_run_events
		WHERE delivery_state = 'pending'
		ORDER BY created_at ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pendingRow
	for rows.Next() {
		var p pendingRow
		var createdUnix, deliveredUnix int64
		if err := rows.Scan(
			&p.rec.IdempotencyKey, &p.rec.Org, &p.rec.Repo, &p.rec.RunID, &p.rec.Attempt,
			&p.rec.SHA, &p.rec.Ref, &p.rec.Workflow, &p.rec.Conclusion, &p.rec.Provenance,
			&p.rec.DeliveryState, &p.rec.MatchedFlows, &p.rec.Attempts, &p.rec.LastError,
			&createdUnix, &deliveredUnix, &p.payload,
		); err != nil {
			return nil, err
		}
		p.rec.Event = EventNameRunCompleted
		p.rec.CreatedAt = time.Unix(createdUnix, 0).UTC()
		if deliveredUnix > 0 {
			p.rec.DeliveredAt = time.Unix(deliveredUnix, 0).UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *eventStore) list(ctx context.Context, repoFilter, stateFilter string, limit int) ([]RunEventRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT idempotency_key, org, repo, run_id, attempt, sha, ref, workflow, conclusion, superseded_by,
		       provenance, delivery_state, matched_flows, attempts, last_error, created_at, delivered_at
		FROM ci_run_events
		ORDER BY created_at DESC, run_id DESC
		LIMIT $1`, limit*4)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]RunEventRecord, 0, min(limit, 32))
	for rows.Next() {
		var r RunEventRecord
		var createdUnix, deliveredUnix int64
		if err := rows.Scan(
			&r.IdempotencyKey, &r.Org, &r.Repo, &r.RunID, &r.Attempt, &r.SHA,
			&r.Ref, &r.Workflow, &r.Conclusion, &r.SupersededBy, &r.Provenance, &r.DeliveryState,
			&r.MatchedFlows, &r.Attempts, &r.LastError, &createdUnix, &deliveredUnix,
		); err != nil {
			return nil, err
		}
		r.Event = EventNameRunCompleted
		r.CreatedAt = time.Unix(createdUnix, 0).UTC()
		if deliveredUnix > 0 {
			r.DeliveredAt = time.Unix(deliveredUnix, 0).UTC()
		}
		if repoFilter != "" {
			if strings.Contains(repoFilter, "/") {
				if !strings.EqualFold(r.Repo, repoFilter) {
					continue
				}
			} else {
				_, name, _ := strings.Cut(r.Repo, "/")
				if !strings.EqualFold(name, repoFilter) {
					continue
				}
			}
		}
		if stateFilter != "" && !strings.EqualFold(r.DeliveryState, stateFilter) {
			continue
		}
		out = append(out, r)
		if len(out) >= limit {
			break
		}
	}
	return out, rows.Err()
}

func (s *eventStore) findRepoByRunID(ctx context.Context, runID int64) (owner, repo string, found bool) {
	var full string
	err := s.db.QueryRowContext(ctx, `SELECT repo FROM ci_run_events WHERE run_id = $1 LIMIT 1`, runID).Scan(&full)
	if err != nil {
		return "", "", false
	}
	return splitRepoArg("", full)
}

// ── HTTP ops ──────────────────────────────────────────────────────────────────

// ingestRunCompleted verifies webhook HMAC or principal provenance, enforces
// replay protection and run_id:attempt:sha idempotency, durably records the
// ci.run.completed event, and dispatches it immediately to Hanzo Auto.
func (o ops) ingestRunCompleted(ctx context.Context, in *RunCompletedEventIn) (*RunCompletedReceipt, error) {
	c, ok := cloud.Request(ctx)
	if !ok {
		return nil, principal.RefusedFrom(ctx)
	}
	if in == nil {
		return nil, zip.ErrBadRequest("event payload is required")
	}
	owner, repoName, ok := splitRepoArg(in.Org, in.Repo)
	if !ok {
		return nil, zip.ErrBadRequest("repo must be in owner/name form or accompanied by org")
	}
	if in.RunID <= 0 {
		return nil, zip.ErrBadRequest("runId must be a positive integer")
	}
	sha := strings.TrimSpace(in.SHA)
	if len(sha) < 7 || !isHex(sha) {
		return nil, zip.ErrBadRequest("sha must be a valid hex commit hash")
	}
	status := strings.ToLower(strings.TrimSpace(in.Status))
	if status != "" && status != "completed" {
		return nil, zip.ErrBadRequest("only completed runs may emit ci.run.completed")
	}
	conclusion := strings.ToLower(strings.TrimSpace(in.Conclusion))
	if conclusion == "" {
		return nil, zip.ErrBadRequest("conclusion is required for ci.run.completed")
	}
	attempt := in.Attempt
	if attempt <= 0 {
		attempt = 1
	}
	if in.SupersededBy < 0 {
		return nil, zip.ErrBadRequest("supersededBy must be a run id or 0")
	}

	// Authenticate provenance: signed Forge HMAC webhook OR attested IAM principal.
	var (
		iamOrg     string
		provenance string
	)
	if hasAnyHeader(c, webhookSigHeaders) {
		if err := o.verifyWebhookSignature(ctx, c); err != nil {
			return nil, err
		}
		iamOrg = forgeOwnerToIAMOrg(owner)
		provenance = "webhook:hmac"
	} else {
		viewerOrg, ok := viewer(c)
		if !ok {
			return nil, zip.Errorf(http.StatusUnauthorized, "ci event ingress requires a valid HMAC webhook signature or authenticated principal")
		}
		if !namespaceAllowed(viewerOrg, owner) {
			return nil, zip.ErrForbidden("repository namespace is outside the caller's org")
		}
		iamOrg = viewerOrg
		if iamOrg == authz.AdminOrg {
			iamOrg = forgeOwnerToIAMOrg(owner)
		}
		user := strings.TrimSpace(c.User())
		if user == "" {
			user = "validated"
		}
		provenance = "principal:" + user
	}

	ev := *in
	ev.Org = owner
	ev.Repo = owner + "/" + repoName
	ev.Attempt = attempt
	ev.SHA = strings.ToLower(sha)
	ev.Status = "completed"
	ev.Conclusion = conclusion

	return o.s.State.publishRunCompleted(ctx, iamOrg, provenance, ev)
}

// listEvents returns persisted durable ci.run.completed events and their
// delivery receipts for the caller's organization.
func (o ops) listEvents(ctx context.Context, in *EventsQuery) (*RunEventsResponse, error) {
	c, ok := cloud.Request(ctx)
	if !ok {
		return nil, principal.RefusedFrom(ctx)
	}
	viewerOrg, ok := viewer(c)
	if !ok {
		return nil, principal.RefusedFrom(ctx)
	}
	if in == nil {
		in = &EventsQuery{}
	}
	if o.s.State.stores == nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "ci durable event store is not configured")
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	orgs := lookupOrgs(viewerOrg)
	resp := &RunEventsResponse{Events: []RunEventRecord{}}
	seen := map[string]bool{}
	for _, org := range orgs {
		st, err := o.s.State.storeFor(org)
		if err != nil {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "ci event store unavailable: %v", err)
		}
		recs, err := st.list(ctx, strings.TrimSpace(in.Repo), strings.TrimSpace(in.State), limit)
		if err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "ci event query failed: %v", err)
		}
		for _, r := range recs {
			if seen[r.IdempotencyKey] {
				continue
			}
			seen[r.IdempotencyKey] = true
			resp.Events = append(resp.Events, r)
			if r.DeliveryState == "delivered" {
				resp.Delivered++
			} else {
				resp.Pending++
			}
		}
	}
	if len(resp.Events) > limit {
		resp.Events = resp.Events[:limit]
	}
	return resp, nil
}

// ── emission, verification & recovery ─────────────────────────────────────────

func idempotencyKeyFor(runID int64, attempt int, sha string) string {
	if attempt <= 0 {
		attempt = 1
	}
	return fmt.Sprintf("%d:%d:%s", runID, attempt, strings.ToLower(strings.TrimSpace(sha)))
}

func (s *state) publishRunCompleted(ctx context.Context, iamOrg, provenance string, in RunCompletedEventIn) (*RunCompletedReceipt, error) {
	if s.stores == nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "ci durable event store is not configured")
	}
	st, err := s.storeFor(iamOrg)
	if err != nil {
		return nil, zip.Errorf(http.StatusServiceUnavailable, "ci durable event store unavailable: %v", err)
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	key := idempotencyKeyFor(in.RunID, in.Attempt, in.SHA)
	payloadObj := map[string]any{
		"event":          EventNameRunCompleted,
		"idempotencyKey": key,
		"org":            iamOrg,
		"forgeOrg":       in.Org,
		"repo":           in.Repo,
		"runId":          in.RunID,
		"attempt":        in.Attempt,
		"ref":            in.Ref,
		"sha":            in.SHA,
		"workflow":       in.Workflow,
		"status":         "completed",
		"conclusion":     in.Conclusion,
		"supersededBy":   in.SupersededBy,
		"actor":          in.Actor,
		"url":            in.URL,
		"durationMs":     in.DurationMs,
		"provenance":     provenance,
	}
	payloadBytes, err := json.Marshal(payloadObj)
	if err != nil {
		return nil, err
	}

	rec := RunEventRecord{
		IdempotencyKey: key,
		Event:          EventNameRunCompleted,
		Org:            iamOrg,
		Repo:           in.Repo,
		RunID:          in.RunID,
		Attempt:        in.Attempt,
		SHA:            in.SHA,
		Ref:            in.Ref,
		Workflow:       in.Workflow,
		Conclusion:     in.Conclusion,
		SupersededBy:   in.SupersededBy,
		Provenance:     provenance,
		CreatedAt:      nowFn().UTC(),
	}
	saved, payload, duplicate, err := st.record(ctx, rec, string(payloadBytes))
	if errors.Is(err, errIdempotencyConflict) {
		return nil, zip.Errorf(http.StatusConflict, "idempotency key %s already exists with conflicting repo or conclusion", key)
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "persist ci.run.completed: %v", err)
	}

	receipt := &RunCompletedReceipt{
		Event:          EventNameRunCompleted,
		IdempotencyKey: saved.IdempotencyKey,
		Org:            saved.Org,
		Repo:           saved.Repo,
		RunID:          saved.RunID,
		Attempt:        saved.Attempt,
		SHA:            saved.SHA,
		Conclusion:     saved.Conclusion,
		Provenance:     saved.Provenance,
		Duplicate:      duplicate,
		DeliveryState:  saved.DeliveryState,
		MatchedFlows:   saved.MatchedFlows,
		LastError:      saved.LastError,
	}
	if saved.DeliveryState == "delivered" {
		if !duplicate {
			s.settleDependencies(ctx, st, in.Repo)
		}
		return receipt, nil
	}

	// Emit immediately over ZAP peer plane to Hanzo Auto.
	matched, derr := s.deliverToAuto(ctx, iamOrg, key, []byte(payload))
	if derr != nil {
		_ = st.markAttemptFailed(ctx, key, derr.Error())
		st.forgetDelivered(in.RunID, in.SHA)
		receipt.DeliveryState = "pending"
		receipt.LastError = derr.Error()
	} else {
		_ = st.markDelivered(ctx, key, matched, nowFn().UTC())
		st.rememberDelivered(in.RunID, in.SHA, in.Conclusion)
		receipt.DeliveryState = "delivered"
		receipt.MatchedFlows = matched
		receipt.LastError = ""
	}
	if !duplicate {
		s.settleDependencies(ctx, st, in.Repo)
	}
	return receipt, nil
}

func (s *state) deliverToAuto(ctx context.Context, iamOrg, key string, payload []byte) (int, error) {
	return s.deliverEventToAuto(ctx, iamOrg, EventNameRunCompleted, key, payload)
}

func (s *state) deliverEventToAuto(ctx context.Context, iamOrg, eventName, key string, payload []byte) (int, error) {
	emit := s.emitEvent
	if emit == nil {
		emit = defaultEmitEvent
	}
	// Derive from Background so an incoming HTTP request's own (possibly empty,
	// webhook-authenticated) principal does not shadow the verified target iamOrg
	// on the peer plane, while ctx still bounds cancellation/deadlines.
	pctx, cancel := context.WithCancel(plane.For(context.Background(), iamOrg))
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()

	out, err := emit(pctx, &client.ProductEvent{
		Source:  EventSourceCI,
		Name:    eventName,
		Key:     key,
		Depth:   0,
		Payload: json.RawMessage(payload),
	})
	if err != nil {
		return 0, err
	}
	if out == nil {
		return 0, nil
	}
	return out.Matched, nil
}

// recoverPending retries every durably persisted pending ci.run.completed and
// ci.dependency.satisfied event for the given org, surviving transient peer
// restarts or process restarts.
func (s *state) recoverPending(ctx context.Context, iamOrg string) int {
	if s.stores == nil {
		return 0
	}
	st, err := s.storeFor(iamOrg)
	if err != nil || st == nil {
		return 0
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	recovered := 0
	if pending, err := st.listPending(ctx, 50); err == nil {
		for _, item := range pending {
			matched, derr := s.deliverToAuto(ctx, item.rec.Org, item.rec.IdempotencyKey, []byte(item.payload))
			if derr != nil {
				_ = st.markAttemptFailed(ctx, item.rec.IdempotencyKey, derr.Error())
				continue
			}
			if err := st.markDelivered(ctx, item.rec.IdempotencyKey, matched, nowFn().UTC()); err == nil {
				st.rememberDelivered(item.rec.RunID, item.rec.SHA, item.rec.Conclusion)
				recovered++
			}
		}
	}
	recovered += s.settleDependencies(ctx, st, "")
	return recovered
}

type observedCandidate struct {
	ex  upstream.Execution
	key observedKey
}

// observeCompletedRuns scans the mounted CI snapshot for completed runs and
// feeds each terminal run into the idempotent durable event publisher.
//
// Runs already recorded and delivered with the same conclusion are skipped in
// memory in O(1) without querying SQL or marshaling duplicate payloads. On a
// cold cache (or when new runs / re-runs appear), all uncached runs for an org
// are checked in a single batched latestAttempts query instead of 2*N queries.
func (s *state) observeCompletedRuns(ctx context.Context) int {
	if s.h == nil || s.stores == nil {
		return 0
	}
	snap, err := callAs[upstream.Executions](ctx, s.h, "/v1/ci/runs", authz.AdminOrg, "")
	if err != nil || snap == nil {
		return 0
	}
	var (
		orgOrder  []string
		orgStores = make(map[string]*eventStore, 4)
		orgRuns   = make(map[string][]observedCandidate, 4)
	)
	for _, ex := range snap.Executions {
		if !strings.EqualFold(ex.Status, "completed") || strings.TrimSpace(ex.Conclusion) == "" {
			continue
		}
		if ex.ID <= 0 || ex.Org == "" || ex.Repo == "" || len(strings.TrimSpace(ex.SHA)) < 7 {
			continue
		}
		iamOrg := forgeOwnerToIAMOrg(ex.Org)
		st, ok := orgStores[iamOrg]
		if !ok {
			st, err = s.storeFor(iamOrg)
			if err != nil {
				orgStores[iamOrg] = nil
				continue
			}
			orgStores[iamOrg] = st
		}
		if st == nil || st.isDelivered(ex.ID, ex.SHA, ex.Conclusion) {
			continue
		}
		if _, listed := orgRuns[iamOrg]; !listed {
			orgOrder = append(orgOrder, iamOrg)
		}
		orgRuns[iamOrg] = append(orgRuns[iamOrg], observedCandidate{
			ex:  ex,
			key: normalizeObservedKey(ex.ID, ex.SHA),
		})
	}
	if len(orgOrder) == 0 {
		return 0
	}

	var fc *forge.Client
	emitted := 0
	for _, iamOrg := range orgOrder {
		st := orgStores[iamOrg]
		candidates := orgRuns[iamOrg]
		runIDs := make([]int64, len(candidates))
		for i, c := range candidates {
			runIDs[i] = c.ex.ID
		}
		latest, err := st.latestAttempts(ctx, runIDs)
		if err != nil {
			continue
		}
		for _, c := range candidates {
			ex := c.ex
			in := RunCompletedEventIn{
				RunID: ex.ID, Attempt: 1, Org: ex.Org, Repo: ex.Org + "/" + ex.Repo, Ref: ex.Branch, SHA: ex.SHA,
				Workflow: ex.Workflow, Status: "completed", Conclusion: ex.Conclusion,
				Actor: ex.Actor, URL: ex.URL, DurationMs: durationMs(ex.StartedAt, ex.EndedAt),
			}
			prev, found := latest[c.key]
			switch {
			case found && strings.EqualFold(prev.conclusion, ex.Conclusion):
				if prev.deliveryState == "delivered" {
					st.rememberDelivered(ex.ID, ex.SHA, prev.conclusion)
					continue
				}
				in.Attempt = prev.attempt
			case !found && !strings.EqualFold(strings.TrimSpace(ex.Conclusion), "cancelled"):
				// New non-cancelled run: no Factory detail read needed.
			default:
				rctx, cancel := context.WithTimeout(ctx, forgeRead)
				if fc == nil {
					fc, err = s.forgeClientState(rctx)
					if err != nil {
						cancel()
						continue
					}
				}
				r, rerr := fc.Machine().Run(rctx, ex.Org, ex.Repo, ex.ID)
				cancel()
				if rerr != nil || r.Status != "completed" || r.Conclusion == "" {
					continue // held: read again next tick
				}
				in.Attempt, in.Conclusion, in.SupersededBy = max(r.Attempt, 1), r.Conclusion, r.SupersededBy
			}
			receipt, err := s.publishRunCompleted(ctx, iamOrg, "poller:forge", in)
			if err == nil && receipt != nil {
				if !receipt.Duplicate {
					emitted++
				}
				latest[c.key] = runAttemptState{
					attempt:       receipt.Attempt,
					conclusion:    receipt.Conclusion,
					deliveryState: receipt.DeliveryState,
				}
			}
		}
	}
	return emitted
}

func (s *state) runEventLoop(ctx context.Context) {
	// Immediately flush pending events left over from a prior process lifecycle.
	for _, org := range []string{"hanzo", "lux", "zoo"} {
		s.recoverPending(ctx, org)
	}
	ticker := time.NewTicker(eventRecoveryTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.observeCompletedRuns(ctx)
			for _, org := range []string{"hanzo", "lux", "zoo"} {
				s.recoverPending(ctx, org)
			}
		}
	}
}

func (o ops) verifyWebhookSignature(ctx context.Context, c *zip.Ctx) error {
	// Replay window check when timestamp header is supplied.
	if tsRaw := strings.TrimSpace(firstHeader(c, "X-Hanzo-Timestamp", "X-Webhook-Timestamp")); tsRaw != "" {
		ts, err := strconv.ParseInt(tsRaw, 10, 64)
		if err != nil {
			return zip.Errorf(http.StatusUnauthorized, "invalid webhook timestamp")
		}
		delta := o.now().UTC().Sub(time.Unix(ts, 0).UTC())
		if delta < -maxWebhookReplaySkew || delta > maxWebhookReplaySkew {
			return zip.Errorf(http.StatusUnauthorized, "webhook timestamp outside replay window")
		}
	}
	secret, err := o.readWebhookSecret(ctx)
	if err != nil {
		return zip.Errorf(http.StatusServiceUnavailable, "ci webhook secret unavailable: %v", err)
	}
	body := c.Body()
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	want := mac.Sum(nil)

	for _, hdr := range webhookSigHeaders {
		raw := strings.TrimSpace(c.Header(hdr))
		if raw == "" {
			continue
		}
		raw = strings.TrimPrefix(raw, "sha256=")
		got, err := hex.DecodeString(raw)
		if err == nil && hmac.Equal(want, got) {
			return nil
		}
	}
	return zip.Errorf(http.StatusUnauthorized, "invalid webhook HMAC signature")
}

func (o ops) readWebhookSecret(ctx context.Context) (string, error) {
	if o.s != nil && o.s.State.webhookSecret != nil {
		return o.s.State.webhookSecret(ctx)
	}
	if envSec := strings.TrimSpace(os.Getenv("CI_WEBHOOK_SECRET")); envSec != "" {
		return envSec, nil
	}
	var kms forge.Secrets
	if o.s != nil {
		kms = o.s.State.kms
	}
	if kms == nil {
		kms = cloud.KMSPeer{}
	}
	rctx := plane.For(ctx, cluster.Platform)
	b, err := kms.GetSecret(rctx, forge.WebhookRef)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", forge.WebhookRef, err)
	}
	v := strings.TrimSpace(string(b))
	if v == "" {
		return "", fmt.Errorf("%s is empty", forge.WebhookRef)
	}
	return v, nil
}

func hasAnyHeader(c *zip.Ctx, names []string) bool {
	for _, n := range names {
		if strings.TrimSpace(c.Header(n)) != "" {
			return true
		}
	}
	return false
}

func firstHeader(c *zip.Ctx, names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(c.Header(n)); v != "" {
			return v
		}
	}
	return ""
}

func forgeOwnerToIAMOrg(owner string) string {
	for iamOrg, owned := range estateNamespaces {
		for _, ns := range owned {
			if strings.EqualFold(ns, owner) {
				return iamOrg
			}
		}
	}
	return strings.ToLower(strings.TrimSpace(owner))
}
