package datastore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// hanzo.cloud_usage is the per-inference spend ledger: the ai router appends one
// row per call, and cloud's read surfaces (analytics, usage, evals, leaderboard,
// link) aggregate it. A fresh warehouse has no such table, so every reader must
// create it idempotently before its first SELECT.
//
// The DDL below is a SECOND copy of ai/object/cloud_usage.go's, and that is
// deliberate. ai keeps its own for its WRITE path; this one serves cloud's read
// path. The reason cloud cannot just call ai's: aiobject.EnsureCloudUsageTable
// execs through object.DatastoreExec, whose connection is opened only by
// object.InitDatastore, which runs only inside aimod.Use. None of
// cmd/{analytics,ask,evals,leaderboard,link,usage} link the ai module,
// so that call ALWAYS returned "datastore: not connected" and every caller
// silently took its failure branch — an honest-empty dashboard on a warehouse
// that was up. Meanwhile THIS package's connection is live in exactly those
// binaries.
//
// The alternative to a copy is a func var the host injects. That client is never
// wired here by construction: the whole point of these binaries is that they do
// not link ai, so the var is nil in all six and the read path is dead again.
// Two copies of idempotent DDL against one table converge; a nil hook does not.
// Keep in lockstep with ai/object/cloud_usage.go and the zapWriteUsage INSERT.
const cloudUsageTableDDL = `
	CREATE TABLE IF NOT EXISTS hanzo.cloud_usage (
		id String,
		timestamp DateTime,
		owner String,
		user_id String,
		organization String,
		project String,
		model String,
		provider String,
		request_id String,
		prompt_tokens UInt32,
		completion_tokens UInt32,
		total_tokens UInt32,
		cache_read_tokens UInt32,
		cache_write_tokens UInt32,
		cost_cents UInt64,
		currency String,
		status String,
		error_msg String,
		is_premium UInt8,
		is_stream UInt8,
		client_ip String,
		byo UInt8,
		fee_cents Int64,
		account String,
		cost_nano Int64,
		billed_nano Int64,
		margin_nano Int64,
		unpriced UInt8,
		cache_saved_nano Int64
	) ENGINE = ReplacingMergeTree()
	ORDER BY (timestamp, organization, user_id, id)
	TTL timestamp + INTERVAL 2 YEAR`

// cloudUsageColumnMigration brings an ALREADY-EXISTING table up to the current
// schema in one replicated ALTER: CREATE TABLE IF NOT EXISTS is a no-op on a
// table created before these columns were added, and Migrate inspects
// system.columns to send only the absent clauses in a single ALTER (or nothing
// when all are present).
//
// Columns:
//   - byo, fee_cents, account
//   - cost_nano, billed_nano, margin_nano: nano-USD margin ledger (money-of-record)
//   - unpriced: 1 when the model had no configured price and billed at default
//   - project: caller's org sub-scope (X-Project-Id)
//   - cache_saved_nano: prompt-cache savings in nano-USD
const cloudUsageColumnMigration = `
ALTER TABLE hanzo.cloud_usage
  ADD COLUMN IF NOT EXISTS byo UInt8,
  ADD COLUMN IF NOT EXISTS fee_cents Int64,
  ADD COLUMN IF NOT EXISTS account String,
  ADD COLUMN IF NOT EXISTS cost_nano Int64,
  ADD COLUMN IF NOT EXISTS billed_nano Int64,
  ADD COLUMN IF NOT EXISTS margin_nano Int64,
  ADD COLUMN IF NOT EXISTS unpriced UInt8,
  ADD COLUMN IF NOT EXISTS project String,
  ADD COLUMN IF NOT EXISTS cache_saved_nano Int64`

// Spend is the spend of a SET of usage rows in whole US cents, and the ONE place
// that answer is written. Every board that reports money — analytics, the admin
// ledger, evals, per-org usage, the leaderboard rollup — selects this, so they
// cannot disagree about what a window cost.
//
// It sums the money first and rounds ONCE, half a cent up. The order is the whole
// point. cost_nano is the money of record and a served call routinely costs a
// fraction of a cent, so rounding each row and adding the roundings charges a whole
// cent for a call that cost a tenth of one: an error that grows with the number of
// calls rather than with the money, which is why it reads worst exactly where
// traffic is cheapest and highest. Summed first, the same rows round to what they
// cost, and the most a window can be off by is half a cent.
//
// The rounding is integer, not round(x/1e7): Datastore's round() is float and
// banker's at the midpoint, and this must match the writer's nanoToCents.
//
// It reads the ledger's cost_nano and the rollup's, which carry the same name, so
// one expression serves both.
const Spend = "intDiv(sum(cost_nano) + 5000000, 10000000)"

// Billed is the customer-billed retail amount of a SET of usage rows in whole US
// cents, rounded once half a cent up just like Spend. Hanzo-hosted models (zen*,
// enso*, kai) record provider COGS cost_nano = 0 while billing retail billed_nano > 0;
// legacy rows written before billed_nano existed fall back to cost_nano. Customer
// usage dashboards, org spend summaries, and billing analytics select Billed;
// provider-cost / margin burn queries select Spend.
const Billed = "intDiv(sum(if(billed_nano > 0, billed_nano, cost_nano)) + 5000000, 10000000)"

// Cents renders a nano-USD aggregate expression in whole US cents by the rule Spend
// states: sum first, round once, half a cent up. Spend is Cents("sum(cost_nano)").
func Cents(nano string) string { return "intDiv(" + nano + " + 5000000, 10000000)" }

// createDatabase makes the target database idempotently, the same first step
// clients/sbom takes. ai's version omits it because ai's write path only ever
// runs where the ai router already created the database; cloud's read path has no
// such guarantee — on a fresh warehouse these readers ARE the first writer, and a
// CREATE TABLE against a database that does not exist fails.
const createDatabase = `CREATE DATABASE IF NOT EXISTS hanzo`

var (
	cloudUsageMu    sync.Mutex
	cloudUsageReady atomic.Bool

	// Overridable hooks for unit tests.
	cloudUsageIsUp = Ready
	cloudUsageExec = Exec
)

// EnsureCloudUsage creates hanzo.cloud_usage if absent, then applies the additive
// column migrations so a pre-existing table gains the newer columns. Only SUCCESS
// latches, so a warehouse still connecting at boot is retried on the next call
// rather than poisoned forever. Serialized by cloudUsageMu so concurrent callers
// at boot do not race DDL against a replicated warehouse.
func EnsureCloudUsage(ctx context.Context) error {
	if cloudUsageReady.Load() {
		return nil
	}
	if !cloudUsageIsUp() {
		return fmt.Errorf("datastore not connected")
	}
	cloudUsageMu.Lock()
	defer cloudUsageMu.Unlock()
	if cloudUsageReady.Load() {
		return nil
	}
	if err := cloudUsageExec(ctx, createDatabase); err != nil {
		return fmt.Errorf("ensure database: %w", err)
	}
	if err := cloudUsageExec(ctx, cloudUsageTableDDL); err != nil {
		return err
	}
	if err := Migrate(ctx, cloudUsageColumnMigration); err != nil {
		return err
	}
	cloudUsageReady.Store(true)
	return nil
}
