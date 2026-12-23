// Copyright 2023-2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// warehouse.go — THE SINK. The first consumer of the EVENT stream, and the one that
// makes a fact queryable.
//
// It is a CONSUMER, not a step in the ingest path. The endpoint published and answered
// already (bus.go); this runs behind it, on its own durable, at its own pace. A
// warehouse that is down therefore stops rows from LANDING, never from being ACCEPTED —
// they wait on the stream and land when it returns. That is the difference between
// backpressure and data loss, and it is the reason the insert moved off the handler.
//
// ONE DURABLE PER SIGNAL, not per table. The signals share one table now, but they do
// NOT share a queue: event.error draining slowly must not hold up event.act, so each
// binds its own durable filtered to its own subject. Isolation is a property of the
// hand-off, and it survives the tables merging.
//
// COMMIT, THEN ACK — in that order, always. The insert must be on disk before the
// message is acknowledged; acking first would lose the fact while the bus believed it
// delivered. An unacked message is redelivered, which is safe because the fact table is
// a ReplacingMergeTree keyed (org, time, id): a redelivered fact collapses on merge
// instead of duplicating. Idempotency is therefore STRUCTURAL — no consumer hand-rolls
// it, and a new consumer cannot forget it. `signal` leading the partition key keeps
// that collapse per-signal, so an id collision across two signals cannot delete a row.
//
// ASYNC INSERT IS WHAT MAKES PER-MESSAGE ACKING AFFORDABLE. One INSERT per event would
// explode the part count; the store's own async_insert batches many statements into one
// part server-side, and wait_for_async_insert=1 makes the statement return only once
// that batch is flushed. So the commit-before-ack ordering holds AND the write pattern
// stays columnar. The batching lives where the batching belongs — in the store — rather
// than in a buffer this process would lose on restart.

package event

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hanzoai/pubsub-go/jetstream"
	"hanzo.ai/cloud/datastore"
	dsdriver "hanzo.ai/cloud/internal/driver/datastore"
	"hanzo.ai/cloud/internal/host"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/bus/pubsub"
	luxlog "lux.network/log"
)

// warehouseReady, warehouseExec and warehouseQuery are the store gate, the statement
// executor and the reader the economic signal decides with, held as values on the
// same terms as resolveKeyOrg: production is always the one datastore client, and a
// test substitutes them to drive the sink and the economic plane without standing up
// a store.
var (
	warehouseReady   = datastore.Ready
	warehouseExec    = datastore.Exec
	warehouseWait    = datastore.Wait
	warehouseQuery   = datastore.Query
	warehouseBreaker = dsdriver.DefaultBreaker()
)

// warehouseGrace bounds how long a request waits for a warehouse that has not
// connected yet. The dial starts at mount and takes milliseconds, so the first
// requests after a start land instead of answering 503; a warehouse that is
// genuinely down still gets its 503, this much later.
var warehouseGrace = 2 * time.Second

// insertSettings put the batching in the store. wait_for_async_insert=1 keeps the
// statement synchronous from this process's point of view, which is what the
// commit-before-ack ordering depends on.
//
// It renders BEFORE the VALUES keyword. The Values input format reads everything
// after VALUES as data, so a trailing SETTINGS is not a setting — it is a row the
// parser cannot read, and the statement fails with CANNOT_PARSE_INPUT_ASSERTION_FAILED.
const insertSettings = " SETTINGS async_insert=1, wait_for_async_insert=1"

// ackWait bounds how long a consumer may hold a message before the bus redelivers it,
// and maxDeliver bounds how many times a poisonous fact can be retried before the bus
// stops handing it out. A fact the store rejects on every attempt is a fact the store
// will never take; retrying it forever would wedge the durable behind it.
//
// A fact that did not land goes back to the bus after retryDelay: doubling from
// retryFirst, never more than retryMax. The budget is therefore TIME, not attempts —
// maxDeliver deliveries on that schedule span about an hour, so a store that is down
// for a restart, or for most of an hour, loses nothing, and a poisonous fact still
// stops, costing one failed insert a minute until it does.
const (
	ackWait    = 60 * time.Second
	maxDeliver = 64
	retryFirst = time.Second
	retryMax   = time.Minute
)

// retryDelay is how long the bus holds a fact that failed its delivered'th attempt
// before offering it again.
func retryDelay(delivered uint64) time.Duration {
	d := retryFirst
	for i := uint64(1); i < delivered && d < retryMax; i++ {
		d *= 2
	}
	return min(d, retryMax)
}

// consumeConcurrency is how many clients pull each durable at once. Keeping this
// bounded (2 pullers × 6 writers = 12 max concurrent inserts per replica, up to
// eventBatchMax rows per statement) prevents exceeding ClickHouse's
// max_concurrent_queries ceiling (100) across multiple replicas while coalescing
// each batch into a single INSERT.
const (
	consumeConcurrency = 2
	eventBatchMax      = 64
	eventBatchWait     = 250 * time.Millisecond
)

// table is WHERE a signal lands and HOW a row is built for it: one name, one column
// list, one row builder. There are exactly TWO, because there are exactly two grains —
// an occurrence HAPPENED, a sample was MEASURED. Everything that used to differ per
// signal (the columns, the args, the statement) is now shared, which is the whole
// point: five signals write the identical row shape, so they cannot drift into five
// shapes of one envelope.
type table struct {
	name    string
	columns []string
	args    func(message) []any
}

// writer binds ONE signal to its table. The consume loop, the ack ordering and the
// tenancy check are shared; a writer is that mapping, and whether it is kept.
type writer struct {
	signal signal
	table  table
	// keep is a signal the sink never gives up on. An ordinary fact is abandoned
	// after maxDeliver failed inserts, because one the store refuses every time
	// would otherwise hold its durable forever. A kept fact is a payment that has
	// already moved: it waits on the stream, retried every keepRetry, until the
	// warehouse takes it or the stream's own age bound expires it — and the
	// statement that put it there answered only after it was durable (bus.go).
	keep bool
}

// keepRetry spaces a kept fact's retries, so a warehouse that is down costs each
// puller one attempt per interval rather than a loop.
const keepRetry = 5 * time.Second

// deliveries is how many times the bus hands a writer's fact out before giving up:
// maxDeliver, or without limit for a kept signal.
func (w writer) deliveries() int {
	if w.keep {
		return -1
	}
	return maxDeliver
}

// factColumns is the column list of event.fact, in position order, written down ONCE.
// ingested_at is deliberately absent: the server stamps it through a column DEFAULT, so
// nothing on the wire can influence when a row expires or which copy of a redelivered
// fact wins.
//
// `el` binds as a tuple of six and `frames.*` as five parallel arrays; everything else
// is one placeholder. That is why the placeholder list is BUILT from the columns
// (statement, below) rather than counted by hand.
var factColumns = []string{
	// spine
	"org", "signal", "time", "id",
	// what
	"name", "kind", "message", "severity", "duration",
	// where
	"product", "env", "service", "release", "url", "path",
	// who
	"person_id", "distinct_id", "anonymous_id", "groups",
	// correlation
	"session_id", "trace_id", "span_id", "parent", "resource",
	// open
	"attributes", "el",
	// error
	"issue", "class", "origin", "handled",
	"`frames.function`", "`frames.file`", "`frames.line`", "`frames.column`", "`frames.own`",
	// span
	"status",
	// clip
	"object", "bytes",
}

// elPlaceholder is the `el` tuple's binding: a tuple literal of six placeholders. A
// named tuple accepts a positional tuple of convertible element types, so the six
// annotation values bind as ordinary scalars.
const elPlaceholder = "(?, ?, ?, ?, ?, ?)"

// factArgs renders ONE message as the values of factColumns, in exactly that order.
// There is one of these rather than one per signal, because there is one row shape.
func factArgs(m message) []any {
	el := m.El
	if el == nil {
		el = &messageEl{}
	}
	path := el.Path
	if path == nil {
		path = []string{}
	}
	fn, file := make([]string, 0, len(m.Frames)), make([]string, 0, len(m.Frames))
	line, col := make([]uint32, 0, len(m.Frames)), make([]uint32, 0, len(m.Frames))
	own := make([]bool, 0, len(m.Frames))
	for _, fr := range m.Frames {
		fn, file = append(fn, fr.Function), append(file, fr.File)
		line, col = append(line, fr.Line), append(col, fr.Column)
		own = append(own, fr.Own)
	}
	return []any{
		m.Org, m.Signal, m.Time, m.ID,
		m.Name, m.Kind, m.Message, m.Severity, m.Duration,
		m.Product, m.Env, m.Service, m.Release, m.URL, m.Path,
		m.Person, m.Distinct, m.Anonymous, nonNilMap(m.Groups),
		m.Session, m.Trace, m.Span, m.Parent, m.Resource,
		nonNilMap(m.Attributes), el.Label, el.Role, el.Testid, el.Name, el.Component, path,
		m.Issue, m.Class, m.Origin, m.Handled,
		fn, file, line, col, own,
		m.Status,
		m.Object, m.Bytes,
	}
}

// nonNilMap keeps a nil map from binding as NULL into a non-nullable Map column.
func nonNilMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// occurrence is the table every signal but `sample` lands in.
var occurrence = table{name: factTable, columns: factColumns, args: factArgs}

// writers is THE SINK SURFACE: one writer per signal, and the one list the consumers
// derive from.
//
// signalSample IS ABSENT, DELIBERATELY, and the reason has moved. It used to be that
// the metric table had no org column at all — its identity was
// (env, temporality, metric_name, fingerprint) — so a writer would have had to insert a
// row it could not attribute to a tenant, and two orgs reporting the same metric name
// would have hashed to one fingerprint and interleaved their samples into one series.
// That is a cross-tenant write, not a missing feature.
//
// The org-keyed table now EXISTS (event.sample, migration 0003), so the remaining
// precondition is that the rename has been applied to the deployment this binary talks
// to. Adding the sixth writer against a table that is not there yet would make the
// endpoint accept metrics and the sink fail every insert until the bus gave up on
// them — a 200 that means "discarded", which is exactly the failure the derivation
// below exists to prevent. So the writer lands with the migration, in one line:
//
//	{signalSample, measurement}
//
// where `measurement` is table{name: sampleTable, columns: …, args: …}.
//
// Until then the endpoint REFUSES a sample rather than accepting it (landableSignals,
// below) — the same refusal for the same reason, at the boundary where a caller can
// still be told.
var writers = []writer{
	{signal: signalAct, table: occurrence},
	{signal: signalClip, table: occurrence},
	{signal: signalError, table: occurrence},
	{signal: signalLog, table: occurrence},
	{signal: signalSpan, table: occurrence},
	{signal: signalEconomic, table: occurrence, keep: true},
}

// landableSignals is WHICH SIGNALS CAN BE MADE DURABLE, derived from writers so the
// answer is written down ONCE. The endpoint reads it (ingestEvents, capture.go) and
// refuses a fact it cannot land, which is what keeps "accepted" honest: publishing to
// a subject no writer drains would put the fact on the stream, answer 200, and then
// let it expire at MaxAge with nothing to show for it.
//
// Deriving it — rather than keeping a second list of "supported types" beside the
// writers — is what makes the two impossible to disagree about. A writer added here is
// a signal the endpoint accepts, in one edit.
var landableSignals = func() map[signal]bool {
	m := make(map[signal]bool, len(writers))
	for _, w := range writers {
		m[w.signal] = true
	}
	return m
}()

// ── acknowledged loss, counted ───────────────────────────────────────────────
//
// Two things remove a fact the endpoint ALREADY ANSWERED 200 FOR, and both used to happen
// with nothing to alarm on:
//
//   - undecodable — a message that does not parse is acked and dropped (land, below).
//     That is the right call for the durable, and it is still a lost fact.
//   - exhausted — after maxDeliver failed attempts the bus stops redelivering. It
//     announces that on the MAX_DELIVERIES advisory, which nothing subscribed to, so
//     the fact vanished leaving no record anywhere at all.
//
// Both are counted here and reported by /v1/event/health, so the alarm is
// "lost > 0" on a probe an operator already scrapes rather than a log line nobody
// greps. A COUNTER IS THE FLOOR, NOT THE CEILING: neither case recovers the fact. The
// dead-letter stream that re-publishes the raw payload for replay is the real answer
// and is its own change — this is what makes the loss impossible to miss meanwhile.
var (
	lostUndecodable atomic.Int64
	lostExhausted   atomic.Int64
)

// loss is the sink's own health: what it has irrecoverably dropped since boot.
type loss struct {
	// Undecodable counts messages acked without landing because they did not parse.
	Undecodable int64 `json:"undecodable"`
	// Exhausted counts facts the bus abandoned after maxDeliver failed inserts.
	Exhausted int64 `json:"exhausted"`
}

func lossReport() loss {
	return loss{
		Undecodable: lostUndecodable.Load(),
		Exhausted:   lostExhausted.Load(),
	}
}

// maxDeliverAdvisory is the bus's own announcement that it has GIVEN UP on a message —
// the one event that marks a fact as lost rather than late. The subject is JetStream's
// published advisory grammar
// ($JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>); the trailing
// wildcard covers every durable this sink binds, present and future, so a table added
// to writers is watched without a second edit.
var maxDeliverAdvisory = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + EventStream + ".*"

// statement renders this sink's INSERT: the fixed column list (never caller input) and
// one placeholder per bound value. `el` is the one column whose binding is a tuple of
// six, so the placeholder list is built from the columns rather than counted.
//
// It hangs off the TABLE and not the writer, because five writers share one statement:
// rendering it per signal would be five identical strings that a sixth signal could
// silently make six different ones.
func (t table) statement() string {
	return t.statementN(1)
}

func (t table) statementN(n int) string {
	ph := make([]string, 0, len(t.columns))
	for _, c := range t.columns {
		if c == "el" {
			ph = append(ph, elPlaceholder)
			continue
		}
		ph = append(ph, "?")
	}
	tuple := "(" + strings.Join(ph, ", ") + ")"
	prefix := "INSERT INTO " + t.name + " (" + strings.Join(t.columns, ", ") + ")" +
		insertSettings + " VALUES "
	if n <= 1 {
		return prefix + tuple
	}
	var b strings.Builder
	b.Grow(len(prefix) + n*(len(tuple)+2))
	b.WriteString(prefix)
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(tuple)
	}
	return b.String()
}

// write commits ONE fact. It returns an error when the row did not land, which is what
// keeps the message unacked and therefore redelivered.
//
// It REFUSES an unattributed fact. org is stamped server-side at normalize, so an empty
// one cannot arrive from a well-formed lane — but this is the last gate before a row
// exists, and a row with no tenant is readable by every tenant. Fail closed here rather
// than trust that every future publisher got it right.
func (w writer) write(ctx context.Context, m message) error {
	return w.writeBatch(ctx, []message{m})
}

func (w writer) writeBatch(ctx context.Context, msgs []message) error {
	if len(msgs) == 0 {
		return nil
	}
	for _, m := range msgs {
		if strings.TrimSpace(m.Org) == "" {
			return fmt.Errorf("refusing an unattributed %s fact (id %q)", w.signal, m.ID)
		}
	}
	if err := warehouseBreaker.Allow(); err != nil {
		return err
	}
	args := make([]any, 0, len(msgs)*len(w.table.columns))
	for _, m := range msgs {
		args = append(args, w.table.args(m)...)
	}
	if err := warehouseExec(ctx, w.table.statementN(len(msgs)), args...); err != nil {
		warehouseBreaker.RecordFailure(err)
		return err
	}
	warehouseBreaker.RecordSuccess()
	// The second writer into event.* — the bus drain. It counts on the same
	// series as the o11y plane sink so a stream's row rate is the whole truth
	// about that stream, whichever path is carrying it.
	//
	// COUNTED PER SIGNAL, NOT PER TABLE, and that is the whole point of the
	// series. Five signals now share one table, so `w.table.name` would report
	// every one of them as `event.fact` — and "no span has landed in 30 minutes"
	// (cloud/metrics_plane.go, the rule this counter exists for) would become
	// unanswerable in the same commit that made the rows harder to lose. A
	// per-signal series says WHICH one stopped; the table says only that
	// something is still arriving.
	//
	// The name is the signal's own subject, which is what the o11y plane sink
	// already reports for the rows it carries (event.span, event.log). One
	// string, one series, whichever writer lands the row — exactly as before the
	// table merged, because the reader's unit never was the table.
	host.ObserveRows(w.signal.subject(), len(msgs))
	return nil
}

// drain owns the consumers — one per writer, all on the one bus connection. It is the
// SINK of the plane; forward.go's `sink` is a different thing entirely (the outbound
// fan-out to an org's connected ad platforms), which is why this one is named for what
// it does to the stream rather than for being a sink.
type drain struct {
	log luxlog.Logger

	mu     sync.Mutex
	cancel context.CancelFunc
	client *pubsub.Client
}

// start brings the sink up in the background. It never blocks and never fails a mount:
// a bus or a store that is down at boot is a warning and a retry, because the endpoint
// can keep accepting into the stream regardless — which is exactly the decoupling the bus
// buys.
func (s *drain) start() {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	go s.run(ctx)
	s.log.Info("event sink started", "stream", EventStream, "tables", tableNames())
}

// stop cancels the consumers and closes the connection.
func (s *drain) stop() {
	s.mu.Lock()
	cancel, cl := s.cancel, s.client
	s.cancel, s.client = nil, nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if cl != nil {
		_ = cl.Close()
	}
}

// run connects and consumes, reconnecting forever until ctx is canceled.
func (s *drain) run(ctx context.Context) {
	for ctx.Err() == nil {
		cl, err := pubsub.Connect(ctx, &pubsub.Config{
			URL:             busURL(),
			Name:            subjectRoot + "-sink",
			EnableJetStream: true,
			MaxReconnects:   -1,
		})
		if err != nil {
			s.log.Warn("event sink: bus connect failed — retrying", "url", busURL(), "err", err)
			sleep(ctx, 5*time.Second)
			continue
		}
		s.setClient(cl)
		if err := s.consume(ctx, cl); err != nil && ctx.Err() == nil {
			s.log.Warn("event sink: consume ended — reconnecting", "err", err)
		}
		_ = cl.Close()
		s.setClient(nil)
		sleep(ctx, 2*time.Second)
	}
}

// consume binds one durable per writer and runs its loop. Each is filtered to its own
// subject, so the tables drain independently.
func (s *drain) consume(ctx context.Context, cl *pubsub.Client) error {
	// Everything bound below lives exactly as long as this connection: run closes
	// cl when consume returns, and a consumer left waiting on the parent context
	// would outlive it and double up on the next connect.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, len(writers))
	// Watch the give-up advisory BEFORE binding the durables, so a message that
	// exhausts its deliveries during this connection is counted rather than missed.
	// A failure to subscribe is a warning and not a consume failure: losing the
	// ACCOUNTING must never stop the LANDING.
	if sub, err := cl.Subscribe(maxDeliverAdvisory, s.exhausted); err != nil {
		s.log.Warn("event sink: max-deliveries advisory unwatched — abandoned facts will not be counted",
			"subject", maxDeliverAdvisory, "err", err)
	} else {
		defer func() { _ = sub.Unsubscribe() }()
	}
	for _, w := range writers {
		durable := subjectRoot + "-" + string(w.signal)
		if _, err := cl.CreateConsumer(ctx, EventStream, &pubsub.ConsumerConfig{
			Name:          durable,
			Durable:       durable,
			Description:   "land " + w.signal.subject() + " in " + w.table.name,
			FilterSubject: w.signal.subject(),
			// DeliverAll, not DeliverNew: a sink that starts after the endpoint has been
			// accepting must land what is already on the stream, which is the whole
			// point of the stream outliving this process.
			DeliverPolicy: pubsub.DeliverAll,
			AckPolicy:     pubsub.AckExplicit,
			AckWait:       ackWait,
			MaxDeliver:    w.deliveries(),
		}); err != nil {
			return fmt.Errorf("create consumer %s: %w", durable, err)
		}
		// One durable, MANY pullers. A JetStream pull consumer load-balances across
		// every client bound to it, so this is concurrency without a second cursor:
		// each message is still delivered once, and still acked only after ITS OWN
		// row has landed. Redelivery, MaxDeliver and the abandoned-fact advisory all
		// mean exactly what they meant with one puller.
		//
		// It is the fix for a throughput floor that had nothing to do with the store.
		// The sink commits one row per message, and insertSettings asks the store to
		// batch (async_insert) while wait_for_async_insert holds the call open until
		// the block is durable. With a single puller those two are in deadlock: the
		// one in-flight row IS the whole batch, so every insert pays a full
		// materialized-view cascade to land it, and the next message cannot start
		// until it finishes. Throughput collapses to 1/insert-latency — measured at
		// ~24 rows/min against a ~2.5s cascade — regardless of how much is queued.
		//
		// Pulling concurrently gives async_insert real blocks to coalesce and lets
		// the store overlap the cascades, so the ceiling becomes the store's rather
		// than the round-trip's.
		var once sync.Once
		send := func(err error) { once.Do(func() { errc <- err }) }
		for i := range consumeConcurrency {
			// Contained: this runs over bus payloads, so a panic here would kill the
			// process and every tenant with it rather than this one consumer.
			cloud.Go(s.log, "event.sink", []any{"signal", string(w.signal), "puller", i}, func() {
				defer send(fmt.Errorf("event sink: %s consumer panicked (recovered)", w.signal))
				send(s.pull(ctx, cl, w, durable))
			})
		}
	}
	// The insights bridge rides this connection but not this error channel: it
	// retries on its own, so it can never take the landing down with it.
	cloud.Go(s.log, "event.bridge", nil, func() { s.relay(ctx, cl) })
	cloud.Go(s.log, "event.bridge.errors", nil, func() { s.relayErrors(ctx, cl) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errc:
		return err
	}
}

// pull is one puller on w's durable: it fetches up to eventBatchMax messages,
// lands valid facts in a single INSERT, acks them once on disk, and otherwise
// naks them with backoff to be offered again after retryDelay.
func (s *drain) pull(ctx context.Context, cl *pubsub.Client, w writer, durable string) error {
	cons, err := cl.JetStream().Consumer(ctx, EventStream, durable)
	if err != nil {
		return fmt.Errorf("bind consumer %s: %w", durable, err)
	}
	for ctx.Err() == nil {
		batch, err := cons.Fetch(eventBatchMax, jetstream.FetchMaxWait(eventBatchWait))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("fetch %s: %w", durable, err)
		}
		var msgs []jetstream.Msg
		for msg := range batch.Messages() {
			msgs = append(msgs, msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("consume %s: %w", durable, err)
		}
		if len(msgs) == 0 {
			continue
		}
		s.landBatch(ctx, w, msgs)
	}
	return nil
}

func (s *drain) landBatch(ctx context.Context, w writer, msgs []jetstream.Msg) {
	validMsgs := make([]jetstream.Msg, 0, len(msgs))
	validFacts := make([]message, 0, len(msgs))
	for _, msg := range msgs {
		m, err := decodeMessage(msg.Data())
		switch {
		case errors.Is(err, errNotAFact):
			s.log.Debug("event sink: not a fact — acked and left to its own consumer",
				"subject", msg.Subject())
			_ = msg.Ack()
			continue
		case err != nil:
			s.log.Error("event sink: undecodable message — acked and dropped, FACT LOST",
				"subject", msg.Subject(), "lost", lostUndecodable.Add(1), "err", err)
			_ = msg.Ack()
			continue
		}
		if strings.TrimSpace(m.Org) == "" {
			s.log.Warn("event sink: refusing unattributed fact", "signal", w.signal, "id", m.ID)
			nakDelayed(msg)
			continue
		}
		validMsgs = append(validMsgs, msg)
		validFacts = append(validFacts, m)
	}
	if len(validFacts) == 0 {
		return
	}
	if !warehouseReady() {
		for _, msg := range validMsgs {
			nakDelayed(msg)
		}
		if w.keep {
			sleep(ctx, keepRetry)
		}
		return
	}
	if err := w.writeBatch(ctx, validFacts); err != nil {
		s.log.Warn("event sink: insert failed — will redeliver",
			"table", w.table.name, "count", len(validFacts), "sample_id", validFacts[0].ID, "err", err)
		for _, msg := range validMsgs {
			nakDelayed(msg)
		}
		if w.keep {
			sleep(ctx, keepRetry)
		}
		return
	}
	for _, msg := range validMsgs {
		_ = msg.Ack()
	}
}

func nakDelayed(msg jetstream.Msg) {
	delivered := uint64(1)
	if md, err := msg.Metadata(); err == nil {
		delivered = md.NumDelivered
	}
	_ = msg.NakWithDelay(retryDelay(delivered))
}

// land commits ONE message and reports whether it may be acked. Returning an error
// leaves the message unacked, so the bus offers it again after a delay — which is the
// correct answer for a store that is down and, thanks to the ReplacingMergeTree key, a
// harmless one for a store that already took it.
//
// A message that does not DECODE is acked, not retried: it is not going to decode on
// the next attempt either, and holding the durable behind it would stop every
// well-formed fact on the same table. It is logged rather than swallowed.
func (s *drain) land(ctx context.Context, w writer, sm *pubsub.StreamMessage) error {
	m, err := decodeMessage(sm.Data)
	switch {
	case errors.Is(err, errNotAFact):
		// The other vocabulary on this plane (EventSignalKey, bus.go) — an
		// EventEnvelope the subscriber fan-out published onto a subject this writer
		// happens to drain. Nothing was lost: it is not addressed to this consumer, so
		// it is acked and NOT counted. Debug, because on a busy plane it is the
		// steady state and not an event.
		s.log.Debug("event sink: not a fact — acked and left to its own consumer",
			"subject", sm.Subject)
		return nil
	case err != nil:
		s.log.Error("event sink: undecodable message — acked and dropped, FACT LOST",
			"subject", sm.Subject, "lost", lostUndecodable.Add(1), "err", err)
		return nil
	}
	err = fmt.Errorf("warehouse not ready")
	if warehouseReady() {
		if err = w.write(ctx, m); err == nil {
			return nil
		}
		s.log.Warn("event sink: insert failed — will redeliver",
			"table", w.table.name, "id", m.ID, "err", err)
	}
	if w.keep {
		sleep(ctx, keepRetry) // a nak redelivers at once; a kept fact waits its turn instead
	}
	return err
}

// exhausted records one fact the bus has given up redelivering. The advisory payload
// carries the stream sequence of the abandoned message, so it is logged VERBATIM: that
// sequence is the only handle an operator has left on a fact this process will never
// see again.
func (s *drain) exhausted(m *pubsub.Message) {
	s.log.Error("event sink: fact abandoned after maxDeliver attempts — ACKNOWLEDGED DATA LOST",
		"lost", lostExhausted.Add(1), "advisory", string(m.Data))
}

func (s *drain) setClient(cl *pubsub.Client) {
	s.mu.Lock()
	s.client = cl
	s.mu.Unlock()
}

// sleep waits for d, aborting early if ctx is canceled.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// tableNames is the DISTINCT set of tables this sink writes, in writer order. It is a
// set and not one name per writer, because five writers share one table and a boot log
// that repeated it five times would read like five tables.
func tableNames() []string {
	seen := make(map[string]bool, len(writers))
	out := make([]string, 0, len(writers))
	for _, w := range writers {
		if seen[w.table.name] {
			continue
		}
		seen[w.table.name] = true
		out = append(out, w.table.name)
	}
	return out
}
