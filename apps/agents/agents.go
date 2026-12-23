package agents

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"hanzo.ai/cloud/internal/aimodel"
	"hanzo.ai/cloud/sdk/dialect"
	"hanzo.ai/cloud/sdk/env"
	"hanzo.ai/cloud/sdk/geo"
	"hanzo.ai/cloud/sdk/text"

	luxlog "lux.network/log"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"hanzo.ai/account"
	"hanzo.ai/backoff"
	"hanzo.ai/cloud/apps/tools"
	"hanzo.ai/cloud/client"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/audit"
	"hanzo.ai/cloud/sdk/infer"
	"hanzo.ai/cloud/sdk/meter"
	"hanzo.ai/cloud/sdk/mint"
	"hanzo.ai/cloud/sdk/principal"
	"hanzo.ai/cloud/sdk/spec"
	iamschema "hanzo.ai/iam/pkg/schema"
	"zap-proto.io/zip"
)

// agentTracer emits the per-run/per-step agent spans (shipped over ZAP to
// o11y). A run is one root span; each step nests an LLM GenAI client span.
//
// IT IS A FUNCTION, AND IT HAS TO BE. As a package-level `var` it called
// otel.Tracer at INIT — before serve.go installs the process-global provider —
// and pinned a tracer from the provider that existed beforehand. Every
// agent.run, agent.step and agent.tool span was then recorded by a tracer whose
// provider never became the real one, so they were built and went nowhere:
// event.span carried 700+ `chat {model}` spans and, over the same days, ZERO
// beginning with `agent`. Resolving per call always yields the CURRENT global
// provider, so no ordering between package init and telemetry install can
// silence this again.
//
// The ai module hit the same thing and fixed it by capturing the tracer
// immediately AFTER installing the provider (object/telemetry.go
// captureGenAITracer, via AdoptHostTracerProvider). That works and needs a
// caller to remember the order; this needs nothing.
func agentTracer() trace.Tracer { return otel.Tracer("hanzo.ai/cloud/agents") }

// nameRE constrains an agent's org-unique name at the create boundary — the one
// place a name is written. Path addressing (Store.Resolve, parameterized) accepts
// the name OR the `agent_...` id, so it needs no separate path validation.
var nameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

const (
	maxInstructions = 32 * 1024 // system prompt cap
	maxInput        = 128 * 1024
	// maxRef bounds the free-text bot-lifecycle references (compute machine id,
	// service-account id). They are opaque identifiers, not documents — a
	// generous 256 keeps a client from bloating the per-org SQLite with a
	// multi-megabyte "id".
	maxRef = 256
	// maxAvatarSource bounds the page an avatar image is described on, and
	// maxAvatarLicence the licence's short name: a link and a few words.
	maxAvatarSource  = 2048
	maxAvatarLicence = 128

	// agentFeeEnvPrefix is the operator knob for an optional flat per-run
	// surcharge. Inference is already metered per-token by MeteredAIClient
	// (sdk/metered_ai.go) and runtime per-hour by apps/agents/meter.go, so the
	// flat per-run surcharge defaults to 0 (cloud.FeeCents(..., 0)) rather than
	// cloud.DefaultResourceFeeCents ($1.00), which double-billed every agent run
	// on top of token metering. Operators can still set CLOUD_AGENT_FEE_CENTS to
	// enable a flat per-run surcharge.
	//
	// The knob's name is client.AgentFeeEnv because the payment rail prices the
	// same fee from it (client.AgentRun, apps/x402 metered.go).
	agentFeeEnvPrefix = client.AgentFeeEnv
	// meterKind is the commerce "provider"/attribution label for agent spend —
	// the task's product:"agent". One value so every agent run (HTTP or
	// scheduled) is attributed identically.
	meterKind = "agent"
	// schedulerActor is the Actor recorded on a scheduled run that has no IAM
	// service account bound. Real service-account identity (the keystone) rides
	// in Agent.ServiceAccountID when present.
	schedulerActor = "scheduler"
	// maxLongRunningPerOrg caps an org's scheduler footprint: how many scheduled
	// long-running agents it may create. Each scheduled agent adds recurring
	// gate+run+debit load to the shared store, so a per-org bound stops one
	// tenant from self-amplifying the once-a-minute scan. Sized for a multi-venture
	// studio (1,133+ roles across 7 functions) and overridable by ops via
	// CLOUD_AGENT_MAX_LONG_RUNNING.
	maxLongRunningPerOrg = 1200
	longRunningCapEnv    = "CLOUD_AGENT_MAX_LONG_RUNNING"
)

// state is agents' own data; the shared deps (logger, brand, KMS) live in the
// embedded cloud.Base, reached as s.Log etc. bill is KEPT here on purpose: it is
// the "agent"-provider meter (the commerce attribution + spend-cap scope key),
// deliberately distinct from the subsystem's own Base.Bill, so it is NOT lifted.
type state struct {
	// stores is the per-org agents database set: one SQLite file per org under
	// {DataDir}/orgs/{slug}/agents.db, opened on first touch and cached. It
	// replaced a single fleet-wide agents.db whose one connection every org's
	// every event append queued behind. Reached ONLY through storeFor — see
	// tenancy.go for why that is the whole isolation argument.
	stores *cloud.OrgStore[*Store]
	ai     infer.Client
	// failoverModel is the reliable model a run falls over to when the agent's own
	// model stays throttled (429/overloaded) after bounded retries
	// (deps.AIFallbackModel, defaulting to aimodel.FallbackModel). It makes an
	// autonomous bot reply
	// still land when the throttled default flash model is overloaded. Empty
	// disables failover (retry-only). Only the run path reads it — interactive
	// chat is untouched.
	failoverModel string
	// bill is the shared per-org gate+meter (reuses deps.Metering, the ONE
	// commerce client — the same object ml/provisioning use). A nil meter
	// makes Authorize allow and Record a no-op, so an unconstructed deployment runs
	// agents without billing rather than failing closed on a missing ledger.
	bill *cloud.Meter
	// sched is the long-running-agent scheduler; nil until started, stopped on
	// Shutdown. It shares the Service so it runs agents through the SAME runAgent path.
	sched       *scheduler
	activeSched atomic.Pointer[scheduler]

	// stopSweep ends the periodic pass that reaps finished sessions and bills the
	// runtime of the ones still open (reap.go). Separate from the scheduler's
	// cancel because the two answer different questions: the scheduler needs
	// inference to have anything to run, while a session accrues wall-clock — and
	// leaks when its client dies — whether or not this deployment can serve a
	// completion.
	stopSweep func()
	// bus is the in-process fan-out behind the live session/event stream (SSE +
	// ZAP). Set in Mount; nil-safe (a direct-construct unit test skips fan-out).
	bus *bus
	// tasks is the client to the hanzoai/tasks durable-execution engine that control
	// commands forward to for task-backed sessions. Defaults to the disabled
	// controller (record-only) until a live tasks client is wired in Mount.
	tasks TaskController
	// audit records the one reach past a person into their conversation: a
	// SuperAdmin reading it (talk.go overheard). Nil records nothing.
	audit *audit.Recorder
	// prog estimates how far along a live run is, from its own transcript, so a
	// board can show a bar and a human can tell a run that is nearly done from one
	// that is stuck (progress.go). Nil-safe throughout: a state built directly by
	// a unit test, or a deployment with no AI plane, leaves every run reading
	// "unknown", which is the honest answer rather than a fabricated zero.
	prog *estimator
	// svc is the service this state belongs to, for the paths that publish or log
	// from below an op — the budget refuses from inside a run.
	svc *cloud.Service[state]
	// bgCtx / bgCancel / bgWG bound and drain async POST /v1/agent/:ref/run
	// executions cleanly on Shutdown so background writes never race store close.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

var mounted *cloud.Service[state]

// Ready reports whether the session store is in THIS process, so a caller can
// tell "no sessions" from "ask the process that owns them" before it reads a
// count as a fact. It is the same question apps/projects.Ready answers for the
// site catalog, and it exists here for the same reason: agents ships as its own
// binary, so the honest answer for an in-process caller is usually "no".
func Ready() bool { return mounted != nil }

// ---- HTTP response shapes (the published contract) ----

type agentView struct {
	// ID is the agent's stable handle, minted here as "agent_" + 32 hex characters
	// of crypto/rand. A caller cannot choose it, and it never changes — unlike Name,
	// which is the other way to address the same agent.
	ID string `json:"id"`
	// Name is the agent's org-unique handle, matching
	// ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$. It addresses the agent everywhere ID does,
	// it is what a run row records, and it is the suffix of the `agent_<name>` tool
	// other agents call this one by. Set once at create; no update route moves it,
	// because moving it would orphan that history.
	Name string `json:"name"`
	// Model is the Zen model this agent runs on, and it is always OUR name for it:
	// writes normalize through aimodel.ZenModel and the read normalizes again, so an
	// upstream family name never leaves here even from a row written before that
	// rule existed. A create that named none took the deployment's configured
	// default, so this is where a caller learns which model it actually got.
	Model string `json:"model"`
	// Description is the one line another agent reads when deciding whether to call
	// this one: the tool catalogue publishes it as the description of `agent_<name>`,
	// falling back to "agent <name>" when it is empty. It is not part of the prompt —
	// Instructions is — so writing the behaviour here reaches the caller and not the
	// model.
	Description string `json:"description,omitempty"`
	// Tools are the tool names this agent may call, and the list IS the authority:
	// an agent that declares none gets none. The single entry "*" means whatever the
	// fleet's MCP server serves at the moment of the run, resolved per run rather
	// than frozen here, which is how the default assistant reaches subsystems that
	// shipped after it was defined. Empty array, never null.
	Tools []string `json:"tools"`
	// Status is the agent's readiness: "ready", or "retired" for a built-in whose
	// member has left Hanzo's team. A retired agent is left out of the list and
	// still answers a get by its handle. Server-set; no route accepts it.
	Status string `json:"status"`
	// ExecutionMode is one-shot or long-running, and it decides who may start this
	// agent. one-shot runs only when something POSTs to it; long-running is
	// additionally invoked by the scheduler on Schedule, once a minute against the
	// cron. An org's long-running agents are capped, so a switch INTO it can be
	// refused with 409.
	ExecutionMode string `json:"executionMode"`
	// Schedule is the 5-field cron the scheduler fires a long-running agent on,
	// evaluated once a minute. Required for long-running and DROPPED for one-shot —
	// a one-shot agent's schedule is not stored, so absence here is the mode's
	// answer rather than a value nobody set.
	Schedule string `json:"schedule,omitempty"`
	// ComputeRef is the visor machine this bot is bound to, opaque here: this
	// package stores and echoes it, and the binding's lifecycle belongs elsewhere.
	// Empty means unbound, which is what every one-shot agent is.
	ComputeRef string `json:"computeRef,omitempty"`
	// ServiceAccountID is the IAM agent service account (<org>-<agent>) a scheduled
	// run is billed AS. It is what makes an autonomous run attributable to a
	// principal rather than only to the org; empty means the org itself wears the
	// spend.
	ServiceAccountID string `json:"serviceAccountId,omitempty"`
	// Avatar is an image the agent is drawn as — a link to one, or the bytes
	// inline as a data URL, up to 96 KiB. Emoji is the one glyph a caller picked
	// when they had no image. At most one is ever set; neither means the agent is
	// drawn as its initial, the same way a person with no photo is. Both are
	// iam/pkg/schema's Mark, so a face means the same thing on an agent as it
	// does on a person or an org.
	// Avatar is the agent's picture: an image URL, or the image itself inline as a
	// data URL up to 96 KiB. Empty when the agent has no image.
	Avatar string `json:"avatar,omitempty"`
	// Emoji is the single glyph a caller picked when they had no image. At most one
	// of avatar and emoji is ever set; neither means the agent is drawn as its
	// initial, the same way a person with no photo is.
	Emoji string `json:"emoji,omitempty"`
	// AvatarSource is the page the avatar image is described on, where its author
	// and licence can be read (a Wikimedia Commons file page, say). Present only
	// with an avatar image.
	AvatarSource string `json:"avatar_source,omitempty"`
	// AvatarLicence is the short name of the licence the avatar image is used
	// under ("Public domain", "CC0"). Present only with an avatar image.
	AvatarLicence string `json:"avatar_licence,omitempty"`
	// Runs is how many executions the org has recorded against this agent, counted
	// at read time. The list and update reads count the WHOLE history; the detail
	// read reports the size of the RecentRuns page it carries, which stops at 20 —
	// so a detail row saying 20 means "at least 20", not "exactly 20".
	Runs int `json:"runs"`
	// CreatedAt is when the agent was defined, RFC 3339 in UTC to the second.
	CreatedAt string `json:"createdAt"`
	// UpdatedAt is the last time any field above was written, same format. It moves
	// on an update to the DEFINITION and never on a run, so a busy agent nobody has
	// edited keeps an old one.
	UpdatedAt string `json:"updatedAt"`

	// CapMicroUSD is the total this agent may spend within one Period, as an
	// integer number of micro-USD (1,000,000 = $1). It is required at creation: a
	// cap of zero would mean no limit and no per-agent spend record at all.
	CapMicroUSD int64 `json:"cap_micro_usd"`
	// MaxTaskMicroUSD is the ceiling for a single run, in micro-USD. A session
	// cannot exceed it even when the period cap still has room, so one runaway
	// task cannot consume a month.
	MaxTaskMicroUSD int64 `json:"max_task_micro_usd"`
	// Period is the window the cap resets on: day, week or month.
	Period string `json:"period,omitempty"`
	// ConsumedMicroUSD is what has been spent in the current period, in micro-USD.
	// It is settled from what the gateway reported, not from the quote.
	ConsumedMicroUSD int64 `json:"consumed_micro_usd"`
	// Parent is the agent that spawned this one; absent for an agent a person
	// defined.
	Parent string `json:"parent,omitempty"`
	// Lineage is every agent above this one, nearest first — the parent, its
	// parent, and so on to the agent a person defined. All of them are in this
	// org, so the principal this agent answers to is theirs.
	Lineage []string `json:"lineage,omitempty"`
	// IsPrimary is true for the org's single Primary Bot (at most one per org,
	// default "hanzo") that directs subordinate bots and multi-layer Bot Groups.
	IsPrimary bool `json:"isPrimary,omitempty"`
	// GroupID names the Bot Group ("grp_...") this bot belongs to when assigned to
	// a group; empty when unassigned.
	GroupID string `json:"groupId,omitempty"`
	// Layer is the bot's tier in the coordination hierarchy: 0 for the Primary Bot,
	// 1 for top-level group leads, and 2+ for nested worker and consensus bots.
	Layer int `json:"layer"`
}

// agentDetail is one agent plus what only the detail read carries: the system
// prompt and its most recent runs. agentView is EMBEDDED (promoted inline on the
// wire) rather than spelled out again, because it is the shared list projection
// and a second copy of its 12 fields is a second thing to forget to update.
//
// zip's schema walk takes only EXPORTED fields, and an embedded field of an
// unexported type is not one, so the published response schema for this shape
// currently lists `instructions` and `recentRuns` alone. That is a zip gap (the
// same one that leaves the shipped PATCH /v1/agent/targets/{id} body schema
// holding only `id`), not a wire difference — encoding/json promotes the inner
// fields exactly as it always has. It is fixed once, in zip's structSchema, for
// every embedded shape in the fleet; flattening it here would trade one
// incomplete schema for a field that silently stops being sent.
type agentDetail struct {
	agentView
	// Instructions is the agent's system prompt, verbatim, up to 32 KiB. It is the
	// one field the list read withholds, because it is the agent's whole behaviour
	// and a page of them would be a page of prompts.
	Instructions string `json:"instructions"`
	// RecentRuns is the agent's 20 most recent executions, newest first. It is a
	// window on the history, not the history: the count beside it is `runs`.
	RecentRuns []agentRunView `json:"recentRuns"`
}

type agentRunView struct {
	// ID is the run's handle, minted as "run_" + 32 hex characters. It is the key
	// the metering ledger records this run's per-round token spend under, so it is
	// how a bill and a run are joined.
	ID string `json:"id"`
	// Status is the run's state: "running" while an async run is still executing,
	// "ok" when the model answered, or "error" when it failed.
	Status string `json:"status"`
	// Model is the model that actually SERVED this run, which is not always the one
	// the agent is defined on — a failover records what answered. Normalized to our
	// name on the way out; the stored row is left exactly as it happened, because a
	// run is a record and rewriting it would be worse than the name it carries.
	Model string `json:"model"`
	// Input is the text the run was given, verbatim.
	Input string `json:"input"`
	// Output is what the model produced. Empty on an error run, and empty is also a
	// legitimate answer from a run that succeeded with nothing to say — Status is
	// what separates those.
	Output string `json:"output,omitempty"`
	// Error is why an "ok"-less run failed, as the failing call reported it. Empty
	// on every successful run.
	Error string `json:"error,omitempty"`
	// DurationMs is wall-clock milliseconds around the completion, including a
	// failover's retries. It is time SPENT, not time billed.
	DurationMs int64 `json:"durationMs"`
	// CreatedAt is when the run finished, RFC 3339 in UTC to the second — the
	// duration above already says how long it had been going.
	CreatedAt string `json:"createdAt"`

	// What an operator needs to answer "what ran, for whom, and what did it do" —
	// and, through traceId, to leave this record for the waterfall of the very
	// same run rather than a search that hopefully lands near it.
	//
	// Agent is on the row because the org-wide feed lists runs across agents, and
	// a run that cannot name its agent is an orphan in exactly the view built to
	// make sense of many of them. Every field but MicroUSD is omitempty: a run recorded
	// before these columns existed reports absence rather than a zero it never measured.
	Agent string `json:"agent,omitempty"`
	// Actor is the "org/sub" identity the run was executed and billed AS. Empty
	// means there was no PERSON — a schedule or a service token — which is a
	// different fact from "we do not know", and the difference is what an audit
	// asks about.
	Actor string `json:"actor,omitempty"`
	// TraceID is the trace this run IS, so the record and its spans are one thing to
	// move between: it opens the waterfall for THIS run rather than a search that
	// lands near it. Empty when the process had no tracer, never a fabricated id.
	TraceID string `json:"traceId,omitempty"`
	// PromptTokens is what the gateway reported for the run's FINAL completion, and
	// only that one — a tool loop's earlier rounds are the metering ledger's account,
	// joined by this run's id. Reading it as the run's total spend undercounts a
	// loop.
	PromptTokens int `json:"promptTokens,omitempty"`
	// CompletionTokens is the same measurement for what the model produced, on the
	// same final completion. It is a count of TOKENS, not of turns and not of money.
	CompletionTokens int `json:"completionTokens,omitempty"`
	// ToolCalls is how many tool dispatches the run made — a count of ACTIONS, which
	// is a different measurement from the token counts above and from the turns a
	// build reports. Zero is a run that answered straight from the model.
	ToolCalls int `json:"toolCalls,omitempty"`
	// MicroUSD is what the run spent, integer micro-USD: 0 for a run that cost nothing.
	MicroUSD int64 `json:"micro_usd"`
}

// ---- overview shapes (console Agents dashboard: metrics + activity) ----
//
// These mirror the console's normalizers EXACTLY (console src/lib/api/agents.ts:
// normalizeMetrics reads {series:[{key,points:[{t,v}]}], resource:{...}};
// normalizeActivity reads {activity:[{id,kind,agent,message,at}]}). Every number
// is derived from real agent_runs rows — never a fabricated trend. A metric this
// store cannot source (CPU/mem/storage/cost metering) is emitted as JSON null so
// the shape is honest and the UI renders "—".

type seriesPoint struct {
	T string `json:"t"` // bucket start, RFC3339 UTC
	V int    `json:"v"` // real invocation count in the bucket
}

type seriesLine struct {
	Key string `json:"key"` // agent name
	// Points is one bucket per interval across the whole window, in time order and
	// never sparse: a bucket with no runs is present with v 0, so two lines drawn
	// from two agents share an x-axis without the client aligning anything. The
	// window decides the count — 24 hourly for 24H, 7 daily, 30 daily.
	Points []seriesPoint `json:"points"`
}

// resourceUsage is the Resource Usage panel rollup. This store holds agent
// definitions and run I/O only — it does NOT meter CPU/memory/storage/cost — so
// every field is nil, marshalling to explicit JSON null (honest "no data", not 0).
type resourceUsage struct {
	// CPUVcpuHours would be vCPU-hours over the window. Always null: this store
	// holds agent definitions and run I/O, and nothing here meters a CPU. Null is
	// the honest answer and 0 would be a claim.
	CPUVcpuHours *float64 `json:"cpuVcpuHours"`
	// MemGbHours would be gigabyte-hours of memory. Always null, same reason.
	MemGbHours *float64 `json:"memGbHours"`
	// StorageIoBytes would be bytes moved to and from storage. Always null, same
	// reason.
	StorageIoBytes *float64 `json:"storageIoBytes"`
	// CostCents would be the window's spend in cents. Always null here — the money
	// a run costs is the metering ledger's, joined by the run id, and repeating it
	// from this side would be a second number that could disagree with the bill.
	CostCents *float64 `json:"costCents"`
}

type metricsView struct {
	Range  string       `json:"range"`  // echoes the requested window (24H|7D|30D)
	Series []seriesLine `json:"series"` // per-agent invocation histogram (real)
	// Resource is the Resource Usage panel's rollup, and every field of it is
	// currently null — see resourceUsage. It is present rather than omitted so a
	// panel renders "—" instead of guessing.
	Resource resourceUsage `json:"resource"`
}

type activityView struct {
	// ID identifies the event, and its shape says which kind it is: a run event
	// carries the run's own id, while an agent event is the agent id suffixed
	// ":created" or ":updated". Unique within a feed, and not an address — there is
	// nothing to fetch it by.
	ID    string `json:"id"`
	Kind  string `json:"kind"`  // invoked|failed|created|updated (from real events)
	Agent string `json:"agent"` // agent name
	// Message is the line to render, already bounded: "Invoked <model>" for a run
	// that worked, the run's own error truncated to 200 characters for one that did
	// not (or "Run failed" when it said nothing), and a fixed phrase for the two
	// agent events. Nothing here is invented — every event is a row that exists.
	Message string `json:"message,omitempty"`
	At      string `json:"at"` // RFC3339 UTC
}

// toView projects a stored agent onto the wire. Model goes out through
// aimodel.ZenModel: writes already normalize, so in steady state this changes
// nothing — it is the backstop that keeps a row written before the normalization
// existed (or restored from an old backup) from publishing an upstream name.
func toView(a Agent, runs int) agentView {
	return agentView{
		ID: a.ID, Name: a.Name, Model: aimodel.ZenModel(a.Model), Description: a.Description,
		Tools: nonNil(a.Tools), Status: a.Status,
		ExecutionMode: a.ExecutionMode, Schedule: a.Schedule,
		ComputeRef: a.ComputeRef, ServiceAccountID: a.ServiceAccountID,
		Avatar: a.Avatar, Emoji: a.Emoji,
		AvatarSource: a.AvatarSource, AvatarLicence: a.AvatarLicence,
		Runs:      runs,
		CreatedAt: text.Unix(a.CreatedAt), UpdatedAt: text.Unix(a.UpdatedAt),
		CapMicroUSD: a.CapMicroUSD, MaxTaskMicroUSD: a.MaxTaskMicroUSD, Period: a.Period,
		ConsumedMicroUSD: a.ConsumedMicroUSD,
		Parent:           a.Parent, Lineage: a.Lineage,
		IsPrimary: a.IsPrimary, GroupID: a.GroupID, Layer: a.Layer,
	}
}

// toRunView projects one execution onto the wire. Run history is customer-visible
// too, and a run recorded before the migration carries the model it actually ran
// on — so it is guarded the same way the agent is.
func toRunView(r Run) agentRunView {
	return agentRunView{
		ID: r.ID, Status: r.Status, Model: aimodel.ZenModel(r.Model), Input: r.Input, Output: r.Output,
		Error: r.Error, DurationMs: r.DurationMs, CreatedAt: text.Unix(r.CreatedAt),
		Agent: r.AgentName, Actor: r.Actor, TraceID: r.TraceID,
		PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens, ToolCalls: r.ToolCalls,
		MicroUSD: r.MicroUSD,
	}
}

func nonNil(xs []string) []string {
	if xs == nil {
		return []string{}
	}
	return xs
}

// Mount wires the agents surface onto app per HIP-0106.
func Use(app cloud.Router, deps cloud.Deps) error {
	if app == nil {
		return fmt.Errorf("agents.Use:  nil app")
	}
	log := luxlog.Default()
	if log == nil {
		return fmt.Errorf("agents.Use:  nil luxlog.Default()")
	}
	log = log.New("subsystem", "agents")

	// The tool-using conversation surface, folded in from what used to be a second
	// app called `agent`. One concept does not get two plugins, and two apps whose
	// names differ by an `s` are a reader's problem forever.
	if err := mountConversation(app, deps); err != nil {
		return err
	}
	if cloud.DataDir() == "" {
		return fmt.Errorf("agents.Use:  empty DataDir")
	}
	// The typed-op registry lives on the App: it is what makes each op a document
	// operation, an MCP tool, a CLI command and an SDK method rather than only a
	// route. A Router that cannot reach it must fail the mount rather than serve
	// routes no projection knows about.
	if app == nil {
		return fmt.Errorf("agents.Use:  router carries no typed-op registry")
	}
	// deps.AI may be nil when no gateway is configured; run() degrades honestly.
	// agents is a "complex" mount (package-global `mounted`, a background scheduler,
	// a shutdown teardown), so it builds the Service value directly.
	b := cloud.NewBase(deps, "agents")
	bgCtx, bgCancel := context.WithCancel(context.Background())
	s := &cloud.Service[state]{
		Base: b,
		State: state{
			ai:            deps.AI,
			failoverModel: aimodel.FallbackModel,
			bill:          cloud.NewMeter(deps, meterKind),
			bus:           newBus(),
			// TASKS PLUG-IN POINT: durable execution rides hanzoai/tasks, not a
			// bespoke engine. Default is record-only; wiring client.Dial(TASKS_URL)
			// from github.com/hanzoai/tasks/pkg/sdk/client here makes control forward
			// to the engine's Signal/Cancel API (see sessions_tasks.go).
			tasks:    disabledTaskController{},
			prog:     newEstimator(deps.AI),
			audit:    deps.Audit,
			bgCtx:    bgCtx,
			bgCancel: bgCancel,
		},
	}
	s.State.stores = cloud.NewOrgStore[*Store](b, "agents", s.State.openStore)
	// Split a pre-existing fleet-wide agents database into per-org files BEFORE a
	// route exists to read them, and fail the mount if it cannot be done: an empty
	// registry served over live rows is the one outcome worse than not booting.
	if err := fanOutLegacy(context.Background(), cloud.DataDir(), &s.State); err != nil {
		_ = s.State.stores.CloseAll()
		return fmt.Errorf("agents.Use:  %w", err)
	}
	mounted = s
	// This pod answers the others about the runs it executes (runs.go).
	running.attach(s.Coord)
	s.State.bus.link(s.Coord)
	// The login-manager teardown, for the link process that has no session store
	// in it — two endpoints onto the ONE StopSessions (sessions_rpc.go).
	exposeSessions()
	exposeRunOnBehalf()
	exposeTurns()
	exposeRoster()
	exposeLineage()

	s.State.svc = s
	o := agentOps{s: s}
	agent := app.Group("/v1/agent")
	// Bridge FIRST, and at the entry point this SUBSYSTEM is, not on one node inside
	// it: a typed op receives only a context, so the validated org reaches it by being
	// parked there — never as an In field, which is caller-supplied and would be a
	// cross-tenant read the caller asserted for itself.
	//
	// IT IS INSTALLED ON THE ROUTER, NOT ON THE /v1/agent GROUP, because this
	// surface is not composed under that group. A group's middleware wraps the
	// routes in its OWN subtree, and three quarters of this surface is registered
	// somewhere else: the collection root and the two sub-planes go on the Router by
	// absolute path (app.Get("/v1/agent"), mountSessions(s, app),
	// mountTargets(s, app)) and only /metrics, /activity and the :ref leaves are
	// composed beneath g. So a Bridge on g parked no org for /v1/agent/targets or
	// /v1/agent/sessions, and every op there answered 403 "X-Org-Id required" to a
	// request that carried one. Serve installs one app-wide, which is why serving
	// was unaffected and only the tests — which Mount onto a bare app — could see
	// it; a gate whose absence just one route away is invisible in production is the
	// cloud.Bridge parks the validated org on the context a typed op receives; it
	// is the composer's install — once at the root of every program — so this
	// package does not install its own.
	agent.Get("", o.list)
	agent.Post("", o.create, zip.WithStatus(http.StatusCreated))
	agent.Get("/:ref/spend", o.spend)
	g := app.Group("/v1/agent")
	// The static org-wide surfaces are listed before the :ref wildcard for reading
	// order, not for matching: the router resolves by SPECIFICITY, so a literal
	// beats a param whatever order they register in ("metrics" is never captured as
	// a ref). Registration order decides nothing here — it only decides which
	// handler silently wins when two patterns are byte-identical, which is a
	// collision, not a precedence.
	g.Get("/metrics", o.metrics)
	g.Get("/activity", o.activity)
	g.Get("/runs", o.orgRuns)
	g.Get("/runs/:id", o.getOrgRun)
	g.Get("/roster/templates", o.rosterTemplates)
	g.Post("/roster", o.applyRoster)
	g.Post("/briefs", o.submitBrief)
	g.Get("/briefs", o.listBriefs)
	g.Get("/briefs/:id", o.getBrief)
	g.Post("/briefs/:id/rerun", o.rerunBrief)
	g.Post("/proposals/review", o.reviewRoleGaps)
	g.Get("/proposals", o.listProposals)
	g.Post("/proposals/:id/decide", o.decideProposal)
	g.Post("/bootstrap", o.bootstrap)
	g.Get("/groups", o.listGroups)
	g.Post("/groups", o.createGroup, zip.WithStatus(http.StatusCreated))
	g.Get("/groups/:ref", o.getGroup)
	g.Patch("/groups/:ref", o.updateGroup)
	g.Delete("/groups/:ref", o.deleteGroup)
	g.Post("/groups/:ref/run", o.runGroup)
	// Live agent-session control plane: /v1/agent/sessions[/...].
	mountSessions(s, app)
	// Agent targets: /v1/agent/targets[/...] — the #48 dispatch destinations a
	// session runs on.
	mountTargets(s, app)
	// The A2A server (a2a.go): untyped for the run's reason, and then some — its
	// body is a JSON-RPC envelope whatever the outcome.
	g.Raw(http.MethodPost, "/a2a", cloud.Handle(s, a2a))
	g.Get("/:ref", o.get)
	g.Patch("/:ref", o.update)
	g.Delete("/:ref", o.del)
	// UNTYPED, and it has to be: a run answers 502 with the RECORDED RUN as its
	// body (the execution happened and its error is the product), and a balance
	// denial answers the fleet-wide 402/503 contract through cloud.DenyResource
	// ({"error":{"code","message"}}). zip's error type carries {status,code,error}
	// and nothing else, so a typed op would silently reshape both. It is the
	// conditional-BODY twin of the conditional-status class — see LLM.md.
	g.Raw(http.MethodPost, "/:ref/run", cloud.Handle(s, run))
	g.Get("/:ref/runs", o.runs)
	g.Get("/:ref/runs/:id", o.getRun)

	// Long-running scheduler: invokes each long-running agent's run on its cron
	// cadence through the SAME runAgent path as the HTTP handler (one run path,
	// one gate, one meter). Only started when inference is wired — with no AI a
	// scheduled run could never execute, so there is nothing to schedule.
	if s.State.ai != nil {
		s.State.sched = newScheduler(s, log)
		s.State.sched.start()
	}

	// The periodic pass: reap the sessions nobody is driving any more, then bill
	// the runtime of the ones still open (reap.go). Record reaches the ledger
	// wherever it lives; a deployment that runs no commerce answers ErrNoPeer and
	// the debit is a no-op. The reap half is not money at all and runs regardless.
	s.State.stopSweep = startSweep(s)

	// Register agents into the unified tool plane (SourceAgent): an agent is callable
	// as a tool via RunOnBehalf, activation-gated by the plane.
	tools.Register(agentToolProvider{})

	// Close the deploy client clients/projects left open: a site going live becomes
	// the last turn of the session that built it, so the story a visitor reads
	// ends where the product starts (provenance.go).
	mountProvenance(s)

	log.Info("agents mounted", "ai", s.State.ai != nil,
		"scheduler", s.State.sched != nil, "brand", cloud.Brand())
	return nil
}

// ---- handlers ----

// agentOps binds the service to the typed agent ops. A TypedHandler is
// func(context.Context, *In) (*Out, error) — no parameter for the service — so it
// arrives as a RECEIVER and every op is a method value (o.list), which is also
// the only bound form cmd/zipdoc can lift prose from.
type agentOps struct{ s *cloud.Service[state] }

// agentRef addresses one agent. The ref is the path segment, and the URL is the
// addressing authority, so it binds from there whatever a body says.
type agentRef struct {
	// Ref is the agent's public id (the agent_… handle create and list return) or
	// its org-unique name, from the path. Either resolves the same agent.
	Ref string `json:"ref"`
}

// agentList is every agent defined in the caller's org.
type agentList struct {
	// Agents is the org's agents, each carrying its recorded run count.
	Agents []agentView `json:"agents"`
}

// runsQuery addresses one agent's run history.
type runsQuery struct {
	// Ref is the agent's public id or its org-unique name, from the path.
	Ref string `json:"ref"`
	// Limit caps how many runs come back, newest first. Absent, zero or out of
	// range (1..200) reads as 50.
	Limit int `json:"limit"`
}

// runList is a page of one agent's recorded executions.
type runList struct {
	// Runs is the agent's executions, newest first.
	Runs []agentRunView `json:"runs"`
}

// orgRunsQuery pages the org's runs across every agent.
type orgRunsQuery struct {
	// Limit caps how many runs come back, newest first. Absent, zero or out of
	// range (1..200) reads as 50.
	Limit int `json:"limit"`
	// Status keeps only runs with this state ("running", "ok", or "error"). Empty keeps
	// all. It is the filter an operator reaches for first — "show me what broke"
	// — and answering it here rather than by paging the whole history client-side
	// is the difference between a usable feed and a download.
	Status string `json:"status"`
}

// runRef addresses one recorded agent run by id.
type runRef struct {
	// ID is the run's handle ("run_..."), from the path.
	ID string `json:"id"`
}

// agentRunRef addresses one recorded run belonging to a specific agent.
type agentRunRef struct {
	// Ref is the agent's public id or its org-unique name, from the path.
	Ref string `json:"ref"`
	// ID is the run's handle ("run_..."), from the path.
	ID string `json:"id"`
}

// metricsQuery selects the dashboard window.
type metricsQuery struct {
	// Range is the window to bucket: 24H, 7D or 30D. Anything else reads as 30D.
	Range string `json:"range"`
}

// activityFeed is the org-wide recent-activity feed.
type activityFeed struct {
	// Activity is the merged run/create/update events, newest first, capped at 50.
	Activity []activityView `json:"activity"`
}

type createAgentIn struct {
	// Name is the agent's org-unique handle and the only required field. It must
	// match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$, and a name already taken in this org
	// is a 409 rather than an overwrite. It is permanent: no update route moves it.
	Name string `json:"name"`
	// Model names the model to run on. Omit it to take the deployment's configured
	// default; name one and it is checked against the gateway's served catalogue
	// here, so a model this deployment cannot serve is refused now rather than at
	// the first run. Stored under our own name for it, whatever spelling arrives.
	Model string `json:"model"`
	// Instructions is the system prompt, up to 32 KiB, stored verbatim. This is what
	// the model reads; Description is what other CALLERS read.
	Instructions string `json:"instructions"`
	// Description is the one line published as the description of the `agent_<name>`
	// tool, which is how another agent decides whether to call this one. Optional,
	// and worth writing for exactly that reason.
	Description string `json:"description"`
	// Tools are the tool names this agent may call. Omitted or empty grants NONE —
	// that default is the agent's authority and is not widened anywhere. The single
	// entry "*" means whatever the fleet's MCP server serves at the time of each run.
	Tools []string `json:"tools"`
	// ExecutionMode is one-shot or long-running. Empty takes one-shot, which runs
	// only when something POSTs to it. long-running additionally requires Schedule,
	// and counts against a per-org cap that answers 409 when it is full.
	ExecutionMode string `json:"executionMode"`
	// Schedule is the 5-field cron a long-running agent fires on, parsed here so a
	// bad expression is a 400 and not an agent that silently never runs. Required
	// with long-running; DISCARDED for one-shot rather than stored unused.
	Schedule string `json:"schedule"`
	// ComputeRef optionally binds this bot to a visor machine. Opaque here, bounded
	// at 256 characters, and not resolved — this package stores the reference and
	// the binding's lifecycle belongs elsewhere.
	ComputeRef string `json:"computeRef"`
	// ServiceAccountID optionally names the IAM agent service account (<org>-<agent>)
	// a scheduled run should be billed AS, so an autonomous run is attributable to a
	// principal rather than only to the org. Same 256-character bound, also
	// unresolved here.
	ServiceAccountID string `json:"serviceAccountId"`
	// Avatar and Emoji are how the agent APPEARS. An image wins when both are
	// given — it is the thing somebody made — and both empty leaves the agent
	// drawn as its initial. Validated by iam/pkg/schema, the same rule a person's
	// avatar passes, so the 96 KiB bound and the accepted URL forms are stated
	// once for every subject that has a face.
	Avatar string `json:"avatar"`
	// Emoji is the single glyph shown when there is no image. An image WINS when
	// both are given — it is the thing somebody made — and both empty leaves the
	// agent drawn as its initial.
	Emoji string `json:"emoji"`
	// AvatarSource is the https page the avatar image is described on, up to 2048
	// characters. It belongs to the image: without an avatar it is not stored.
	AvatarSource string `json:"avatar_source"`
	// AvatarLicence is the licence's short name, one line of up to 128 characters
	// ("Public domain"). Like avatar_source, it is not stored without an avatar.
	AvatarLicence string `json:"avatar_licence"`

	// The budget, required. An agent is not creatable without one: a zero cap
	// would mean no limit and no record of its spend, which is what a budget
	// exists to remove. Integer micro-USD; the CLI converts dollars before sending.
	CapMicroUSD int64 `json:"cap_micro_usd"`
	// MaxTaskMicroUSD is the ceiling for a single run, in micro-USD. A session
	// cannot exceed it even when the period cap still has room, so one runaway
	// task cannot consume a month.
	MaxTaskMicroUSD int64 `json:"max_task_micro_usd"`
	// Period is the window the cap resets on: day, week or month.
	Period string `json:"period"`
	// Parent is the agent spawning this one — its id or name, in the caller's
	// org. The new agent answers to the org its parent answers to, and a parent
	// outside the caller's org is not found: an agent is never spawned into a
	// principal its creator does not answer to. Omitted for an agent a person
	// defines. Set once; no update moves it.
	Parent string `json:"parent,omitempty"`
	// IsPrimary promotes this newly created bot to the org's sole Primary Bot
	// (Layer 0), atomically clearing isPrimary on any previous Primary Bot in the
	// org.
	IsPrimary bool `json:"isPrimary,omitempty"`
	// GroupID optionally assigns this bot to an existing Bot Group (by grp_... id
	// or group name) at creation time.
	GroupID string `json:"groupId,omitempty"`
	// Layer sets the bot's coordination tier (0 for Primary Bot, 1+ for subordinate
	// layers).
	Layer int `json:"layer,omitempty"`
}

// maxLineage bounds how deep a spawn chain may go. A lineage is carried whole on
// every agent and every attestation, so an unbounded one is a row that grows by
// one entry per generation for ever.
const maxLineage = 16

// CreateAgent defines an agent in the caller's org: a model, a system prompt
// (instructions) and a set of tool names. The name must be unique in the org and
// match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$. An omitted model takes the
// deployment's configured default; a named one is checked against the gateway's
// served catalog, so a model this deployment never serves is refused here rather
// than failing at run time. A long-running agent must carry a 5-field cron
// schedule (the scheduler would otherwise never fire it) and counts against a
// per-org cap on scheduled agents. An agent spawned by another names it as its
// parent; the parent must be an agent of the caller's org, and the new agent
// carries its whole lineage.
//
// Example: {"name": "helper", "model": "enso-flash", "instructions": "be terse"}
func (o agentOps) create(ctx context.Context, in *createAgentIn) (*agentView, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	body := *in
	name := strings.TrimSpace(body.Name)
	if name == "" {
		return nil, zip.ErrBadRequest("name is required")
	}
	if !nameRE.MatchString(name) {
		return nil, zip.ErrBadRequest("name must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
	}
	// Model resolution: a client-supplied model is validated against the
	// gateway's served catalog (a clean 400 for e.g. claude-sonnet-4-5 that this
	// gateway never serves, instead of a confusing run-time 502). An OMITTED
	// model falls back to the deployment default (a valid catalog model the
	// operator configured) — trusted, not re-validated — so a bot launched
	// without a model still runs. If neither is present the model is required.
	//
	// Then aimodel.ZenModel normalizes: an upstream family name never enters the
	// registry, so it can never be served back out of one. The registry stores
	// exactly what we would show, which keeps the read guard in toView a no-op
	// rather than a lie about what the agent runs on.
	model := strings.TrimSpace(body.Model)
	if model == "" {
		model = aimodel.DefaultModel
	} else if err := validateModel(s, ctx, model); err != nil {
		return nil, err
	}
	model = aimodel.ZenModel(model)
	if len(body.Instructions) > maxInstructions {
		return nil, zip.ErrBadRequest("instructions too large")
	}
	mode, schedule, err := validateLifecycle(body.ExecutionMode, body.Schedule)
	if err != nil {
		return nil, err
	}
	computeRef, err := validateRef("computeRef", body.ComputeRef)
	if err != nil {
		return nil, err
	}
	serviceAccountID, err := validateRef("serviceAccountId", body.ServiceAccountID)
	if err != nil {
		return nil, err
	}
	mark, err := iamschema.MarkOf(body.Avatar, body.Emoji)
	if err != nil {
		return nil, zip.ErrBadRequest(err.Error())
	}
	source, licence, err := provenanceOf(mark.Avatar, body.AvatarSource, body.AvatarLicence)
	if err != nil {
		return nil, err
	}
	if err := validateBudget(body.CapMicroUSD, body.MaxTaskMicroUSD, body.Period); err != nil {
		return nil, err
	}
	// Cap the org's scheduler footprint (Red LOW-1): a tenant cannot create an
	// unbounded number of scheduled agents that each add recurring load to the
	// shared store. Only counts when this create is itself long-running.
	if mode == ModeLongRunning {
		if err := authorizeResident(ctx, s.State.bill, org); err != nil {
			return nil, err
		}
		n, err := sto.CountLongRunning(ctx, org)
		if err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "count: %v", err)
		}
		if n >= longRunningCap() {
			return nil, zip.Errorf(http.StatusConflict,
				"long-running agent limit reached for this org (max %d)", longRunningCap())
		}
	}
	var parent Agent
	if ref := strings.TrimSpace(body.Parent); ref != "" {
		parent, err = sto.Resolve(ctx, org, ref)
		if err == errNotFound {
			return nil, zip.ErrNotFound("parent agent not found in this org")
		}
		if err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "parent: %v", err)
		}
		if len(parent.Lineage) >= maxLineage {
			return nil, zip.Errorf(http.StatusConflict, "a spawn chain is at most %d agents deep", maxLineage)
		}
	}
	id := mint.ID("agent")
	now := time.Now().Unix()
	a := Agent{
		ID: id, Org: org, Name: name, Model: model, Instructions: body.Instructions,
		Description: strings.TrimSpace(body.Description), Tools: cleanList(body.Tools),
		Status: "ready", ExecutionMode: mode, Schedule: schedule,
		ComputeRef: computeRef, ServiceAccountID: serviceAccountID,
		Avatar: mark.Avatar, Emoji: mark.Emoji,
		AvatarSource: source, AvatarLicence: licence,
		CreatedAt: now, UpdatedAt: now,
		// A bot born RESIDENT starts accruing now. A one-shot agent starts no
		// clock at all — it costs its per-run fee when it is invoked and nothing
		// while it sits in the roster — so its watermark stays zero and the sweep
		// never sees it.
		Payer:       payerOf(ctx, org).Subject(),
		CapMicroUSD: body.CapMicroUSD, MaxTaskMicroUSD: body.MaxTaskMicroUSD, Period: body.Period,
		PeriodStartedAt: periodStart(time.Now(), body.Period),
		CreatedBy:       creatorOf(ctx),
	}
	if parent.ID != "" {
		a.Parent, a.Lineage = parent.ID, append([]string{parent.ID}, parent.Lineage...)
	}
	if gRef := strings.TrimSpace(body.GroupID); gRef != "" {
		grp, gerr := sto.ResolveGroup(ctx, org, gRef)
		if errors.Is(gerr, errGroupNotFound) {
			return nil, zip.ErrBadRequest("group not found in this org")
		}
		if gerr != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "group: %v", gerr)
		}
		a.GroupID = grp.ID
		if body.Layer <= 0 {
			a.Layer = grp.Layer
		}
	}
	if body.Layer > 0 {
		if body.Layer > 8 {
			return nil, zip.ErrBadRequest("layer must be between 0 and 8")
		}
		a.Layer = body.Layer
	}
	if body.IsPrimary {
		a.IsPrimary = true
		a.Layer = 0
	}
	if mode == ModeLongRunning {
		a.MeteredAt = now
	}
	if err := sto.Create(ctx, a); err != nil {
		if err == errConflict {
			return nil, zip.ErrConflict("agent already exists in this org")
		}
		return nil, written("persist", err)
	}
	if a.GroupID != "" {
		if grp, gerr := sto.ResolveGroup(ctx, org, a.GroupID); gerr == nil && !slices.Contains(grp.Members, a.Name) {
			grp.Members = append(grp.Members, a.Name)
			grp.UpdatedAt = now
			_ = sto.UpdateGroup(ctx, grp)
		}
	}
	v := toView(a, 0)
	return &v, nil
}

// ListAgents returns every agent defined in the caller's org, each with the
// number of runs recorded against it. A retired built-in is left out.
func (o agentOps) list(ctx context.Context, _ *cloud.Unit) (*agentList, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	rows, err := sto.List(ctx, org)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "list: %v", err)
	}
	out := make([]agentView, 0, len(rows))
	scope := runScopeOf(ctx, org)
	for _, a := range rows {
		if a.Status == retired {
			continue
		}
		n, err := sto.CountRuns(ctx, org, a.Name, scope)
		if err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "runs: %v", err)
		}
		out = append(out, toView(a, n))
	}
	return &agentList{Agents: out}, nil
}

// GetAgent returns one agent with its system prompt and the caller's own 20 most
// recent runs of it: a run's input and output are its person's.
// The ref is the agent's public id or its org-unique name — a created agent is
// immediately gettable by whatever create handed back.
//
// Example: {"ref": "helper"}
func (o agentOps) get(ctx context.Context, in *agentRef) (*agentDetail, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	a, err := sto.Resolve(ctx, org, strings.TrimSpace(in.Ref))
	if err == errNotFound {
		return nil, zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "get: %v", err)
	}
	runs, err := sto.ListRuns(ctx, org, a.Name, runScopeOf(ctx, org), 20)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "runs: %v", err)
	}
	rv := make([]agentRunView, 0, len(runs))
	for _, r := range runs {
		rv = append(rv, toRunView(r))
	}
	return &agentDetail{
		agentView: toView(a, len(runs)), Instructions: a.Instructions, RecentRuns: rv,
	}, nil
}

// updateAgentIn is a partial update. Every field is optional — a field the
// request omits is left alone — and the agent is addressed by the path.
//
// The mutable fields are spelled out HERE rather than in an embedded body struct
// that has exactly one user: zip's schema walk skips an embedded field of an
// unexported type, so an embedded body would publish a request schema holding
// only `ref` and every generated client would be unable to send anything.
type updateAgentIn struct {
	// Ref is the agent to update — its public id or org-unique name, from the path.
	Ref string `json:"ref"`
	// Model re-points the agent at another model, checked against the gateway's
	// served catalogue exactly as create checks it. Empty STRING is refused — say
	// nothing to keep the current one. Past runs keep the model that served them.
	Model *string `json:"model"`
	// Instructions replaces the system prompt whole, up to 32 KiB. There is no
	// append: a prompt is one text, and sending "" clears it.
	Instructions *string `json:"instructions"`
	// Description replaces the line other agents read in the tool catalogue.
	Description *string `json:"description"`
	// Tools replaces the whole allow-list, it does not add to it. Sending [] takes
	// every tool away, which is the only way to say that.
	Tools *[]string `json:"tools"`
	// ExecutionMode switches between one-shot and long-running. The RESULTING
	// mode+schedule are validated together, so switching to long-running without a
	// stored or supplied cron is refused rather than accepted into an agent the
	// scheduler would skip forever. A switch INTO long-running counts against the
	// per-org cap and can be a 409.
	ExecutionMode *string `json:"executionMode"`
	// Schedule replaces the cron. It is validated against the mode this update
	// leaves behind, and dropped if that mode is one-shot.
	Schedule *string `json:"schedule"`
	// ComputeRef re-binds (or, with "", unbinds) the visor machine. Opaque here.
	ComputeRef *string `json:"computeRef"`
	// ServiceAccountID re-points (or, with "", clears) the IAM service account a
	// scheduled run is billed as. Clearing it puts that spend back on the org.
	ServiceAccountID *string `json:"serviceAccountId"`
	// Avatar and Emoji re-draw the agent. Sending either replaces the pair, so
	// setting an image clears a glyph and "" for both goes back to the initial —
	// there is no state where a row holds two answers.
	Avatar *string `json:"avatar"`
	// Emoji re-draws the agent as a glyph. Sending either of the pair replaces
	// BOTH, so setting a glyph clears an image and "" for both goes back to the
	// initial — there is no state where a row holds two answers.
	Emoji *string `json:"emoji"`
	// AvatarSource and AvatarLicence say where the avatar image came from. They
	// move with the image: sending avatar replaces both, so an image sent without
	// them has none, and sending either replaces the pair.
	AvatarSource *string `json:"avatar_source"`
	// AvatarLicence is the licence's short name. Sending avatar or avatar_source
	// without it clears it, so a replaced image never keeps the old one's licence.
	AvatarLicence *string `json:"avatar_licence"`

	// The budget, any part of it. Changing the period opens a new window.
	CapMicroUSD *int64 `json:"cap_micro_usd"`
	// MaxTaskMicroUSD is the ceiling for a single run, in micro-USD. A session
	// cannot exceed it even when the period cap still has room, so one runaway
	// task cannot consume a month.
	MaxTaskMicroUSD *int64 `json:"max_task_micro_usd"`
	// Period is the window the cap resets on: day, week or month.
	Period *string `json:"period"`
	// IsPrimary promotes (with true) or demotes (with false) this bot as the org's
	// sole Primary Bot; promoting clears isPrimary on every other bot in the org.
	IsPrimary *bool `json:"isPrimary,omitempty"`
	// GroupID assigns this bot to a Bot Group (by grp_... id or name), or removes
	// it from its group when set to "".
	GroupID *string `json:"groupId,omitempty"`
	// Layer updates the bot's coordination tier (0..8).
	Layer *int `json:"layer,omitempty"`
}

// UpdateAgent changes an agent in place. Every field is optional; a field the
// request omits keeps its stored value. The resulting mode+schedule are
// re-validated together, so a partial update can never leave a long-running
// agent without the cron the scheduler needs to fire it, and a transition INTO
// long-running counts against the per-org cap on scheduled agents.
//
// Example: {"ref": "helper", "instructions": "be terse and cite sources"}
func (o agentOps) update(ctx context.Context, in *updateAgentIn) (*agentView, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	a, err := sto.Resolve(ctx, org, strings.TrimSpace(in.Ref))
	if err == errNotFound {
		return nil, zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "get: %v", err)
	}
	if !manages(ctx, org, a) {
		return nil, zip.ErrForbidden("only the agent's creator or an admin of the org may change it")
	}
	body := *in
	if body.Model != nil {
		m := strings.TrimSpace(*body.Model)
		if m == "" {
			return nil, zip.ErrBadRequest("model cannot be empty")
		}
		if err := validateModel(s, ctx, m); err != nil {
			return nil, err
		}
		a.Model = aimodel.ZenModel(m)
	}
	if body.Instructions != nil {
		if len(*body.Instructions) > maxInstructions {
			return nil, zip.ErrBadRequest("instructions too large")
		}
		a.Instructions = *body.Instructions
	}
	if body.Description != nil {
		a.Description = strings.TrimSpace(*body.Description)
	}
	if body.Tools != nil {
		a.Tools = cleanList(*body.Tools)
	}
	if body.ComputeRef != nil {
		if a.ComputeRef, err = validateRef("computeRef", *body.ComputeRef); err != nil {
			return nil, err
		}
	}
	if body.ServiceAccountID != nil {
		if a.ServiceAccountID, err = validateRef("serviceAccountId", *body.ServiceAccountID); err != nil {
			return nil, err
		}
	}
	prevGroupID := a.GroupID
	if body.GroupID != nil {
		gRef := strings.TrimSpace(*body.GroupID)
		if gRef == "" {
			a.GroupID = ""
		} else {
			grp, gerr := sto.ResolveGroup(ctx, org, gRef)
			if errors.Is(gerr, errGroupNotFound) {
				return nil, zip.ErrBadRequest("group not found in this org")
			}
			if gerr != nil {
				return nil, zip.Errorf(http.StatusInternalServerError, "group: %v", gerr)
			}
			a.GroupID = grp.ID
			if body.Layer == nil && !a.IsPrimary {
				a.Layer = grp.Layer
			}
		}
	}
	if body.Layer != nil {
		if *body.Layer < 0 || *body.Layer > 8 {
			return nil, zip.ErrBadRequest("layer must be between 0 and 8")
		}
		a.Layer = *body.Layer
	}
	if body.IsPrimary != nil {
		a.IsPrimary = *body.IsPrimary
		if a.IsPrimary {
			a.Layer = 0
		}
	}
	if body.CapMicroUSD != nil || body.MaxTaskMicroUSD != nil || body.Period != nil {
		cap, task, period := a.CapMicroUSD, a.MaxTaskMicroUSD, a.Period
		if body.CapMicroUSD != nil {
			cap = *body.CapMicroUSD
		}
		if body.MaxTaskMicroUSD != nil {
			task = *body.MaxTaskMicroUSD
		}
		if body.Period != nil {
			period = strings.TrimSpace(*body.Period)
		}
		if err := validateBudget(cap, task, period); err != nil {
			return nil, err
		}
		if period != a.Period {
			// A new window: the old period's spend does not carry into it.
			if err := sto.ResetPeriod(ctx, org, a.Name, periodStart(time.Now(), period)); err != nil {
				return nil, zip.Errorf(http.StatusInternalServerError, "reset period: %v", err)
			}
			a.ConsumedMicroUSD = 0
		}
		a.CapMicroUSD, a.MaxTaskMicroUSD, a.Period = cap, task, period
	}
	if body.Avatar != nil || body.Emoji != nil || body.AvatarSource != nil || body.AvatarLicence != nil {
		// The pair moves together. Reading the unsent half off the stored row is
		// what makes "set an emoji" clear an image rather than leave the agent
		// holding both.
		avatar, emoji := a.Avatar, a.Emoji
		source, licence := a.AvatarSource, a.AvatarLicence
		if body.Avatar != nil {
			// A new image brings its own provenance or none.
			avatar, source, licence = *body.Avatar, "", ""
		}
		if body.Emoji != nil {
			emoji = *body.Emoji
		}
		if body.AvatarSource != nil || body.AvatarLicence != nil {
			source, licence = "", ""
			if body.AvatarSource != nil {
				source = *body.AvatarSource
			}
			if body.AvatarLicence != nil {
				licence = *body.AvatarLicence
			}
		}
		mark, merr := iamschema.MarkOf(avatar, emoji)
		if merr != nil {
			return nil, zip.ErrBadRequest(merr.Error())
		}
		if source, licence, err = provenanceOf(mark.Avatar, source, licence); err != nil {
			return nil, err
		}
		a.Avatar, a.Emoji = mark.Avatar, mark.Emoji
		a.AvatarSource, a.AvatarLicence = source, licence
	}
	// Re-validate the lifecycle from the RESULTING mode+schedule so a partial
	// update can't leave a long-running agent without a valid cron (which the
	// scheduler would then skip forever). Absent fields keep the stored value.
	wasLongRunning := a.ExecutionMode == ModeLongRunning
	mode, schedule := a.ExecutionMode, a.Schedule
	if body.ExecutionMode != nil {
		mode = *body.ExecutionMode
	}
	if body.Schedule != nil {
		schedule = *body.Schedule
	}
	if a.ExecutionMode, a.Schedule, err = validateLifecycle(mode, schedule); err != nil {
		return nil, err
	}
	// Enforce the per-org scheduler cap on a TRANSITION into long-running, so a
	// tenant can't sidestep the create-time cap by making N one-shot agents and
	// PATCHing them to long-running (Red LOW-1 follow-up). Only counts when the
	// agent was NOT already long-running (a no-op re-save of an existing
	// long-running agent must not 409 against its own row).
	if a.ExecutionMode == ModeLongRunning && !wasLongRunning {
		if err := authorizeResident(ctx, s.State.bill, org); err != nil {
			return nil, err
		}
		n, cerr := sto.CountLongRunning(ctx, org)
		if cerr != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "count: %v", cerr)
		}
		if n >= longRunningCap() {
			return nil, zip.Errorf(http.StatusConflict,
				"long-running agent limit reached for this org (max %d)", longRunningCap())
		}
	}
	a.UpdatedAt = time.Now().Unix()
	// A TRANSITION OUT of residency is a CLOSE, billed before the write that makes
	// it one: Update carries the new mode, and the moment it lands the row is
	// outside Resident and nothing will ever bill its tail. See closeResidency —
	// this is the exit a tenant can drive twice to make a bot free.
	if wasLongRunning && a.ExecutionMode != ModeLongRunning {
		closeResidency(ctx, s, sto, org, a)
	}
	// An org that rewrites a built-in's brief or title takes that agent over:
	// its seat mark goes, so the persona source never rewrites the edit, and a
	// retired seat is the org's live agent again.
	if body.Instructions != nil || body.Description != nil {
		if err := sto.Unseat(ctx, a.ID); err != nil {
			return nil, zip.Errorf(http.StatusInternalServerError, "update: %v", err)
		}
		if a.Status == retired {
			a.Status = "ready"
		}
	}
	if err := sto.Update(ctx, a); err != nil {
		if err == errNotFound {
			return nil, zip.ErrNotFound("agent not found")
		}
		return nil, written("update", err)
	}
	if prevGroupID != a.GroupID {
		if prevGroupID != "" {
			if oldGrp, gerr := sto.ResolveGroup(ctx, org, prevGroupID); gerr == nil {
				oldGrp.Members = slices.DeleteFunc(oldGrp.Members, func(m string) bool { return m == a.Name })
				oldGrp.UpdatedAt = a.UpdatedAt
				_ = sto.UpdateGroup(ctx, oldGrp)
			}
		}
		if a.GroupID != "" {
			if newGrp, gerr := sto.ResolveGroup(ctx, org, a.GroupID); gerr == nil && !slices.Contains(newGrp.Members, a.Name) {
				newGrp.Members = append(newGrp.Members, a.Name)
				newGrp.UpdatedAt = a.UpdatedAt
				_ = sto.UpdateGroup(ctx, newGrp)
			}
		}
	}
	// A TRANSITION into residency starts the runtime clock — and only a
	// transition does. Stamping on every save would be a second writer of a
	// watermark the sweep is moving, and stamping nothing would bill a
	// month-old one-shot agent for the month it was not a bot. Update writes
	// neither column for exactly that reason; this is the one place a mode
	// change reaches them. Same shape as the cap check above, and gated on the
	// same `!wasLongRunning`.
	if a.ExecutionMode == ModeLongRunning && !wasLongRunning {
		if serr := sto.Stamp(ctx, org, a.Name, payerOf(ctx, org).Subject(), a.UpdatedAt); serr != nil {
			s.Log.Warn("runtime meter: a bot went resident unstamped", "org", org, "agent", a.Name, "err", serr)
		}
	}
	n, _ := sto.CountRuns(ctx, org, a.Name, runScopeOf(ctx, org))
	v := toView(a, n)
	return &v, nil
}

// DeleteAgent removes an agent and every run recorded against it. Answers 204.
//
// Example: {"ref": "helper"}
func (o agentOps) del(ctx context.Context, in *agentRef) (*cloud.Unit, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	// Resolve id-or-name first, then delete by the canonical name (agent_runs
	// cascades on agent_name). Deleting by a raw id would never match the store's
	// name key and silently 404 a real agent.
	a, err := sto.Resolve(ctx, org, strings.TrimSpace(in.Ref))
	if err == errNotFound {
		return nil, zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "resolve: %v", err)
	}
	if !manages(ctx, org, a) {
		return nil, zip.ErrForbidden("only the agent's creator or an admin of the org may delete it")
	}
	// The same close as the mode change above, at the other exit from the billable
	// set: a resident bot's row is about to stop existing, so its tail is charged
	// while there is still a row to charge it against.
	if a.ExecutionMode == ModeLongRunning {
		closeResidency(ctx, s, sto, org, a)
	}
	deleted, err := sto.Delete(ctx, org, a.Name)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "delete: %v", err)
	}
	if !deleted {
		return nil, zip.ErrNotFound("agent not found")
	}
	return nil, nil
}

type runReq struct {
	// Input is the caller's message for this run, composed with the agent's stored
	// instructions as the system prompt. Capped at 128 KiB.
	Input string `json:"input"`
	// Async starts the run asynchronously and returns 202 Accepted immediately
	// with the run handle (status "running"), avoiding edge proxy read timeouts
	// on long multi-step tool runs. Poll GET /v1/agent/{ref}/runs/{id} or
	// GET /v1/agent/runs/{id} for the terminal status and output.
	Async bool `json:"async,omitempty"`
	// MaxSteps optionally overrides the tool-round limit for this run (1..32,
	// default 20). Zero uses the default.
	MaxSteps int `json:"maxSteps,omitempty"`
}

// The run's prose, declared beside the wire fact that keeps it untyped: a 502
// answers with the RECORDED RUN as its body and a balance denial answers the
// fleet-wide cloud.DenyResource envelope, and zip's error type can express
// neither, so this route cannot be a typed op. zipdoc lifts a typed op's prose
// from its doc comment, which is where every other operation here states itself
// — /v1/agent/:ref/spend included. Only the untyped ones need this.
func init() {
	spec.Describe("/v1/agent/:ref/run", http.MethodPost,
		"Run one of your org's agents and get the recorded run back.",
		"Composes the agent's stored instructions with the caller's `input`, executes one real "+
			"chat completion through the same in-process AI client the rest of the console uses, "+
			"and answers with the run that was recorded: its id, status, model, output, duration "+
			"and error. Every run this returns reflects an execution that actually happened — a "+
			"model failure is recorded and reported, never hidden and never fabricated. A "+
			"transient upstream failure (429, 5xx, empty choices) is retried up to three times "+
			"with jittered backoff, and a configured failover model is tried before the run is "+
			"called an error.\n\n"+
			"`ref` is the agent's public `agent_…` id or its org-unique name; either resolves the "+
			"same agent, and it must belong to the caller's org, so an agent in another tenant is "+
			"a 404 exactly like one that does not exist. A validated principal is required and "+
			"the check is made twice on purpose: this route MOVES MONEY, so the debit's principal "+
			"requirement is asserted where the money moves rather than inherited from the tenant "+
			"lookup.\n\n"+
			"The org's balance is authorized BEFORE any inference, so an unfunded tenant gets 402 "+
			"and no free compute, and a billing plane that cannot answer gets 503 rather than a "+
			"free run. The flat per-run fee is an operator knob; setting it to zero makes runs "+
			"free and removes the balance gate with them. Only a SUCCESSFUL run is billed, "+
			"attributed to the model actually used — a failover run bills the model it fell over "+
			"to, not the one it started on. A deployment with no inference wired answers 503 "+
			"before any of this.\n\n"+
			"THE RULE A READER GETS WRONG: a failed run is a 502 whose body is the RUN, not an "+
			"error envelope. The execution happened, the run was persisted to this agent's "+
			"history, and its `error` field is the product — so a client that treats every "+
			"non-2xx as an opaque failure throws away the only account of what went wrong. Each "+
			"run also opens a root session in the live session registry, best-effort: a "+
			"bookkeeping failure there never fails the run, because the run and its billing "+
			"already happened.")
}

// run executes the agent: it composes the agent's instructions with the caller
// input and runs a real chat completion via the in-process AI client, then
// records the run. Every returned run reflects an execution that actually
// happened — an inference failure is recorded and returned as an error run, not
// hidden and not fabricated.
func run(s *cloud.Service[state], c *zip.Ctx) error {
	org, ok := tenant(c)
	if !ok {
		return principal.Refused(c)
	}
	// tenant() above already required a VALIDATED principal (principal.Org
	// returns ok only when c.User() — set solely from a JWT SanitizeIdentity
	// verified — is non-empty), so every path here, run included, is closed to the
	// no-bearer direct-to-pod forge path. This explicit re-assertion is a local,
	// money-path invariant: a run MOVES MONEY (debits the org's commerce ledger),
	// so the debit's principal requirement is stated where the money moves and
	// never silently depends on tenant()'s internals (Red MEDIUM-2). Same guard the
	// s3 / provisioning subsystems use.
	if strings.TrimSpace(c.User()) == "" {
		return principal.Unauthenticated()
	}
	sto, err := s.State.storeFor(org)
	if err != nil {
		return zip.Errorf(http.StatusInternalServerError, "store: %v", err)
	}
	a, err := sto.Resolve(c.Context(), org, refParam(c))
	if err == errNotFound {
		return zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return zip.Errorf(http.StatusInternalServerError, "get: %v", err)
	}
	var body runReq
	if err := c.Bind(&body); err != nil {
		return err
	}
	if len(body.Input) > maxInput {
		return zip.ErrBadRequest("input too large")
	}
	if body.MaxSteps < 0 {
		return zip.ErrBadRequest("maxSteps must be non-negative")
	}
	if s.State.ai == nil {
		return zip.Errorf(http.StatusServiceUnavailable, "inference is not configured on this deployment")
	}

	// Pre-authorize the caller's org balance BEFORE any inference (fail-closed).
	// The actor is the subject the boundary attested (org/sub), else the bare
	// org — recorded on the debit for attribution and on the run, which is its
	// person's to read (runScope). A credential that names no stable subject would
	// file the run under a name two people can share, so it runs nothing. Gating
	// here means an unfunded org gets 402 and NO free inference; an unreachable
	// commerce gets 503.
	fwd := c.Forward()
	sub, keyed := principal.SubjectFrom(principal.WithSubject(fwd, c))
	if !keyed {
		return zip.ErrForbidden("a run is asked for by a caller with a stable subject")
	}
	actor := billingActor(org, sub)
	// A caller may pay the run fee per call over x402 instead (sdk/x402fee.go): its
	// payment is checked here, before any inference, and rides into the run as its
	// ticket. An unfunded caller's refusal by the fee gate carries the fee's x402
	// terms.
	ctx := fwd
	if body.MaxSteps > 0 {
		ctx = withMaxToolRounds(ctx, body.MaxSteps)
	}
	pay, err := cloud.CheckFee(c, client.AgentRun.Resource())
	if err != nil {
		return cloud.DenyResource(c, err)
	}
	if pay != nil {
		ctx = withFeePayment(ctx, pay)
	}
	if body.Async {
		r, gateErr := startRunAsync(s, ctx, a, body.Input, nil, meter.Payer(c), actor, c.RequestID(), geo.IP(c))
		if gateErr != nil {
			if _, byFee := errors.AsType[*feeRefusal](gateErr); byFee {
				cloud.ChallengeFee(c, client.AgentRun.Resource(), gateErr)
			}
			return cloud.DenyResource(c, gateErr)
		}
		return c.JSON(http.StatusAccepted, toRunView(r))
	}
	r, gateErr := runAgent(s, ctx, a, body.Input, nil, meter.Payer(c), actor, c.RequestID(), geo.IP(c))
	if gateErr != nil {
		if _, byFee := errors.AsType[*feeRefusal](gateErr); byFee {
			cloud.ChallengeFee(c, client.AgentRun.Resource(), gateErr)
		}
		return cloud.DenyResource(c, gateErr)
	}
	if r.Status != "ok" {
		// The run is recorded; surface the upstream failure honestly.
		return c.JSON(http.StatusBadGateway, toRunView(r))
	}
	return c.JSON(http.StatusOK, toRunView(r))
}

// runAgent is the ONE run path — shared by the HTTP handler and the scheduler.
// It (1) pre-authorizes the payer's balance (fail-closed) so no unfunded account
// ever gets free inference, (2) executes one real completion, (3) records the run
// regardless of outcome (the history is real), and (4) debits the run fee to the
// payer ONLY on success. The payer is whoever started the act: the caller's own
// account for a run asked for over HTTP, the agent's org for a schedule or a bridge
// the org connected — never an org standing in for a person. A non-nil error is a BALANCE-GATE
// denial (out-of-funds / commerce-unknown) that the caller renders (402/503) —
// it means no run happened. A run that executed but the model failed returns a
// recorded error-status Run and a nil error.
// history is the conversation this input arrived in, oldest first and NOT
// including input itself. Nil is a run with nothing before it — a scheduled run,
// an API call, or a genuine first message — which is the shape every run had
// before chat could remember one.
func runAgent(s *cloud.Service[state], ctx context.Context, a Agent, input string, history []infer.ChatMessage, payer account.Account, actor, requestID, clientIP string) (Run, error) {
	// Root span per run — the whole trace (balance gate → step → LLM call)
	// nests under it, shipped over ZAP to o11y.
	ctx, span := agentTracer().Start(ctx, "agent.run "+a.Name, trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()

	// The run's NAME, minted before the work rather than after it.
	//
	// It used to be minted at the end of executeRun, beside the row it fills in,
	// which reads naturally and made the run unobservable: every span the run
	// produced — the step, each tool call, each LLM call — was already finished
	// and exported by the time the run had a name, so none of them could carry
	// it, and neither could the per-token debits the metering decorator makes
	// round by round. The id existed only on the record of a thing that was
	// already over. Minting it here is what lets one value be on the span, on the
	// row and on the money, which is the whole of "drill into this run".
	id := mint.ID("run")
	l := liveFrom(ctx)
	if l != nil {
		id = l.run // the turn named the run before it started, on its session
	}
	if f := firingOf(ctx); f != "" {
		id = f // a due minute of a schedule named it, the same on every pod
	}

	// hanzo.org, not a name of this package's own, because the TRACE PLANE reads
	// exactly this key: apps/o11y/planesink.go planeOrg files each row under
	// attrs["hanzo.org"] and falls back to the PLATFORM's org when it is absent.
	// It is a per-span read — OTel children do not inherit a parent's attributes —
	// so the correctly stamped HTTP span above this one buys the run nothing. A
	// run that named its tenant in a private spelling was stored as the platform's
	// own telemetry: invisible to the org-scoped read the console issues, and
	// sitting in the platform's bucket with this tenant's tool names and users in
	// it. One tenant attribute, the one the plane already reads.
	span.SetAttributes(
		attribute.String("hanzo.agent.name", a.Name),
		attribute.String("hanzo.org", a.Org),
		attribute.String("gen_ai.request.model", a.Model),
		attribute.String("hanzo.agent.run_id", id),
	)
	// WHO, not just which tenant. org answers "whose ledger"; actor answers "which
	// person", and an operator asking why a run happened needs the second. A
	// scheduled run has no person and says so by carrying no attribute, rather
	// than by naming one that does not exist.
	if sub := actorSub(a.Org, actor); sub != "" {
		span.SetAttributes(attribute.String("hanzo.user", sub))
	}

	fee := agentRunFee()
	// Gate the payer — never a caller default, never another tenant. fee<=0 or
	// unconfigured billing makes this a no-op (allows). The project axis is empty
	// and unvalidated (soft): a background run has no request principal to bind it.
	//
	// A payment over x402 the caller made for this run is its ticket (x402fee.go),
	// taken here so nothing the run starts can pay with it, and settled in place of
	// the fee's debit once the run has succeeded.
	pay := takeFeePayment(ctx)
	if err := s.State.bill.Authorize(ctx, payer, "", false, meterKind, fee); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "balance gate denied")
		return Run{}, &feeRefusal{err: err}
	}

	// The client this run is handed asks the budget before every completion —
	// and a tool call, dispatched below the completion loop, finds the same gate
	// on the context. See budget.go: this is the one place a run reaches the
	// model, so it is the one place the gate has to be.
	sto, err := s.State.storeFor(a.Org)
	if err != nil {
		return Run{}, zip.Errorf(http.StatusInternalServerError, "store: %v", err)
	}
	tally := &runTally{ID: id}
	b := &budgeted{inner: s.State.ai, st: &s.State, sto: sto, a: &a, payer: payer, run: tally, sess: sessionFrom(ctx)}
	ctx = withBudget(ctx, b)
	ctx = withCoordination(ctx, s, sto, a.Org, &a, payer, actor, requestID, clientIP)
	// The run's sandbox, leased on its first need for one and given back when this
	// returns — or sooner, when the turn above is stopped or hits its ceiling, since
	// both cancel the context this derives from; a stopped or paused turn parks it
	// instead, for its session to resume. An agent called as a tool shares its
	// caller's: the outermost run owns it. See box.go.
	if boxFrom(ctx) == nil {
		var done context.CancelFunc
		ctx, done = context.WithCancel(ctx)
		ctx = withBoxForAgent(ctx, a.Org, actorSub(a.Org, actor), s.Log, l, a.Name, a.ComputeRef)
		b, bctx := boxFrom(ctx), ctx
		defer func() {
			done()
			b.settle(context.Cause(bctx))
		}()
	}
	r := executeRun(ctx, b, a.Org, actor, a, input, history, s.State.failoverModel, id)
	if b.refused != nil {
		// A refused run is not a failed run: nothing was bought, so nothing is
		// recorded, and the caller gets the refusal rather than an error row.
		span.SetStatus(codes.Error, "budget refused")
		return Run{}, b.refused
	}
	r.MicroUSD = tally.Micros
	// The trace this run IS, written onto the run itself. Without it the console
	// has a run with no way to reach its spans and a trace with no way to name its
	// run: two records of one event that cannot be joined. It is read off the live
	// span context, so it is the real id o11y stored, never a second one minted here.
	if sc := span.SpanContext(); sc.HasTraceID() {
		r.TraceID = sc.TraceID().String()
	}
	span.SetAttributes(
		attribute.String("hanzo.agent.run_status", r.Status),
		attribute.Int64("hanzo.agent.duration_ms", r.DurationMs),
		attribute.String("gen_ai.response.model", r.Model),
		// The run's own token account, on the run's own span. The per-call gen_ai
		// spans carry each round's usage; a run is the sum of its rounds, and an
		// operator asking "how many tokens did this run cost" should not have to
		// add up a waterfall to find out.
		attribute.Int("gen_ai.usage.input_tokens", r.PromptTokens),
		attribute.Int("gen_ai.usage.output_tokens", r.CompletionTokens),
		attribute.Int("hanzo.agent.tool_calls", r.ToolCalls),
	)
	if r.Status == "error" {
		span.SetStatus(codes.Error, r.Error)
	}
	// The agent's own org names the file its run history lands in — the run has
	// already been gated and executed under it, so this is bookkeeping, not a
	// second authorization.
	if sto, serr := s.State.storeFor(a.Org); serr != nil {
		s.Log.Warn("record run failed", "org", a.Org, "agent", a.Name, "err", serr)
	} else if err := sto.InsertRun(ctx, r); err != nil {
		s.Log.Warn("record run failed", "org", a.Org, "agent", a.Name, "err", err)
	}

	// Make the run visible in the live session registry as a ROOT session (the
	// same registry the @hanzo/dev outer-agent + subagent flows use). Best-effort:
	// it NEVER fails the run — the run and its billing already happened. DRY: this
	// is the ONE run path (HTTP + scheduler), so every run becomes a session here.
	if l == nil {
		openRunSession(s, ctx, a, r, actor) // a turn's session already exists
	}

	// Bill only a successful run (mirrors the edge gate: failed work is not
	// charged). Rich attribution: product=agent (Provider), the model ACTUALLY
	// used (r.Model — a failover run bills the reliable model it fell over to, not
	// the throttled one it started on), and the actor for the audit trail.
	// Fire-and-forget on a background context.
	//
	// The fee is keyed on the run (Ref): one run is one act, so a run a schedule
	// named the same on two pods is charged once.
	if r.Status == "ok" {
		if pay.Settle() {
			fee = 0 // the payment was the run fee: the run is counted, not charged again
		}
		s.State.bill.Record(payer, meterKind, meter.Usage{
			AmountCents: fee,
			Model:       r.Model,
			Actor:       actor,
			RequestID:   requestID,
			ClientIP:    clientIP,
			Ref:         "agent_" + id,
		})
	}
	return r, nil
}

// startRunAsync authorizes and persists a "running" run synchronously, then
// executes the agent in a detached background goroutine so callers (and edge
// proxies with 100s timeouts) receive 202 Accepted immediately and poll
// GET /v1/agent/{ref}/runs/{id} or GET /v1/agent/runs/{id} for the result.
func startRunAsync(s *cloud.Service[state], ctx context.Context, a Agent, input string, history []infer.ChatMessage, payer account.Account, actor, requestID, clientIP string) (Run, error) {
	fee := cloud.ResourceFeeCents(agentFeeEnvPrefix, meterKind)
	pay := takeFeePayment(ctx)
	if err := s.State.bill.Authorize(ctx, payer, "", false, meterKind, fee); err != nil {
		return Run{}, &feeRefusal{err: err}
	}
	sto, err := s.State.storeFor(a.Org)
	if err != nil {
		return Run{}, zip.Errorf(http.StatusInternalServerError, "store: %v", err)
	}
	id := mint.ID("run")
	now := time.Now().Unix()
	initial := Run{
		ID:        id,
		Org:       a.Org,
		AgentName: a.Name,
		Status:    "running",
		Model:     a.Model,
		Input:     input,
		Actor:     actor,
		CreatedAt: now,
	}
	if err := sto.InsertRun(ctx, initial); err != nil {
		return Run{}, written("record run", err)
	}

	// Clone only value-typed caller identity and round cap onto a clean
	// background context — never retain Fiber's pooled *zip.Ctx across the
	// HTTP response boundary, or downstream principal/payer lookups will
	// dereference a recycled request context.
	caller := zip.CallerOf(ctx)
	caller.Org = strings.Clone(caller.Org)
	caller.Project = strings.Clone(caller.Project)
	caller.User = strings.Clone(caller.User)
	caller.Name = strings.Clone(caller.Name)
	caller.Email = strings.Clone(caller.Email)
	caller.Owner = strings.Clone(caller.Owner)
	caller.RequestID = strings.Clone(caller.RequestID)
	caller.IP = strings.Clone(caller.IP)
	caller.Account = strings.Clone(caller.Account)
	detached := zip.WithCaller(context.Background(), caller)
	if mr := maxRoundsFor(ctx); mr != maxToolRounds {
		detached = withMaxToolRounds(detached, mr)
	}
	s.State.bgWG.Add(1)
	go func() {
		defer s.State.bgWG.Done()
		bgCtx, stopBg := context.WithCancel(detached)
		defer stopBg()
		if s.State.bgCtx != nil {
			stopWatch := context.AfterFunc(s.State.bgCtx, stopBg)
			defer stopWatch()
		}

		bgCtx, span := agentTracer().Start(bgCtx, "agent.run "+a.Name, trace.WithSpanKind(trace.SpanKindInternal))
		defer span.End()
		span.SetAttributes(
			attribute.String("hanzo.agent.name", a.Name),
			attribute.String("hanzo.org", a.Org),
			attribute.String("gen_ai.request.model", a.Model),
			attribute.String("hanzo.agent.run_id", id),
		)
		if sub := actorSub(a.Org, actor); sub != "" {
			span.SetAttributes(attribute.String("hanzo.user", sub))
		}

		start := time.Now()
		defer func() {
			if rec := recover(); rec != nil {
				s.Log.Error("async agent run panic", "org", a.Org, "agent", a.Name, "run", id, "err", rec, "stack", string(debug.Stack()))
				failed := initial
				failed.Status = "error"
				failed.Error = fmt.Sprintf("agent run crashed: %v", rec)
				failed.DurationMs = time.Since(start).Milliseconds()
				if err := sto.UpdateRun(context.WithoutCancel(bgCtx), failed); err != nil {
					s.Log.Warn("update panicked run failed", "org", a.Org, "agent", a.Name, "run", id, "err", err)
				}
			}
		}()

		tally := &runTally{ID: id}
		b := &budgeted{inner: s.State.ai, st: &s.State, sto: sto, a: &a, payer: payer, run: tally, sess: sessionFrom(bgCtx)}
		execCtx := withBudget(bgCtx, b)
		execCtx = withCoordination(execCtx, s, sto, a.Org, &a, payer, actor, requestID, clientIP)
		if boxFrom(execCtx) == nil {
			var done context.CancelFunc
			execCtx, done = context.WithCancel(execCtx)
			execCtx = withBoxForAgent(execCtx, a.Org, actorSub(a.Org, actor), s.Log, nil, a.Name, a.ComputeRef)
			bx, bctx := boxFrom(execCtx), execCtx
			defer func() {
				done()
				bx.settle(context.Cause(bctx))
			}()
		}

		r := executeRun(execCtx, b, a.Org, actor, a, input, history, s.State.failoverModel, id)
		if b.refused != nil {
			span.SetStatus(codes.Error, "budget refused")
			r.Status = "error"
			r.Error = b.refused.Error()
			r.Output = ""
		}
		r.MicroUSD = tally.Micros
		if sc := span.SpanContext(); sc.HasTraceID() {
			r.TraceID = sc.TraceID().String()
		}
		span.SetAttributes(
			attribute.String("hanzo.agent.run_status", r.Status),
			attribute.Int64("hanzo.agent.duration_ms", r.DurationMs),
			attribute.String("gen_ai.response.model", r.Model),
			attribute.Int("gen_ai.usage.input_tokens", r.PromptTokens),
			attribute.Int("gen_ai.usage.output_tokens", r.CompletionTokens),
			attribute.Int("hanzo.agent.tool_calls", r.ToolCalls),
		)
		if r.Status == "error" {
			span.SetStatus(codes.Error, r.Error)
		}

		writeCtx := context.WithoutCancel(bgCtx)
		if err := sto.UpdateRun(writeCtx, r); err != nil {
			s.Log.Warn("update async run failed", "org", a.Org, "agent", a.Name, "run", id, "err", err)
		}
		openRunSession(s, writeCtx, a, r, actor)
		if r.Status == "ok" {
			if pay.Settle() {
				fee = 0
			}
			s.State.bill.Record(payer, meterKind, meter.Usage{
				AmountCents: fee,
				Model:       r.Model,
				Actor:       actor,
				RequestID:   requestID,
				ClientIP:    clientIP,
				Ref:         "agent_" + id,
			})
		}
	}()

	return initial, nil
}

// agentRunFee returns the optional flat per-run surcharge in cents. Defaults to
// 0 because per-token LLM spend is metered by MeteredAIClient and per-hour
// session/bot runtime is metered by apps/agents/meter.go.
func agentRunFee() int64 { return cloud.FeeCents(agentFeeEnvPrefix, meterKind, 0) }

// maxAttempts bounds retries of a SINGLE model's completion on a transient
// upstream failure (429 / 5xx / empty-choices / "Platform overloaded"). Retrying
// a completion is side-effect-free — nothing bills until it succeeds — so a
// bounded retry with jittered backoff turns an intermittent gateway 429 into a
// delivered reply instead of a dropped one.
const maxAttempts = 3

// retryBaseDelay / retryMaxDelay bound the exponential, equal-jittered backoff
// between attempts. Small by design: a gateway overload clears in well under a
// second, and a run must not stall a bot conversation.
const (
	retryBaseDelay = 150 * time.Millisecond
	retryMaxDelay  = 2 * time.Second
)

// executeRun composes the agent's instructions with the caller input and runs
// the agent — with a bounded retry on transient upstream overload and, if the
// agent's own model stays throttled, ONE failover to the deployment's reliable
// model (fallback) so an autonomous bot reply still lands. It returns the
// resulting Run — status "ok" with output and Model set to the model that
// ACTUALLY answered (so metering bills that model), or "error" with the final
// upstream failure. Pure of HTTP and persistence so it is directly testable; the
// caller records + responds. This reliability policy is the agent runner's ALONE
// — the interactive user-facing chat path is untouched.
//
// An agent that declares TOOLS and whose tools the plane actually offers runs the
// bounded tool loop instead of a single completion (tools.go). One with none —
// or one whose declared names resolve to nothing — takes the single completion
// this has always been, unchanged.
//
// actor is the run's billing identity (billingActor's "org/sub"), threaded so a
// tool dispatch runs as the principal the run is charged to.
func executeRun(ctx context.Context, ai infer.Client, org, actor string, a Agent, input string, history []infer.ChatMessage, fallback, runID string) Run {
	// Child step span; the AI client opens its own GenAI span nested under this.
	ctx, span := agentTracer().Start(ctx, "agent.step", trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()
	// The run's name on every span it produces, not only on the root. A trace
	// query that finds a slow LLM call or a failing tool should answer "which run"
	// from the row it already has, rather than by walking parents up a waterfall —
	// and a step whose parent was dropped (a sampled or truncated trace) is still
	// attributable rather than orphaned.
	span.SetAttributes(
		attribute.String("gen_ai.request.model", a.Model),
		attribute.String("hanzo.agent.run_id", runID),
		// The tenant, on this span too. A step that named no org was filed under
		// the platform's, which put the middle of every run's waterfall in a
		// bucket the tenant cannot read — the run above it and the tool calls
		// below it were visible and the step joining them was not.
		attribute.String("hanzo.org", org),
	)

	msgs := conversation(withSkills(ctx, org, a, span), history, input)
	start := time.Now()
	// An agent nested at the depth limit is offered nothing and has to answer for
	// itself — the one thing that stops a cycle of agents-as-tools, since each
	// level would otherwise start its round cap over (tools.go).
	var offer []string
	if agentDepth(ctx) < maxAgentDepth {
		offer = callableTools(a)
	}
	defs := runTools.catalog(ctx, org, actor, offer)
	// The app's conversation has no hands of its own (talk.go): code is worked on by
	// a coding run, which is `dev` itself with the CLI's tools, so a turn is not
	// offered a second, different set.
	// What it is offered that changes nothing is kept, for Manual to go ahead with
	// without asking (talk.go furnish).
	if l := liveFrom(ctx); l != nil && talks(l.x) {
		defs = slices.DeleteFunc(defs, func(d infer.ToolDef) bool { return boxOps[d.Name] || d.Name == sandboxTool })
		l.offered(defs)
	}
	// BOTH numbers, always. An agent that declares tools and is offered none is
	// the exact shape of the split-fleet gap tools.go describes, and it is only
	// diagnosable if the span says "declared 3, offered 0" rather than staying
	// silent about a run that quietly had no hands.
	span.SetAttributes(
		attribute.Int("hanzo.agent.tools_declared", len(a.Tools)),
		attribute.Int("hanzo.agent.tools", len(defs)),
	)
	// One loop whether or not there are tools: an agent offered none answers in
	// one completion, and a turn is listening either way (steer.go). Every
	// completion states the actor, because a run executes on a detached context
	// and the metering wrapper has no live request to read one off — without it
	// the gateway recorded the deployment's own application as the spender.
	resp, used, aiErr, tools := completeWithTools(ctx, ai, org, actor, msgs, a.Model, fallback, defs, runID)
	dur := time.Since(start).Milliseconds()
	r := Run{
		ID: runID, Org: org, AgentName: a.Name, Model: used, Input: input, Actor: actor,
		DurationMs: dur, CreatedAt: time.Now().Unix(), ToolCalls: tools,
	}
	if aiErr != nil {
		span.RecordError(aiErr)
		span.SetStatus(codes.Error, "agent step failed")
		r.Status = "error"
		r.Error = aiErr.Error()
	} else {
		r.Status = "ok"
		if resp != nil {
			r.Output = resp.Content
			// The tokens the gateway actually reported. They were already in hand
			// here and thrown away, which is why a run could be billed for an
			// amount nothing on the run could explain.
			r.PromptTokens, r.CompletionTokens = resp.PromptTokens, resp.CompletionTokens
		}
	}
	return r
}

// conversation is what the model is shown for one turn: who it is, what was said
// before, and the message it has to answer — in that order, each its own turn.
//
// Instructions travel as a SYSTEM turn, never a user turn. Sending them as a
// user turn caused openaiMessages (sdk/infer/http.go) to merge the system prompt
// into the first user message whenever the thread began with a human turn, so
// models with an identity system prompt (such as Zen 6 Flash) saw the agent's
// own instructions arriving as an untrusted user message trying to override
// their identity and refused them (hanzo-inc/cloud#937). The engine preserves
// leading system turns ahead of family.md and protects them during compaction.
//
// A run with nothing to answer — a scheduled agent whose instructions ARE the
// task — promotes its lone system message to a user turn so providers never
// receive a system-only conversation with no user prompt.
func conversation(instructions string, history []infer.ChatMessage, input string) []infer.ChatMessage {
	msgs := make([]infer.ChatMessage, 0, len(history)+2)
	if s := strings.TrimSpace(instructions); s != "" {
		msgs = append(msgs, infer.ChatMessage{Role: infer.RoleSystem, Content: s})
	}
	msgs = append(msgs, history...)
	if in := strings.TrimSpace(input); in != "" {
		msgs = append(msgs, infer.ChatMessage{Role: infer.RoleUser, Content: in})
	}
	if len(msgs) == 1 && msgs[0].Role == infer.RoleSystem {
		msgs[0].Role = infer.RoleUser
	}
	return msgs
}

// completeWithFailover runs one completion on req's own model with a bounded
// retry (completeWithRetry), then — only if that model is STILL throttled after
// its retries — fails over ONCE to fallback, a reliable model. It returns the
// response, the model that actually produced it (for honest metering), and the
// final error. A non-transient failure on either model returns immediately (the
// next model would fail identically). ONE ordered mechanism, no config sprawl.
//
// It takes the whole request rather than a prompt string because a tool round IS
// the request: the transcript so far and the tools on offer are part of what is
// being retried, and a helper that only knew a prompt would have to grow a second
// copy of this policy for the loop to reuse (tools.go). req.Model is set per
// attempt; everything else is the caller's.
//
// tm is the turn the completion is a round of (pin.go), nil for one that is not.
// A hop to a model other than the one holding the turn is asked with a fresh
// reasoning context in place of req.Messages.
func completeWithFailover(ctx context.Context, ai infer.Client, req *infer.ChatRequest, fallback string, tm *turnModel) (*infer.ChatResponse, string, error) {
	model := req.Model
	models := []string{model}
	if f := strings.TrimSpace(fallback); f != "" && f != model {
		models = append(models, f)
	}
	msgs := req.Messages
	var lastErr error
	for i, m := range models {
		req.Model = m
		req.Messages = tm.shown(m, msgs)
		// EACH HOP GETS ITS OWN BUDGET, and that is what makes a route a route.
		// Sharing one deadline across the list meant the first hop could spend
		// the time the second one needed, so a configured fallback existed and
		// was unreachable — measured: the default answered in 151s against a
		// 120s ceiling while the next hop in the same route answered in 9.9s,
		// and no request ever got to it.
		hop, cancel := context.WithTimeout(ctx, modelBudget)
		resp, attempts, err := completeWithRetry(hop, ai, req)
		cancel()
		// A model call that did not succeed first time, said out loud. Retries and
		// failovers were previously invisible AS SUCH: each attempt produced its own
		// chat span, so three attempts looked like three unrelated calls and the
		// switch to the reliable model looked like an agent that had simply asked
		// for a different one. The waterfall showed the cost and never the reason.
		//
		// It is an EVENT, not an attribute, because completeWithFailover runs once
		// per ROUND of the tool loop — an attribute would be overwritten by every
		// later round and the span would report only the last one, while events
		// accumulate. And nothing at all is recorded for the ordinary case, so the
		// presence of one of these always means something happened.
		if attempts > 1 || i > 0 {
			noteRetry(ctx, m, attempts, i > 0, err)
		}
		if err == nil {
			return resp, m, nil
		}
		lastErr = err
		// The CALLER going away ends the route. Checked before anything else,
		// because a cancelled request must not be answered by quietly spending
		// a second model on it.
		if ctx.Err() != nil {
			return nil, m, err
		}
		// Escalate on a transient overload, on a provider refusal, and on a hop that
		// ran out of its own time. A model unable or too slow to answer inside its budget
		// is the case the next hop exists for — treating that as permanent is what turned
		// one upstream error into a failed run while a fallback sat in the route.
		// A hard client error (e.g. auth, unserved model) still fails fast.
		if !errors.Is(err, infer.ErrUpstreamBusy) && !errors.Is(err, context.DeadlineExceeded) && !isProviderRefusal(err) {
			return nil, m, err
		}
	}
	return nil, models[len(models)-1], lastErr
}

// isProviderRefusal reports whether an error from a model attempt is an upstream
// provider refusal or capacity/context failure that justifies failing over to the
// next configured model (e.g. fallback).
func isProviderRefusal(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "provider returned error") ||
		strings.Contains(msg, "could not serve this request") ||
		strings.Contains(msg, "context") ||
		strings.Contains(msg, "token limit") ||
		strings.Contains(msg, "maximum context") ||
		strings.Contains(msg, "overloaded")
}

// completeWithRetry calls the completion up to maxAttempts times, retrying ONLY a
// transient upstream overload (types.ErrUpstreamBusy) with jittered backoff and
// respecting context cancellation. A non-transient error returns immediately.
// It returns how many attempts it MADE alongside the outcome, so the caller can
// record a retry as a retry. Counting inside is the only place the number is
// known — from outside, three attempts and three unrelated calls look identical.
func completeWithRetry(ctx context.Context, ai infer.Client, req *infer.ChatRequest) (*infer.ChatResponse, int, error) {
	var lastErr error
	for attempt := range maxAttempts {
		resp, err := ai.ChatCompletion(ctx, req)
		if err == nil {
			return resp, attempt + 1, nil
		}
		lastErr = err
		if !errors.Is(err, infer.ErrUpstreamBusy) {
			return nil, attempt + 1, err // permanent — do not burn retries repeating it
		}
		if attempt == maxAttempts-1 {
			break
		}
		if err := sleepBackoff(ctx, attempt); err != nil {
			return nil, attempt + 1, err // context cancelled/expired mid-backoff
		}
	}
	return nil, maxAttempts, lastErr
}

// noteRetry records one model call that needed more than a first attempt, on
// whichever span is current — the step for a plain run, the same step for every
// round of a tool loop.
//
// The reason is carried when there is one: "it retried three times" and "it
// retried three times because the gateway kept answering 429" are different
// facts, and only the second tells an operator whether to look at us or at the
// upstream.
func noteRetry(ctx context.Context, model string, attempts int, failover bool, err error) {
	attrs := []attribute.KeyValue{
		attribute.String("gen_ai.request.model", model),
		attribute.Int("hanzo.agent.model_attempts", attempts),
		attribute.Bool("hanzo.agent.failover", failover),
	}
	if err != nil {
		attrs = append(attrs, attribute.String("hanzo.agent.retry_reason", err.Error()))
	}
	trace.SpanFromContext(ctx).AddEvent("model retry", trace.WithAttributes(attrs...))
}

// sleepBackoff waits an exponential, jittered delay before the next
// attempt, or returns the context error if the caller's deadline fires first.
func sleepBackoff(ctx context.Context, attempt int) error {
	return backoff.Policy{
		Initial: retryBaseDelay,
		Max:     retryMaxDelay,
		Factor:  2,
		Jitter:  0.25,
	}.Sleep(ctx, attempt)
}

// ListAgentRuns returns the caller's own runs of one agent, newest first — each
// run's input, its output or its error, and how long it took. A run is the
// person's who asked for it, so another member's runs are not listed, nor an
// org admin's view of them; a run no person asked for (a schedule) is listed to a
// SuperAdmin alone. Every row is a run that actually happened.
//
// Example: {"ref": "helper", "limit": 20}
func (o agentOps) runs(ctx context.Context, in *runsQuery) (*runList, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	a, err := sto.Resolve(ctx, org, strings.TrimSpace(in.Ref))
	if err == errNotFound {
		return nil, zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "resolve: %v", err)
	}
	// ListRuns owns the page bound: it reads 0 (absent) and anything outside
	// 1..200 as its own 50, which is exactly what an unparseable ?limit= produced
	// before — the binder leaves the field at zero for the same input.
	runs, err := sto.ListRuns(ctx, org, a.Name, runScopeOf(ctx, org), in.Limit)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "runs: %v", err)
	}
	out := make([]agentRunView, 0, len(runs))
	for _, r := range runs {
		out = append(out, toRunView(r))
	}
	return &runList{Runs: out}, nil
}

// GetAgentRun returns one recorded run of a specific agent, scoped to the caller's
// own runs (the same visibility rule ListAgentRuns uses). Poll this after starting
// an async run with POST /v1/agent/{ref}/run {"async": true}.
//
// Example: {"ref": "helper", "id": "run_1"}
func (o agentOps) getRun(ctx context.Context, in *agentRunRef) (*agentRunView, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	a, err := sto.Resolve(ctx, org, strings.TrimSpace(in.Ref))
	if err == errNotFound {
		return nil, zip.ErrNotFound("agent not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "resolve: %v", err)
	}
	r, err := sto.GetRun(ctx, org, strings.TrimSpace(in.ID), runScopeOf(ctx, org))
	if err == errRunNotFound || (err == nil && r.AgentName != a.Name) {
		return nil, zip.ErrNotFound("run not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "get run: %v", err)
	}
	v := toRunView(r)
	return &v, nil
}

// GetOrgRun returns one recorded agent run by id in the caller's org, scoped to
// the caller's own runs. Poll this after starting an async run with
// POST /v1/agent/{ref}/run {"async": true}.
//
// Example: {"id": "run_1"}
func (o agentOps) getOrgRun(ctx context.Context, in *runRef) (*agentRunView, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	r, err := sto.GetRun(ctx, org, strings.TrimSpace(in.ID), runScopeOf(ctx, org))
	if err == errRunNotFound {
		return nil, zip.ErrNotFound("run not found")
	}
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "get run: %v", err)
	}
	v := toRunView(r)
	return &v, nil
}

// ListOrgRuns returns the caller's own agent runs across EVERY agent of the org,
// newest first — what ran, on which model, how long it took, and why it failed.
// A run is the person's who asked for it: another member's never appears, and a
// run no person asked for (a schedule) appears to a SuperAdmin alone.
//
// It is the feed the per-agent history could not be: an operator asking "what is
// this tenant's agent plane doing" does not start out knowing an agent ref, and
// answering by listing the agents and then paging each one's history is N+1 round
// trips to reconstruct one ordering the database already has (RunsSince, ordered
// by created_at over the org index).
//
// The org is the CALLER's, resolved from identity by tenantStore — never a
// parameter. There is deliberately no org field on orgRunsQuery to forge: run
// history is the tenant's own record, and the only tenant this can answer for is
// the one asking.
//
// Example: {"limit": 20, "status": "error"}
func (o agentOps) orgRuns(ctx context.Context, in *orgRunsQuery) (*runList, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	limit := in.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	// since=0 is "no lower bound" — the newest runs regardless of age, which is
	// what a feed means. A status filter reads more rows than it returns, so it
	// asks for a bounded multiple rather than scanning the whole history: the cap
	// keeps a tenant with a million clean runs from paying a full scan to find no
	// failures, and the page it returns is still exactly `limit` when they exist.
	scan := limit
	if strings.TrimSpace(in.Status) != "" {
		scan = limit * 20
	}
	runs, err := sto.RunsSince(ctx, org, runScopeOf(ctx, org), 0, scan)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "runs: %v", err)
	}
	want := strings.TrimSpace(in.Status)
	out := make([]agentRunView, 0, limit)
	for _, r := range runs {
		if want != "" && r.Status != want {
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, toRunView(r))
	}
	return &runList{Runs: out}, nil
}

// AgentMetrics serves the invocations-over-time histogram for the Agents
// dashboard, over the caller's own runs. Every point is a REAL count of recorded
// runs in that time bucket —
// one series line per agent that ran in the window. The Resource Usage rollup is
// all-null because this store meters no CPU/memory/storage/cost; the console
// renders those as "—" rather than a fabricated figure. No runs => empty series
// (an honest "not connected / no activity yet"), never a synthesized trend.
//
// Example: {"range": "7D"}
func (o agentOps) metrics(ctx context.Context, in *metricsQuery) (*metricsView, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	rng, buckets, step := metricsWindow(in.Range)
	now := time.Now()
	start := now.Add(-time.Duration(buckets) * step) // last bucket ends at now
	runs, err := sto.RunsSince(ctx, org, runScopeOf(ctx, org), start.Unix(), 10000)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "metrics: %v", err)
	}
	// Bucket real runs per agent. counts[agent][i] = invocations in bucket i.
	counts := map[string][]int{}
	var order []string
	for _, r := range runs {
		idx := max(int(time.Unix(r.CreatedAt, 0).Sub(start)/step), 0)
		if idx >= buckets {
			idx = buckets - 1
		}
		if _, seen := counts[r.AgentName]; !seen {
			counts[r.AgentName] = make([]int, buckets)
			order = append(order, r.AgentName)
		}
		counts[r.AgentName][idx]++
	}
	sort.Strings(order) // deterministic series order
	series := make([]seriesLine, 0, len(order))
	for _, name := range order {
		pts := make([]seriesPoint, buckets)
		for i := range buckets {
			pts[i] = seriesPoint{
				T: start.Add(time.Duration(i) * step).UTC().Format(time.RFC3339),
				V: counts[name][i],
			}
		}
		series = append(series, seriesLine{Key: name, Points: pts})
	}
	return &metricsView{Range: rng, Series: series, Resource: resourceUsage{}}, nil
}

// metricsWindow maps a console range token to (canonical token, bucket count,
// bucket width). Unknown/empty defaults to 30D. Each range yields >=4 buckets so
// the console's trendPct has real halves to compare.
func metricsWindow(raw string) (rng string, buckets int, step time.Duration) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "24H":
		return "24H", 24, time.Hour
	case "7D":
		return "7D", 7, 24 * time.Hour
	default:
		return "30D", 30, 24 * time.Hour
	}
}

// AgentActivity serves the recent-activity feed. Events are REAL: each of the
// caller's own recorded runs is an invoked (ok) or failed (error) event; each of
// the org's agents' create/update timestamps are created/updated events. Merged, newest first,
// capped. Nothing is invented — an org with no agents and no runs gets [].
func (o agentOps) activity(ctx context.Context, _ *cloud.Unit) (*activityFeed, error) {
	s := o.s
	sto, org, err := tenantStore(ctx, &s.State)
	if err != nil {
		return nil, err
	}
	const limit = 50
	runs, err := sto.RunsSince(ctx, org, runScopeOf(ctx, org), 0, 200)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "activity runs: %v", err)
	}
	rows, err := sto.List(ctx, org)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "activity agents: %v", err)
	}
	evs := make([]activityView, 0, len(runs)+2*len(rows))
	for _, r := range runs {
		kind, msg := "invoked", "Invoked "+aimodel.ZenModel(r.Model)
		if r.Status == "error" {
			kind, msg = "failed", trimMsg(r.Error)
		}
		evs = append(evs, activityView{ID: r.ID, Kind: kind, Agent: r.AgentName, Message: msg, At: text.Unix(r.CreatedAt)})
	}
	for _, a := range rows {
		evs = append(evs, activityView{ID: a.ID + ":created", Kind: "created", Agent: a.Name, Message: "Agent created", At: text.Unix(a.CreatedAt)})
		if a.UpdatedAt > a.CreatedAt {
			evs = append(evs, activityView{ID: a.ID + ":updated", Kind: "updated", Agent: a.Name, Message: "Configuration updated", At: text.Unix(a.UpdatedAt)})
		}
	}
	// Newest first. rfc3339 is UTC ("Z"), so lexical order == chronological.
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].At > evs[j].At })
	if len(evs) > limit {
		evs = evs[:limit]
	}
	return &activityFeed{Activity: evs}, nil
}

// trimMsg bounds an error string for the activity feed without hiding it.
func trimMsg(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "Run failed"
	}
	if len(s) > 200 {
		return s[:200]
	}
	return s
}

// ---- helpers ----

// refParam is the URL path segment addressing an agent: its public id or its
// org-unique name. Store.Resolve accepts either — see the package doc.
func refParam(c *zip.Ctx) string { return strings.TrimSpace(c.Param("ref")) }

// tenant resolves the org — the tenant isolation KEY. It uses c.Org() EXACTLY
// as SanitizeIdentity minted it from the validated IAM owner claim (HIP-0026):
// never lowercased/stripped/truncated. Normalizing would collapse distinct
// owners into one bucket (Red HIGH-1). Reject only empty or pathologically
// long. No magic "admin" bucket — a SuperAdmin operating on per-org data
// carries an explicit org, so an empty org is a true 403.
func tenant(c *zip.Ctx) (string, bool) { return principal.Org(c) }

// validateLifecycle normalizes and validates the execution mode + schedule.
// Empty mode defaults to one-shot. A long-running agent MUST carry a schedule
// that parses as a 5-field cron (else the scheduler would silently never fire
// it); a one-shot agent's schedule is cleared (it is meaningless without the
// scheduler). Returns the normalized (mode, schedule) or a 400.
func validateLifecycle(mode, schedule string) (string, string, error) {
	mode = strings.TrimSpace(mode)
	if mode == "" {
		mode = ModeOneShot
	}
	schedule = strings.TrimSpace(schedule)
	switch mode {
	case ModeOneShot:
		return ModeOneShot, "", nil // schedule is meaningless one-shot; drop it.
	case ModeLongRunning:
		if schedule == "" {
			return "", "", zip.ErrBadRequest("a long-running agent requires a 'schedule' (5-field cron)")
		}
		if _, err := parseCron(schedule); err != nil {
			return "", "", zip.ErrBadRequest("invalid 'schedule': " + err.Error())
		}
		return ModeLongRunning, schedule, nil
	default:
		return "", "", zip.ErrBadRequest("executionMode must be 'one-shot' or 'long-running'")
	}
}

// longRunningCap resolves the per-org scheduled-agent limit from the operator
// env override, falling back to the default. A non-positive/invalid override is
// ignored so a typo can never remove the cap.
func longRunningCap() int {
	if v := env.Or(longRunningCapEnv, ""); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return maxLongRunningPerOrg
}

// validateModel rejects a client-supplied model that is NOT in this gateway's
// served catalog, turning a would-be run-time 502 (the gateway rejecting a model
// it never served) into a clean create/update-time 400 with the real reason. It
// is a best-effort UX guard, NOT a security boundary: it runs only when the AI
// client can enumerate the catalog (the real gateway client implements
// types.ModelLister) AND the catalog comes back non-empty; a disabled/RPC client
// or an unreachable/empty catalog skips the check (fail-open), so validation
// infrastructure never blocks a create. An empty model is the caller's cue to
// take the deployment default and is never routed here.
func validateModel(s *cloud.Service[state], ctx context.Context, model string) error {
	model = strings.TrimSpace(model)
	if model == "" {
		return nil
	}
	lister, ok := s.State.ai.(infer.ModelLister)
	if !ok {
		return nil // this AI client cannot enumerate models — cannot validate
	}
	ids, err := lister.Models(ctx)
	if err != nil || len(ids) == 0 {
		return nil // catalog unreachable/empty — fail-open, never block on infra
	}
	if slices.Contains(ids, model) {
		return nil
	}
	return zip.ErrBadRequest(fmt.Sprintf("model %q is not in this gateway's catalog", model))
}

// validateRef bounds an opaque lifecycle reference (compute id / service-account
// id). Returns the trimmed value or a 400 when it exceeds maxRef.
func validateRef(field, v string) (string, error) {
	v = strings.TrimSpace(v)
	if len(v) > maxRef {
		return "", zip.ErrBadRequest(field + " too long")
	}
	return v, nil
}

// provenanceOf validates where an avatar image came from and under what licence,
// and returns the pair to STORE. Both describe the image, so with no image they
// are dropped rather than kept: a glyph or an initial has no source. The source
// is an https link, as an avatar link is; the licence is one short line.
func provenanceOf(avatar, source, licence string) (string, string, error) {
	if avatar == "" {
		return "", "", nil
	}
	source, licence = strings.TrimSpace(source), strings.TrimSpace(licence)
	if source != "" {
		u, err := url.Parse(source)
		if len(source) > maxAvatarSource || err != nil || u.Scheme != "https" || u.Host == "" {
			return "", "", zip.ErrBadRequest(fmt.Sprintf("avatar_source must be an https link of at most %d characters", maxAvatarSource))
		}
	}
	if len(licence) > maxAvatarLicence || strings.ContainsFunc(licence, unicode.IsControl) {
		return "", "", zip.ErrBadRequest(fmt.Sprintf("avatar_licence must be one line of at most %d characters", maxAvatarLicence))
	}
	return source, licence, nil
}

// billingActor is the "org/sub" identity recorded on a debit for the audit
// trail. It never selects which balance is gated — that is always the org — but
// attributes the spend to a principal. Falls back to the bare org when no
// validated user subject is present (e.g. a service-token caller).
// creatorOf is the subject an agent the caller creates is recorded under: the
// one the identity boundary attested, or nobody for a credential that names no
// stable subject.
func creatorOf(ctx context.Context) string {
	sub, ok := principal.SubjectFrom(ctx)
	if !ok {
		return ""
	}
	return strings.TrimSpace(sub)
}

// manages reports whether the caller may change or delete agent a. Reading an
// agent is the org's — its members run it — but changing what it does, or
// deleting it with every run of it, is its creator's, an admin's of a customer's
// org, or a SuperAdmin's. In a held org (hanzo) an admin of the org is one more
// stranger to what its members made, as to their sessions and machines
// (readerOf, targetOwns). An agent with no recorded creator is an admin's alone.
func manages(ctx context.Context, org string, a Agent) bool {
	who := cloud.Who(ctx)
	if who.Admin || who.OrgAdmin && !personal(org) {
		return true
	}
	me := creatorOf(ctx)
	return me != "" && a.CreatedBy == me
}

// runScopeOf is whose runs the caller reads in org: their own, keyed by the
// subject the identity boundary attested, the scheduled runs of agents they
// created, and for a SuperAdmin also the runs no person asked for. A run's input and output are its person's words, so an org
// admin reads their own like anyone, and a caller whose credential names no
// stable subject reads none. Every read a SuperAdmin makes is privileged, and the
// audit trail records it (audit_middleware.go).
func runScopeOf(ctx context.Context, org string) runScope {
	rs := runScope{ownerless: cloud.Who(ctx).Admin}
	if sub, ok := principal.SubjectFrom(ctx); ok && strings.TrimSpace(sub) != "" {
		rs.actor, rs.creator = billingActor(org, sub), strings.TrimSpace(sub)
	}
	return rs
}

func billingActor(org, sub string) string {
	sub = strings.TrimSpace(sub)
	if org != "" && sub != "" {
		return org + "/" + sub
	}
	if sub != "" {
		return sub
	}
	return org
}

// BillingActor is the exported form of the actor identity a session is recorded
// under. The login-manager adapter (the only external caller) uses it to scope a
// session stop/count to the REVOKING user's own actor, so a revoke can never reach a
// co-tenant's sessions. It mirrors what sessions.go stamps on Session.Actor, so a
// stop's actor predicate matches exactly the sessions that user created.
func BillingActor(org, sub string) string { return billingActor(org, sub) }

func cleanList(xs []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, x := range xs {
		x = strings.TrimSpace(x)
		if x == "" || len(x) > 128 || seen[x] {
			continue
		}
		seen[x] = true
		out = append(out, x)
		if len(out) >= 64 {
			break
		}
	}
	return out
}

// Shutdown stops the scheduler (draining in-flight runs, bounded by ctx) and
// closes the agents store. Idempotent — safe to call when nothing is mounted.
func Shutdown(ctx context.Context) error {
	if mounted == nil {
		return nil
	}
	running.attach(nil)
	routedMailbox.attach(nil)
	if mounted.State.sched != nil {
		mounted.State.sched.stop(ctx)
	}
	// Cancel and drain in-flight async POST /v1/agent/:ref/run goroutines before
	// closing the org stores so background writes cannot race store teardown.
	if mounted.State.bgCancel != nil {
		mounted.State.bgCancel()
	}
	bgWG := &mounted.State.bgWG
	drained := make(chan struct{})
	go func() {
		bgWG.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-ctx.Done():
	}
	// Before CloseAll: the pass reads every org's store, and a tick in flight
	// against a closed store is an error line for money nobody lost and a session
	// nobody left running.
	if mounted.State.stopSweep != nil {
		mounted.State.stopSweep()
	}
	// Close the live-stream bus so every open SSE/ZAP subscriber's loop returns
	// and its handler unblocks within the shutdown deadline.
	if mounted.State.bus != nil {
		mounted.State.bus.close()
	}
	var err error
	if mounted.State.stores != nil {
		err = mounted.State.stores.CloseAll()
	}
	mounted = nil
	if chatDBs != nil {
		err = errors.Join(err, chatDBs.Close())
		chatDBs = nil
	}
	return err
}

// written is the answer to a failed write of a caller's text: a 400 when the text is
// what one engine could not keep (a NUL, or bytes that are not UTF-8), and the 500 the
// write earned otherwise.
func written(what string, err error) error {
	if errors.Is(err, dialect.ErrText) {
		return zip.ErrBadRequest(err.Error())
	}
	return zip.Errorf(http.StatusInternalServerError, "%s: %v", what, err)
}
