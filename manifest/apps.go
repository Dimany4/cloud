// This file is HAND-AUTHORED. It is the SOURCE OF TRUTH for the fleet.
//
// Apps is every subsystem that ships as its own binary, in the order the host
// loads them. That order is NOT what decides which app a path reaches: the router
// resolves nested static prefixes by SPECIFICITY, and mount order breaks ties only
// between EQUAL patterns (ai before zen, at the tail). Five facts per app and no more — name,
// the absolute paths it answers, whether it must already be running when the
// first request arrives (Eager, or Turn where the deployment pins the turn path —
// see TurnPinned), whether the host should take traffic at all without
// it, and whether a customer is shown it — because that is the whole of what the
// light host needs to know (cmd/cloud links this package and zip and NOTHING
// else). What an app DOES lives in the app's own binary (plugin/<name>/main.go),
// which states its Mount/Shutdown/OwnsHealth/Price once, where they are used.
//
// The fourth fact is Vital, and it earns its place here rather than in the app
// because readiness is the HOST's answer: the host is what a probe reaches, what
// a Service routes to, and the only process that can see one child missing while
// the other 111 serve. See App.Vital — exactly one row sets it.
//
// The fifth is Stage (HIP-0139 §8), and it is here for the same shape of reason:
// who is shown a capability is decided once, about the capability, and read by
// three things that must not each decide it — the compose that stamps x-stage, the
// public rule that keeps a beta operation out of every generated client, and the
// refusal at Serve that answers 404 on a beta prefix for an org without the flag.
// Empty is ga. See App.Stage. Open belongs to the same fact: the addresses of a
// staged row a caller with no org may read, for the org it names. See App.Open.
//
// This list was the composition root once removed (apps.Wire()); that root is
// gone. Editing an app is now two coordinated edits with no generator between
// them: a row HERE (the host's view) and plugin/<name>/main.go (the app's view).
// plugin/gen-app-cmds reads THIS list to scaffold a new app's main and to VALIDATE
// that the two never drift — every row has a plugin/<name> serving exactly it, and
// no plugin/<name> app-binary is missing from this list. manifest/order_test.go
// freezes the sequence so a reorder is a decision, never an accident — but what a
// reorder can actually change is narrow, and this header used to overstate it: it
// claimed account had to precede commerce because account named two prefixes under
// /v1/commerce. Measured, order never decided it — the deeper prefix is the more
// specific one and wins wherever it is registered — and those two routes are since
// deleted, so account claims nothing under another app's stem at all. Which app
// answers a path is pinned by
// TestEveryServedPathReachesTheAppThatServesIt (manifest/router_test.go), which
// asks the real router built from these rows; the freeze guards the sequence, not
// the routing.
//
// account no longer names anything under /v1/iam. It used to — deprecated key
// aliases and an onboard handler sitting inside IAM's prefix — and those were
// unreachable in production, because api.hanzo.ai routes /v1/iam/* to IAM. Since
// iam is COMPOSED rather than relayed through a wildcard, a duplicate address is
// refused at build instead of being decided by registration order.

package manifest

import "time"

// Provider is the connectors app's peer name — what a caller passes to
// plane.Call to reach it over the internal plane, and the socket it answers on.
//
// It is a constant because it was a string literal in four files when the app
// was renamed from `integration`, and three of them were missed: every Slack
// turn resolved its sender through a peer the router no longer had, so messages
// arrived, answered 200, and produced nothing. A literal in four files cannot
// be renamed once.
//
// It lives HERE, beside the row that declares the app, rather than in
// client/<app>, because that package is generated and gitignored — importing it
// does not compile on a clean checkout.
const Provider = "provider"

// Platform is the build-and-deploy app's peer name, and Agent the agent app's.
// Same rule as Provider above: apps/git reaches the first and apps/sandbox the
// second, and both did it by literal until a test went looking.
const (
	Platform = "platform"
	Agent    = "agent"
	Auto     = "auto"
	Research = "research"
	Social   = "social"
)

var Apps = []App{
	// Eager: owns persistent embedded NATS + JetStream TCP listener (:4222).
	{Name: "pubsub", Prefixes: []string{"/v1/pubsub"}, Eager: true, Embedded: true},
	// The second endpoint on pubsub's plane, and its own capability. A bucket holds
	// values and answers reads; nothing about it publishes or subscribes, so
	// key-value is not messaging and does not answer under messaging's name. It
	// rides the ONE embedded bus through the calls apps/pubsub exports (Bus, Org,
	// Qualify, Err) rather than running a second server — one process apart, zero
	// servers apart. NOT Eager: the endpoint is request-driven, it owns no listener
	// and no loop, and the plane it dials is another row's to start.
	{Name: "kv", Prefixes: []string{"/v1/kv"}, Embedded: true},
	// Lazy behind its Wire port: the host owns :9092 and the first Kafka
	// connection starts the adaptor (App.Wire).
	{Name: "kafka", Prefixes: []string{"/v1/kafka"}, Wire: 9092},
	// Lazy behind its Wire port, as kafka: the host owns :5672 and the first AMQP
	// connection starts the gateway (App.Wire).
	{Name: "amqp", Prefixes: []string{"/v1/amqp"}, Wire: 5672},
	{Name: "mq", Prefixes: []string{"/v1/mq"}, Embedded: true},
	{Name: "skills", Prefixes: []string{"/.well-known/agent-skills/:skill/SKILL.md", "/.well-known/agent-skills/:product/index.json", "/.well-known/agent-skills/index.json"}, Embedded: true},
	// Turn because allowance and ai read their ceilings here, over the plane, on
	// every completion a turn makes.
	{Name: "flag", Pkg: "flags", Prefixes: []string{"/v1/flag"}, Turn: true, Embedded: true},
	// Eager: core secret and master-key broker required at boot by sibling listeners and auth paths.
	{Name: "kms", Prefixes: []string{"/v1/kms"}, Eager: true},
	// One store, three signals, one root: the logs and traces endpoints fold under
	// /v1/metrics (HIP-1241), so the capability's routes are all under its own
	// name. The code moved with them — github.com/hanzoai/metrics is retired and
	// its endpoint now ships in github.com/hanzoai/o11y/metrics — but the capability
	// did not: a shared module is shared code, not a second owner of the address.
	{Name: "metrics", Prefixes: []string{"/v1/metrics"}, Embedded: true},
	{Name: "ingress", Prefixes: []string{"/v1/ingress"}, Embedded: true},
	{Name: "account", Prefixes: []string{"/v1/account"}, Embedded: true},
	// The three root /.well-known documents are named EXACTLY, one prefix each, and
	// naming them at all is new: OIDC discovery and JWKS live at the ISSUER root by
	// spec (RFC 8414 / OIDC Discovery 1.0), so while iam was relayed the only thing
	// it could declare here was /.well-known/*, which would have taken the whole
	// subtree from skills and from anything else that ever lands under it. A
	// composed child declares the addresses its router actually holds, so the host can
	// route the three and nothing more. They were in manifest/router_test.go's
	// `unreachable` ledger until now — a relying party's FIRST call, reaching no app.
	//
	// An organization's issuer is `<origin>/<org>`, so its discovery and key set are
	// `/:org/.well-known/...`; the literal `.well-known` bounds the root parameter.
	//
	// Turn because every key a child resolves is answered here, the key on each
	// model call a turn makes among them, and a resolve that waits past five
	// seconds is cached as anonymous for a minute (auth_apikey.go).
	{Name: "iam", Prefixes: []string{"/.well-known/jwks", "/.well-known/jwks.json", "/.well-known/oauth-authorization-server", "/.well-known/openid-configuration", "/:org/.well-known/jwks", "/:org/.well-known/jwks.json", "/:org/.well-known/openid-configuration", "/login/oauth", "/v1/iam"}, Turn: true, Embedded: true},
	// One prefix for the org's Base, because everything it serves is under it now.
	// The table wire used to need a second one at /rest/v1, outside /v1 by a REST
	// client's convention rather than by ours; Base moved it beneath the mount
	// prefix, so it is /v1/base/rest/{collection} and this row covers it.
	{Name: "base", Prefixes: []string{"/v1/base", "/v1/waitlist"}, Embedded: true},
	// One prefix, which is the whole point of the name. The Sentry product face
	// answers at /v1/o11y/sentinel and the query-progress read at
	// /v1/o11y/query_progress — both folded in the module (v1.5.67), the second
	// onto the HTTP twin it always shared a handler with, so a websocket Upgrade
	// and a long poll are one address in two protocols. The public status
	// document was the third, and it is cloud's own route at /v1/o11y/summary —
	// apps/o11y/summary.go.
	// Eager (Embedded in-process): owns persistent OTLP/ZAP ingest listeners (:4317-:4319) and event-sentinel consumer.
	{Name: "o11y", Prefixes: []string{"/v1/o11y"}, Eager: true, Embedded: true},
	{Name: "authz", Prefixes: []string{"/v1/authz/check", "/v1/authz/health", "/v1/authz/policies", "/v1/authz/readyz"}, Embedded: true},
	// ONE ROOT. As "/v1" this row was the fleet's route of last resort: every path
	// no app named deeper — the whole OpenAI-compatible surface among them — landed
	// on commerce and answered its 404. The "/v1" remainder is ai's row now, at the
	// tail, and commerce claims exactly the address it is named for.
	//
	// It held twenty-three more prefixes until the /v1/billing family became
	// billing's (the row below) and the tenant-admin read came in from /_. Every one
	// of those was a leaf of somebody else's address that commerce happened to
	// answer, and each had to be named here for the same reason: unclaimed, a path
	// falls to ai's bare "/v1" remainder, whose prepaid balance gate would make
	// filling a basket — or topping up — require the balance the act exists to
	// create. Naming them was right while commerce served them. Nothing is dropped
	// by removing them, because nothing behind them is commerce's any more.
	//
	// The merchant nouns are LEAVES, not roots (HIP-1220 §1): cart, catalog,
	// payments, plans, store, the storefront resources and the processor webhook
	// intake all answer under /v1/commerce, so one claim covers them all.
	//
	// This is NOT commerce.Prefixes imported (that would re-fatten the host): the
	// app states its fail-closed set once (apps/commerce/mount.go); this row states
	// what the ROUTER may hand it, and router_test.go's oracle keeps the two honest.
	// One prefix, because a capability answers at its own name (HIP-0139 §3).
	// The merchant nouns are LEAVES: cart, catalog, payments, plans and store each
	// answer under /v1/commerce, so this row names them nowhere — one claim covers
	// them all. Those five used to be five top-level rows here, and each was here
	// for one reason: unclaimed, a path falls to ai's bare "/v1" remainder, whose
	// prepaid balance gate would make filling a basket require the balance the
	// basket exists to create.
	//
	// The twenty /v1/billing leaves that used to sit beside them are gone too, and
	// that is the second half of the same rule: /v1/billing is BILLING's address
	// (HIP-0018, HIP-1220 §2), so commerce keeps the store and publishes the plane
	// operations that answer from it while billing owns the endpoint. A row here is
	// what the ROUTER may hand an app, so vacating those leaves is what actually
	// moves the address — leaving one behind would keep delivering a billing
	// question to the app that no longer publishes it.
	// Turn because commerce answers the prepaid gate on every billed turn, and
	// the gate gives it ten seconds. A lazy commerce is stopped after fifteen
	// idle minutes and started again by the first question that needs it, and
	// on a busy host that start alone outlasts the budget: the question fails
	// closed, the run is refused, and the asker sees a turn that said nothing.
	// The first Slack message after every quiet spell failed exactly this way.
	// A gate that can be asked at any moment has to be standing before the ask.
	//
	// The two well-known files are the discovery documents of the agent checkout
	// protocols commerce serves (apps/commerce/agentic.go, HIP-1223): ACP's and UCP's
	// specifications put them at the origin, not under /v1. Commerce answers each only
	// when its operator configured the protocol, and 404 otherwise, which is what the
	// console's catch-all answered before; unrouted, a configured protocol could never
	// be discovered. apps/commerce TestTheProtocolDocumentsAreRoutedToCommerce holds
	// this list to the one commerce serves.
	{Name: "commerce", Prefixes: []string{"/.well-known/acp.json", "/.well-known/ucp", "/v1/commerce"}, Turn: true, Embedded: true},
	// s3 is the S3 DATA plane (buckets, objects, health). It shared this root
	// with provisioning, which PROVISIONS an s3 resource: both rows once read
	// "/v1/s3" — one prefix, two owners — so whichever mounted first took the
	// other's routes with it. Allocation has since folded under its own name, so
	// the two no longer meet and only this row answers here.
	//
	// The app answered to "storage" until the address took the name back. Every
	// route it has ever served is under /v1/s3, s3 is a word HIP-0139 §2.5 admits
	// and the one every client already speaks, and a package called one thing
	// while its whole surface says another is the pair §7.3 closes by rename.
	// Eager (Embedded in-process): control-plane surface (/v1/s3/*) over S3_ADMIN_ENDPOINT / S3_ZAP_ENDPOINT; opt out via CLOUD_S3_BIN for standalone embedded object store.
	{Name: "s3", Prefixes: []string{"/v1/s3/buckets", "/v1/s3/health", "/v1/s3/lab-nodes", "/v1/s3/lab-backups"}, Eager: true, Embedded: true},
	// space is where work lives: drives, folders and the files in them. It is the
	// PRODUCT over the same backend s3 is the raw plane for — one bucket per
	// (org, space), a drive as the first key segment inside it — so the two are
	// siblings and not layers, and neither is reachable through the other's
	// address. ONE prefix, because every route it serves is under it.
	{Name: "space", Prefixes: []string{"/v1/space"}, Embedded: true},
	// provisioning allocates a store of one of seven kinds and hands back its
	// connection: one act, one store, one address (HIP-1164 §2). The row carried
	// three further roots — /v1/s3, /v1/search/query and /v1/vector — that no route
	// behind it ever registered. A routing claim with nothing behind it only takes
	// the root from the app that does answer there, so they are gone. The admin
	// prefix is the operator's whole-backend view of the vector store it allocates
	// into (apps/provisioning/inventory.go).
	{Name: "provisioning", Prefixes: []string{"/v1/admin/provisioning", "/v1/provisioning"}, Embedded: true},
	// The customer's money endpoint owns its whole root now. It held three leaves —
	// balance, ledger, usage — beside twenty of commerce's, because the two split
	// the address and neither claimed the stem: an unnamed leaf falls to ai's bare
	// "/v1" remainder and answers ai's 404, which is indistinguishable from an
	// unmounted route, so every leaf either app served had to be spelled out.
	// HIP-0018 carries `capability: billing`, so the root is this app's; the
	// merchant half answers the same questions over the internal plane from the
	// store it still owns, and the bare stem is finally somebody's.
	{Name: "billing", Prefixes: []string{"/v1/billing"}, Embedded: true},
	// The free lane's ceiling: how much of OUR compute a caller with no money may
	// take. The paid lane's ceiling — how fast a caller may burn their OWN money —
	// used to sit beside it as `rollingcap`, and it is not a row any more. It
	// answered no path, opened no store and installed a hook in the `ai` module,
	// so the only process it could ever take effect in is ai's own; it lives in
	// apps/ai/cap.go, where the gate that reads it runs.
	//
	// Turn because ai asks it on every completion, and only over the plane.
	{Name: "allowance", Prefixes: []string{"/v1/allowance"}, Turn: true, Embedded: true},
	// ONE PREFIX, because every route this app serves is now under it (HIP-0139
	// §3.1). It used to name six families of /v1/platform beside seven flat roots —
	// /v1/builds, /v1/environments, /v1/pipelines, /v1/releases, /v1/run, /v1/runner
	// and /v1/git-webhook — and the six were spelled out only because projects held
	// /v1/platform/sites and the two rows had to be separated by specificity.
	// projects no longer claims anything under here, so the subtree has one owner
	// and the row says so once.
	//
	// Push-to-deploy has no inbound webhook. A push into this host's own git server
	// (apps/git) fires the builder in-process over the plane; a repository whose
	// canonical home is GitHub is delivered by the Hanzo Platform GitHub App to
	// /v1/provider/github/webhook. platform holds the builder and receives nothing.
	// /v1/build is the build door, and it is listed HERE because an app serves
	// only what its prefixes name (cmd/cloud zip.Load). Registered inside this
	// app and absent from this line, the route existed and answered nowhere:
	// every delegated build in the estate was refused 404 for two days while
	// the served document went on advertising the door.
	// Eager: runs continuous cluster build reconciler, runner queue, and compute meter loops.
	{Name: "platform", Prefixes: []string{"/v1/platform", "/v1/build", "/v1/admin/platform"}, Eager: true, Embedded: true},
	// Lazy (Embedded in-process): plane activity accounting keeps external site-edge and console instances warm without eager pinning.
	{Name: "project", Pkg: "projects", Prefixes: []string{"/v1/project"}, Embedded: true},
	{Name: "dns", Prefixes: []string{"/v1/dns"}, Embedded: true},
	{Name: "domain", Prefixes: []string{"/v1/domain"}, Embedded: true},
	{Name: "prompt", Prefixes: []string{"/v1/prompt"}, Embedded: true},
	// The coding endpoint answers at /v1/agent/coding. A coding run IS an agent run:
	// the engine is in this process because it needs the live session store the
	// run streams into, the durable workflow engine and the in-memory mailbox a routed
	// run is handed through — all three of which are agents' — so there is no store
	// boundary to split on and nothing left to give /v1/coding a root of its own.
	//
	// The conversation surface is /v1/agent/chat, under this root rather than
	// beside it. It was a second root for as long as hanzoai/agent registered its
	// four routes at one literal path; v1.0.6 takes the address from the composer
	// (hz.MountAt), and the round answers at a sub-path because POST /v1/agent is
	// already the typed create. One name, one root (HIP-1210).
	//
	// Eager+Turn (Embedded in-process): owns parked coding-run wake timers and credit-added bus listener (apps/coding/park.go), plus turn execution.
	{Name: "agent", Pkg: "agents", Prefixes: []string{"/v1/agent"}, Turn: true, Eager: true, Embedded: true, Grace: 150 * time.Second},
	// A codebase's environment: its install script, its start command and the
	// secrets it exports, applied by a sandbox coding run after its clone and
	// before its agent. Its own row because it is its own store and its own name
	// (HIP-0139 §3); the run asks it over the plane.
	//
	// Turn because every sandbox coding run asks it before its agent starts.
	{Name: "environment", Prefixes: []string{"/v1/environment"}, Turn: true, Embedded: true},
	{Name: "link", Prefixes: []string{"/v1/link"}, Embedded: true},
	{Name: "wallet", Prefixes: []string{"/v1/wallet"}, Embedded: true},
	{Name: "x402", Prefixes: []string{"/v1/x402"}, Embedded: true},
	{Name: "deploy", Prefixes: []string{"/v1/deploy/account/can-i", "/v1/deploy/applications", "/v1/deploy/callback", "/v1/deploy/clusters", "/v1/deploy/gitops", "/v1/deploy/health", "/v1/deploy/live", "/v1/deploy/login", "/v1/deploy/logout", "/v1/deploy/projects", "/v1/deploy/reconcile", "/v1/deploy/release", "/v1/deploy/session/userinfo", "/v1/deploy/settings", "/v1/deploy/stream/applications", "/v1/deploy/version"}, Embedded: true},
	{Name: "function", Pkg: "functions", Prefixes: []string{"/v1/function"}, Embedded: true},
	// THE BOARD: projects, the work items on them, the filters that make a board.
	// A row here IS a task, so the address is the word — singular, like /v1/tool
	// and /v1/team. It answered at /v1/todo, beside a /v1/tasks that was the
	// durable engine, which is one concept under two words and one word over two
	// planes. The engine is /v1/workflow now.
	//
	// Turn because a coding run files its issue here as it starts.
	{Name: "task", Prefixes: []string{"/v1/task"}, Turn: true, Embedded: true},
	{Name: "template", Prefixes: []string{"/v1/template"}, Embedded: true},
	{Name: "blueprint", Prefixes: []string{"/v1/blueprint"}, Embedded: true},
	{Name: "framework", Prefixes: []string{"/v1/framework"}, Embedded: true},

	{Name: "knowledge", Prefixes: []string{
		"/v1/knowledge",
		"/v1/memory/search",
		"/v1/memory/commits",
		"/v1/memory/audit",
		"/v1/memory/receipts",
		"/v1/memory/injections",
		"/v1/memory/compiled",
		"/v1/memory/mif",
	}, Embedded: true},
	// graph is the assertion plane: entities, the relations between them, and
	// who asserted each one when. It owns /v1/graph outright. GA: it carries
	// retention (HIP-1198), which was the one thing holding it back.
	{Name: "graph", Prefixes: []string{"/v1/graph"}, Embedded: true},
	{Name: "help", Prefixes: []string{"/v1/help"}, Embedded: true},
	{Name: "patrol", Prefixes: []string{"/v1/patrol"}, Embedded: true},
	{Name: "content", Prefixes: []string{"/v1/content"}, Embedded: true},
	// Eager: runs persistent webhooks-dispatch JetStream consumer with no HTTP wake trigger.
	{Name: "webhook", Prefixes: []string{"/v1/webhook"}, Eager: true, Embedded: true},
	{Name: "ml", Prefixes: []string{"/v1/ml/health", "/v1/ml/models"}, Embedded: true},
	// risk owns /v1/risk OUTRIGHT — the per-organisation model plane that decides
	// AND learns. It shares no prefix with the row above: `ml` is model SERVING
	// (InferenceServices, predict) and it is live with customers on it, so the two
	// products are two names. This row used to list /v1/ml leaves, which would have
	// made /v1/ml/models mean "models you serve" and "models that learn" at once.
	//
	// One row and not two, and that is the sharpest structural fact here: the model
	// is IN-PROCESS MUTABLE STATE (per-tenant mass counters). A row is a BINARY, so
	// if one process learned and another scored, the two would hold different
	// counters and answer one question two ways — with no error and no log. One
	// owner of the state, one row.
	//
	// label is the GROUND-TRUTH plane: what turned out to be fraud, who said so,
	// and when they could first have said it.
	//
	// It answers at its OWN name. It used to answer under /v1/risk, on the reading
	// that the address was the product — openapi.Product took an operation's product
	// off the first /v1 segment — so ground truth had to sit inside the risk address
	// to be counted part of the risk product. HIP-0139 §4.1 retires that reading:
	// the tag is the app that SERVES the operation, so grouping no longer rides the
	// address and the address is free to say who owns the store. Three capabilities
	// left /v1/risk in that move; risk keeps its own scoring surface.
	//
	// It is its own subsystem rather than a leaf of the decision plane because its
	// WRITERS are mostly not that plane — commerce adjudicates the dispute, the
	// compliance face closes the case, an analyst files the review — and its record
	// is a compliance record with a retention clock of its own. A separate row also
	// means a separate per-tenant file, so no second process ever opens the
	// decision plane's single-writer store.
	{Name: "label", Prefixes: []string{"/v1/label"}, Embedded: true},
	// reference is the LOOKUP DATA a decision consults and cannot derive:
	// disposable-email domains, datacentre and Tor ranges, issuer prefixes, and how
	// current the designation lists the screening engine holds are. It owns two
	// stores — the tenant's overrides file and the Hanzo-maintained baseline tables
	// nothing else writes — so it is its own capability, and it answers at its own
	// name for the reason the label row above states.
	{Name: "reference", Prefixes: []string{"/v1/reference"}, Embedded: true},
	// /v1/risk/health is this app's own REAL probe (OwnsHealth), which the generic
	// always-ok liveness route would otherwise shadow.
	// dataset is the RECORD of what a model was fitted on: a versioned, immutable
	// snapshot of one tenant's own event surface. It owns hanzo.risk_dataset and
	// hanzo.risk_row outright — those table names are store facts and stayed put
	// when the address came home, for the reason the label row above states. The
	// rows here feed the risk model, which learns in-process from the org's own
	// events, and never KServe.
	//
	// It is its own subsystem rather than a leaf of the decision plane because it
	// shares no state with a scorer — no in-memory model, no ring, no single-writer
	// file — and its tenant boundary is a different value: risk holds an in-process
	// per-org model, this holds a qualified `<brand>/<org>` KEY into a columnar
	// store. One package holding two tenancy models is the shape a privilege bug
	// grows in, so they are two rows claiming two disjoint roots, and zip refuses
	// two owners for one prefix at compose time.
	{Name: "dataset", Prefixes: []string{"/v1/dataset"}, Embedded: true},
	{Name: "usage", Prefixes: []string{"/v1/usage"}, Embedded: true},
	// It sat inside usage's prefix and answered under usage's name. The two are
	// two capabilities — leaderboard keeps the opt-in store, usage keeps none —
	// so it took its own name rather than folding into that one. The backfill is
	// the SuperAdmin view of this capability and lives where those live.
	{Name: "leaderboard", Prefixes: []string{"/v1/admin/leaderboard", "/v1/leaderboard"}, Embedded: true},
	// Eager because the email drip runs here: its schedule and worker live in this
	// child's own durable engine (apps/marketing/drip.go), so a step comes due only
	// while the child is up, and a lazy one sends nothing until somebody asks. The
	// operator's report on every org's sequences is the SuperAdmin view of this
	// capability and lives where those live.
	{Name: "ad", Prefixes: []string{"/v1/ad", "/v1/ads"}, Embedded: true},
	{Name: "campaign", Prefixes: []string{"/v1/campaign"}, Embedded: true},
	{Name: "validator", Prefixes: []string{"/v1/validator"}, Embedded: true},
	// Unified social capability: /v1/channel and /v1/post are the two domain nouns
	// over social's single account + post store (HIP-0139 §7.2).
	{Name: "social", Prefixes: []string{"/v1/social", "/v1/channel", "/v1/post"}, Embedded: true},
	{Name: "standing", Prefixes: []string{"/v1/standing"}, Embedded: true},
	// The INGESTION endpoint is load-bearing, not decorative: apps/event/event.go's
	// `endpoints` table serves /v1/event, and every beacon the products emit lands on it.
	// Listing only the read endpoints (as this row did) sent every write to commerce's
	// bare "/v1" catch-all, which does not serve them — 405, silently, for every event
	// in the fleet. The row was harmless while each app called its own routes(); it
	// became the router when the mega-build died, so a missing prefix is now an outage.
	//
	// "/v1/event" is the ONE canonical ingest endpoint — the product, team, PostHog
	// and Sentry-envelope wires ALL arrive on it, dispatched by SHAPE — and it is
	// the address this app is now NAMED for. It answered to analytics and served six
	// stems; the ingest endpoint is the one every client hard-codes (@hanzo/event's
	// EVENT_PATH, the hosted tag, HIP-0132's one telemetry ingest), so HIP-0139 §7.3
	// gives the app that word and §3.1 folds the rest under it, byte-identically for
	// the endpoint itself:
	//
	//	/v1/analytics/{overview,timeseries,top,health} -> /v1/event/…
	//	/v1/errors                                     -> /v1/event/errors
	//	/v1/insights/{events,health}                   -> /v1/event/insights/…
	//	/v1/replay                                     -> /v1/event/replay
	//	/v1/event.js                                   -> /v1/event/tag.js
	//
	// The tag move is the one that costs: ".js" is part of a single segment rather
	// than a child of it, so "/v1/event.js" could never be a child of the ingest
	// endpoint's prefix and had to be its own row — and unclaimed it fell to ai's bare
	// "/v1", a 404 that reads to a browser as a broken script tag. As a real child
	// it needs no row, and the price is every page that embedded the old src and is
	// never re-embedded. No alias: §7 has no fourth way.
	//
	// The PostHog wire's own path stays gone: insights.hanzo.ai's /e, /batch and
	// /capture rewrite onto /v1/event, so no caller moved, and "/v1/insights/e" is
	// not claimed here — a prefix is a claim that this app ANSWERS the path, and the
	// endpoint is retired (retiredEndpoints, apps/event/endpoints_test.go), and so is
	// the /v1/todo alias this app once squatted — the board answers at /v1/task and
	// no row claims the old spelling.
	// /v1/admin/event is the operator's read of one person's events, visits and
	// recordings (apps/event/admin.go); it precedes admin's /v1/admin row, so it wins.
	{Name: "event", Prefixes: []string{"/v1/event", "/v1/admin/event"}, Embedded: true},
	// The CI half of the delivery plane, beside /v1/deploy and /v1/git. It
	// answers head ─build─▶ built ─pin─▶ declared ─reconcile─▶ running, a line
	// that spans all three, so it belongs on the same host and the same identity
	// rather than behind a gate of its own — where a valid hanzo.ai bearer got a
	// bare 401. The surface itself stays in hanzo.ai/ci, which is deployed
	// standalone too; apps/ci mounts it rather than forking it.
	{Name: "ci", Prefixes: []string{"/v1/ci"}, Embedded: true},
	// TWO ROOTS, because git answers two audiences with two credentials.
	// /v1/git is the control surface a person or an agent calls, behind the
	// org a request carries. /v1/runner is the runner daemon's wire — five
	// operations a machine calls holding a token it was minted at registration,
	// meeting none of the principal middleware. Same app, because a run and the
	// daemon that executes it are one subsystem and one store; separate roots,
	// because a poll loop must not sit behind a gate designed for a session.
	{Name: "git", Prefixes: []string{"/v1/git", "/v1/runner", "/v1/admin/git"}, Embedded: true},
	// Lazy: periodic reconcile scheduler is disabled by default (CLOUD_SYNC_RECONCILE_INTERVAL); webhook and manual triggers wake on demand.
	{Name: "sync", Prefixes: []string{"/v1/sync"}, Embedded: true},
	{Name: "compute", Prefixes: []string{"/v1/compute", "/v1/gpus"}, Embedded: true},
	{Name: "captable", Prefixes: []string{"/v1/captable"}, Embedded: true},
	{Name: "code", Prefixes: []string{"/v1/code"}, Embedded: true},
	// lsp answers at its OWN root. code and lsp are two reads of one repository
	// — code is the static index, lsp the live language server that resolves
	// through dependencies — and that makes them SIBLINGS, each at the address
	// its own name spells (HIP-0139 §3.1). lsp is a §2.5 word, so it needs no
	// argument to be one. It used to sit under /v1/code, which read as one home
	// for code intelligence and was an address answered by an app not named in
	// it; the two are cross-referenced instead, which is what a reader actually
	// follows. Adjacency in this list is documentation.
	{Name: "lsp", Prefixes: []string{"/v1/lsp"}, Embedded: true},
	// This row held "/v1/edge/nodes" — a top-level name for something that was never a
	// product. Four unrelated things wore "edge": the on-device inference runtime
	// (hanzoai/edge, a binary a customer runs on their own machine, so it has no cloud
	// prefix and never should), the public catalogue cache, the gateway's policy role,
	// and THESE — ZT fabric edge-routers, which are the nodes of an overlay network and
	// are now addressed as such at "/v1/network/routers". A prefix belongs to a product
	// a customer calls, so "edge" gets none: /v1/edge 404s at every depth, and that is
	// the right answer rather than a missing product.
	//
	// The app was called zt and answered on two stems, /v1/network and /v1/mesh.
	// "zt" abbreviates the UPSTREAM controller and is not a word anyone says for the
	// thing, so HIP-0139 §7.3 renames the app to the address's word — singular by
	// §2.2, because an org has one overlay — and §3.1 folds the second stem under
	// it: a mesh row IS an edge service of this network, exactly as an edge-router
	// is one of its nodes. ONE name now, and plugin/network states no Prefixes: this
	// row is its bound. The second prefix is the operator's own view of the same
	// capability (HIP-0139 §3.2), where a SuperAdmin issues, reads and revokes the
	// invite codes that let a person in (apps/network invites_admin.go), as
	// marketing's operator view is /v1/admin/marketing.
	{Name: "network", Prefixes: []string{"/v1/admin/network", "/v1/network"}, Embedded: true},
	{Name: "share", Prefixes: []string{"/v1/share"}, Embedded: true},
	// Who conceived what, and when the machine was asked to write it: the server
	// orders and stamps every record, so the sequence is evidence, not a draft.
	{Name: "patent", Prefixes: []string{"/v1/patent"}, Embedded: true},
	// Forms (github.com/hanzoai/form): defined once, answered at a public address,
	// every response routed to the event plane, the CRM, mail and webhooks. The
	// platform's settings of forms answer at the operator's depth beside it.
	{Name: "form", Prefixes: []string{"/v1/form", "/v1/admin/form"}, Embedded: true},
	// Product reviews from verified buyers: a storefront shows a product's
	// published reviews, and a buyer sends one, proving the purchase against the
	// store the org connected. Every review waits for an org admin to publish it.
	{Name: "review", Prefixes: []string{"/v1/review"}, Embedded: true},
	// Two subtrees. The trust centre a data room backs is a PRODUCT any org runs,
	// so its platform roster — the one cross-tenant read, refused to anyone who is
	// not a SuperAdmin — answers at the operator's depth beside the tenant surface.
	{Name: "dataroom", Prefixes: []string{"/v1/dataroom", "/v1/admin/dataroom"}, Embedded: true},
	{Name: "explorer", Prefixes: []string{"/v1/explorer"}, Embedded: true},
	// Chain data of a different kind, and its own capability rather than a second
	// face on explorer's: explorer answers how far an INDEXER has caught up and what
	// the oracles publish, while this answers what is deployed on each chain and what
	// its market maker amounts to. Two questions, two stores of truth upstream, two
	// names. Both are reads of a public ledger and neither owns any chain state.
	{Name: "market", Prefixes: []string{"/v1/market"}, Embedded: true},
	{Name: "security", Prefixes: []string{"/v1/security"}, Embedded: true},
	{Name: "cyber", Prefixes: []string{"/v1/cyber"}, Embedded: true},
	// Two planes over one store: the org surface at the app's name, and the
	// per-user connector plane at the owner's noun. Both are named because an app
	// serves only what its prefixes name.
	//
	// Turn because a Slack event lands here and Slack wants its answer inside
	// three seconds, and because every turn asks it who is speaking and sends its
	// reply through it.
	{Name: "provider", Prefixes: []string{"/v1/provider", "/v1/connection"}, Turn: true, Embedded: true},
	// The browser tag config is served by the projects app, which holds both the
	// handler and the project store it reads (apps/projects/tags.go); it is under
	// that app's prefix, so this row does not name it. A prefix must be claimed
	// exactly once — two apps claiming one panics the host build.
	// Eager: runs persistent destination JetStream consumer on the event plane with no HTTP wake trigger.
	{Name: "destination", Prefixes: []string{"/v1/destination"}, Eager: true, Embedded: true},
	// Hanzo Edge: provider-agnostic CDN & edge cache control plane (/v1/edge),
	// configurable across edge providers via KMS; DNS stays on /v1/dns.
	{Name: "edge", Prefixes: []string{"/v1/edge"}, Embedded: true},
	{Name: "cloudflare", Prefixes: []string{"/v1/cloudflare"}, Embedded: true},
	{Name: "sbom", Prefixes: []string{"/v1/sbom"}, Embedded: true},
	// The collaborator lanes — the Y.js WebSocket and the markup snapshot RPC — are
	// branches of /v1/team now. They answered at a bare /collaborator, app-level
	// because the Team front derives both from COLLABORATOR_URL rather than from the
	// /v1/team base; unnamed here they fell past every prefix to the console the host
	// serves at "/", so the collaborative editor got the HTML shell and the typed RPC
	// reached no app at all. Under one prefix that cannot happen again, and the front
	// names the new address in the one config value it already reads.
	// /v1/admin/team is the operator's cross-org directory of the spaces this app
	// stores (apps/team/admin.go); it precedes admin's /v1/admin row, so it wins.
	{Name: "team", Prefixes: []string{"/v1/team", "/v1/admin/team"}, Embedded: true},
	// One prefix, because the call client is not here any more: it is its own
	// image on its own host (ghcr.io/hanzoai/meet at meet.hanzo.ai) and this row
	// used to claim /meet for the //go:embed copy. What is left is the whole
	// /v1/meet subtree rather than its leaves — naming each leaf was a list that
	// had to be edited every time a route was added, and an unnamed leaf falls to
	// whichever row holds the bare remainder.
	{Name: "meet", Prefixes: []string{"/v1/meet"}, Embedded: true},
	// Turn because a sandbox reads its runtime here, over the plane, on every
	// lease a coding run takes.
	{Name: "settings", Prefixes: []string{"/v1/settings"}, Turn: true, Embedded: true},
	{Name: "pref", Prefixes: []string{"/v1/pref"}, Embedded: true},
	// Linked devices: /v1/devices is the one registry of every endpoint holding an
	// Ed25519 key — a person's desktop, phone, tablet, browser extension and CLI,
	// and the org's fleet nodes.
	{Name: "devices", Pkg: "device", Prefixes: []string{"/v1/devices"}, Embedded: true},
	// Eager: core auth OTP and sign-in code delivery path called by IAM at boot and login.
	{Name: "notify", Prefixes: []string{"/v1/notify"}, Eager: true, Embedded: true},
	// Mail as its own capability: verify an address, send through the org's own SES or
	// SendGrid account, read a message's delivery status. notify sends to whatever
	// channel a code or an alert needs; this is the address a person's mail lives at.
	{Name: "email", Prefixes: []string{"/v1/email"}, Embedded: true},
	// Turn because every chat turn runs here, and it is reached only over the
	// plane, which the host never sees.
	{Name: "transport", Prefixes: []string{"/v1/transport"}, Turn: true, Embedded: true},
	{Name: "gateway", Prefixes: []string{"/v1/gateway"}, Embedded: true},
	{Name: "entitlement", Prefixes: []string{"/v1/entitlement"}, Embedded: true},
	// The three file addresses used to be roots of their own — /v1/upload,
	// /v1/download, /v1/files — because that is the shape the LibreChat code
	// interpreter's clients compose. They compose them off a CONFIGURABLE base,
	// so the fold costs a base-URL change and no wire change: a session's files
	// are the session's, and the session is exec's.
	{Name: "exec", Prefixes: []string{"/v1/exec"}, Embedded: true},
	// Turn, all three, because a turn calls them as tools: a coding run leases
	// its machine from sandbox, and a question about the world is answered by
	// searching and then reading the pages that come back.
	// /v1/dev is a person's Dev server in a sandbox cell: the sandbox's own, not an app.
	{Name: "sandbox", Prefixes: []string{"/v1/sandbox", "/v1/dev"}, Turn: true},
	{Name: "websearch", Prefixes: []string{"/v1/websearch"}, Turn: true, Embedded: true},
	// The Web Bot Auth key directory is named exactly, as iam's documents are: crawl
	// signs every page it fetches and publishes the keys it signs with (#423).
	{Name: "crawl", Prefixes: []string{"/.well-known/http-message-signatures-directory", "/v1/crawl"}, Turn: true, Embedded: true},
	// Beside the two surfaces that read the web, because it measures the same web
	// one layer up: websearch asks what a query returns, crawl reads one page, and
	// seo asks what a phrase is worth and where a domain places for it.
	{Name: "seo", Prefixes: []string{"/v1/seo"}, Embedded: true},
	{Name: "index", Prefixes: []string{"/v1/index"}, Embedded: true},
	{Name: "catalog", Prefixes: []string{"/v1/catalog"}, Embedded: true},
	// The product TAXONOMY — categories, tags and display order — beside catalog
	// rather than inside it, and beside commerce rather than inside it. catalog is
	// the deployed-sites corpus and commerce's `product` is a priced SKU; this is
	// navigation copy, most of which is not purchasable and has no price.
	{Name: "taxonomy", Prefixes: []string{"/v1/taxonomy"}, Embedded: true},
	{Name: "world", Prefixes: []string{"/v1/world"}, Embedded: true},
	{Name: "worlds", Prefixes: []string{"/v1/worlds"}, Stage: Alpha, Embedded: true},
	// web3 is named for the domain and serves none of it under /v1/web3, so the
	// /v1/<name> default would cover nothing it registers — the apps/plan defect.
	// The three prefixes are its whole surface (chains, rpc, tokens).
	{Name: "web3", Prefixes: []string{"/v1/web3"}, Embedded: true},
	// A bot RUN and the relay to the executor that drives it — two route families
	// under one prefix:
	//
	//	/v1/bot/runs[/{runId}/stop]  the run control plane
	//	/v1/bot/runtime/*            @hanzo/bot's own ops paths, relayed
	//
	// The relay's greedy wildcard sits under its own segment. It was
	// app.All("/v1/bot/*") once, one specificity rule away from swallowing every
	// sibling above it.
	{Name: "bot", Prefixes: []string{"/v1/bot"}, Embedded: true},
	// The MACHINES, which are not a kind of bot. A node dials in over a socket and
	// is asked to run commands it declared it can run; a bot run is a task the
	// executor drives on a surface it rents. Two stores, two addresses, two names
	// — HIP-0139 §7.2, which permits a split along a store boundary and only
	// there: the node plane's is the presence registry over Hanzo KV, the run
	// plane's is the executor's own, and neither reads the other's.
	{Name: "node", Prefixes: []string{"/v1/node"}, Embedded: true},
	{Name: "author", Prefixes: []string{"/v1/admin/author", "/v1/author"}, Embedded: true},
	{Name: "audit", Pkg: "auditlog", Prefixes: []string{"/v1/audit"}, Embedded: true},
	{Name: "affiliate", Prefixes: []string{"/v1/admin/affiliate", "/v1/affiliate"}, Embedded: true},
	{Name: "esign", Prefixes: []string{"/v1/esign"}, Embedded: true},
	// search is the QUERY surface — hybrid keyword+semantic over the org's own
	// corpora at POST /v1/search — and, since product dissolved into the two
	// capabilities that owned its roots, the Meilisearch inventory at
	// /v1/search/{indexes,stats}. Allocating a search index is a different act and
	// lives at /v1/provisioning/search.
	{Name: "search", Prefixes: []string{"/v1/search", "/v1/admin/search"}, Embedded: true},
	{Name: "eval", Prefixes: []string{"/v1/eval"}, Embedded: true},
	{Name: "benchmark", Prefixes: []string{"/v1/benchmark"}, Embedded: true},
	{Name: "research", Prefixes: []string{"/v1/research"}, Embedded: true},
	{Name: "science", Prefixes: []string{"/v1/science"}, Embedded: true},
	{Name: "zoo", Prefixes: []string{"/v1/zoo"}, Embedded: true},
	// train is ga for every org: a job on Hanzo's devices needs funds and a budget
	// and is stopped by the clock inside them (apps/train/money.go); the engine's
	// clients are a SuperAdmin's by their own check, not by a stage.
	// Capabilities (/v1/capabilities) are train's: an org's capability is taught
	// over train's store, kept in its bucket under its org key and installed in its
	// published set, and a store has one owner.
	{Name: "train", Prefixes: []string{"/v1/train", "/v1/capabilities"}, Embedded: true},
	{Name: "experiment", Prefixes: []string{"/v1/experiment"}, Embedded: true},
	{Name: "finance", Pkg: "books", Prefixes: []string{"/v1/finance"}, Embedded: true},
	{Name: "treasury", Prefixes: []string{"/v1/admin/treasury", "/v1/treasury"}, Embedded: true},
	// Eager for kms's reason: admin holds the deployment's one audit trail, and
	// every audited write in every process appends to it over the plane, so it is
	// up before the first write and never evicted. It also keeps the operator
	// console's first /v1/admin/me from waiting on a cold child.
	// analytics owns /v1/analytics (HIP-1405). It was first mounted by admin,
	// which the address ratchet refused: a route belongs under its owner's name.
	// Its own app makes the address and the binary that serves it agree.
	{Name: "analytics", Prefixes: []string{"/v1/analytics"}, Embedded: true},
	{Name: "admission", Prefixes: []string{"/v1/admission"}, Stage: Alpha, Embedded: true},
	// THE DURABLE ENGINE, and the address is the engine's own word: a run here is a
	// WORKFLOW made of ACTIVITIES. It answered at /v1/tasks, which said the same
	// thing twice — a task is the work item on the board at /v1/task — so one word
	// meant two planes and neither name was the thing. The Go module keeps its own
	// spelling (github.com/hanzoai/tasks): 55 go.mod files import it, and a module
	// path is not a surface.
	//
	// One prefix, because the studio is not here any more: it is its own image on
	// its own host (ghcr.io/hanzoai/admin-tasks at tasks.hanzo.ai) and this row used to
	// claim /tasks for the //go:embed copy. The studio still reads this surface
	// same-origin — the edge serves the bundle at that host's root and hands
	// /v1/workflow here, so one origin survives the split.
	//
	// Turn (Embedded in-process): runs platform cron schedules and /v1/admin/backup durable tasks.
	{Name: "workflow", Prefixes: []string{"/v1/workflow", "/v1/admin/backup"}, Turn: true, Embedded: true},
	{Name: "tel", Prefixes: []string{"/v1/tel"}, Embedded: true},
	// The address was already the word: the product is Hanzo Auto, the app has
	// always served one group at /v1/auto, and HIP-1063's front matter reads
	// capability: auto. Only the package name was out of step, so HIP-0139 §7.3
	// closes "/v1/auto automations" by renaming the app and moving no route. What
	// does NOT move with it: the store's sub name and the ledger product, both
	// still "automations", because both key rows already written (apps/auto/store.go,
	// apps/auto/auto.go Mount).
	//
	// Lazy (Embedded in-process): shares the embedded durable tasks engine (tasks-workflow); active jobs pin external runs until completion.
	{Name: "auto", Prefixes: []string{"/v1/auto"}, Embedded: true},
	// Hanzo Flow: canonical top-level /v1/flows plane, embedded in-process so
	// flow, auto, and workflow share the ONE embedded hanzoai/tasks engine
	// (tasks-workflow) rather than spawning a siloed tasks-flow engine.
	{Name: "flow", Prefixes: []string{"/v1/flows"}, Embedded: true},
	{Name: "engine", Prefixes: []string{"/v1/engine"}, Embedded: true},
	{Name: "registry", Prefixes: []string{"/v1/registry"}, Embedded: true},
	// The tool plane also serves the CALLER's own tools — its connectors, skills,
	// agents, and the external MCP servers it enabled — which are rows and could
	// never have been in a build-time catalogue. It used to be the fleet's single
	// "open" app for that reason, and zip refused a second. Nothing marks it now:
	// the host forwards the caller's OWN tools/list to EVERY subsystem, so each one
	// answers for this caller out of its own registry and its own rows, and being
	// asked per caller is no longer a privilege one app holds.
	// Its three views — skills, plugins and the org's external MCP servers — used
	// to be roots of their own. Each is the SAME registry narrowed, over rows this
	// app opens and no other does, so each folded under the plane rather than
	// splitting off an app that would share a store. The last fold vacates the
	// /v1/mcp root entirely: that address is the host's agent MCP server.
	// Turn (Embedded in-process): resolves org skills and external MCP servers before every coding run harness starts.
	{Name: "tool", Pkg: "tools", Prefixes: []string{"/v1/tool"}, Turn: true, Embedded: true},
	{Name: "marketplace", Prefixes: []string{"/v1/marketplace"}, Embedded: true},
	{Name: "referral", Prefixes: []string{"/v1/admin/referral/bonuses", "/v1/admin/referral/sweep", "/v1/referral"}, Embedded: true},
	{Name: "guide", Prefixes: []string{"/v1/guide"}, Embedded: true},
	{Name: "company", Prefixes: []string{"/v1/company"}, Embedded: true},
	{Name: "compliance", Prefixes: []string{"/v1/compliance"}, Embedded: true},
	// A DIFFERENT NOUN from the row above, and the two must never be merged.
	// compliance is the CUSTOMER's identity verification — KYC/KYB onboarding,
	// accreditation records and the evidence trail behind them. trust is THIS
	// organization's own control posture, published for a reviewer to read. One
	// is about who your customer is; the other is about how you run. They share
	// a vocabulary and nothing else, so they get two names and two prefixes.
	{Name: "trust", Prefixes: []string{"/v1/trust"}, Embedded: true},
	{Name: "legal", Prefixes: []string{"/v1/legal"}, Embedded: true},
	// W-9s and 1099s between the companies formed here. Beside legal, whose
	// e-signature it asks for the W-9 certification, and after company, which forms
	// the entities it serves.
	{Name: "tax", Prefixes: []string{"/v1/tax"}, Embedded: true},
	// An org as an economic principal: the composed read over company, tax, wallet
	// and agents, sanctions screening, the clearance a payer asks before it pays,
	// and the signed statement of which principal an agent answers to. After tax,
	// whose forms and rules it reads. Its code is apps/principals: sdk/principal
	// is the leaf the root and every app import for who the caller is, and a
	// served app imports the root, so the two cannot be one package.
	{Name: "principal", Pkg: "principals", Prefixes: []string{"/v1/principal"}, Embedded: true},
	{Name: "ask", Prefixes: []string{"/v1/ask"}, Embedded: true},
	{Name: "translate", Prefixes: []string{"/v1/translate"}, Embedded: true},
	// Everything a person made, from every product, in one index: Chat's images
	// and files, Dev's patches and reports, Studio's posters and renders, what a
	// workflow produced. Every product files its artifacts here, over the plane or
	// through /v1/library, so there is one asset store and it is this one.
	{Name: "library", Prefixes: []string{"/v1/library"}, Embedded: true},
	// Lazy: HTTP-initiated studio workflows pin the process via active durable job tracking until completion.
	{Name: "studio", Prefixes: []string{"/v1/studio"}, Embedded: true},
	// Eager: owns background reward feeder workers (usage, milestone, and post sweep loops in apps/reward/reward.go).
	{Name: "reward", Prefixes: []string{"/v1/admin/reward", "/v1/reward"}, Eager: true, Embedded: true},
	// Lazy: admin-only fault triage loop; durable JetStream stream retains unacked events until activated on demand.
	{Name: "triage", Prefixes: []string{"/v1/admin/triage"}, Embedded: true},
	// ai owns the /v1 REMAINDER: the OpenAI-compatible surface
	// (/v1/chat/completions, /v1/models, /v1/embeddings, /v1/responses,
	// /v1/audio/*, /v1/messages, …) is served by ai's own /v1/* catch-all
	// (hanzoai/ai mount), so whichever row holds "/v1" decides whether that
	// surface exists at all. Every deeper prefix above still wins; ai takes only
	// what nobody named.
	//
	// Vital, and the ONLY app that is: "/v1" is not one subsystem's prefix, it is
	// the product API's remainder, so a pod serving without ai answers 503 to
	// every model, completion and embedding call while its 111 siblings look
	// perfect. That is not a degraded deployment, it is one there is no reason to
	// route to — which is exactly what Vital says and all it says. The pod stays
	// up and keeps reporting why (App.Vital).
	//
	// Turn because every completion lands here, a turn's included.
	// ai answers "/v1", and the operator's view of it at "/v1/admin/ai" (HIP-0139 §3),
	// which outranks admin's "/v1/admin".
	// Vital+Turn (Embedded in-process): owns the /v1 inference remainder and gates host /readyz readiness.
	{Name: "ai", Prefixes: []string{"/v1", "/v1/admin/ai"}, Vital: true, Turn: true, Embedded: true},
	// zen serves only CO-RESIDENT: its mount is a Claim middleware on ai's router
	// (apps/zen), routing zen-SKU requests and Next()ing the rest. It therefore
	// routes NO prefix of its own — see App.Coresident. The row exists because
	// every plugin/<name> binary must have one (gen-app-cmds bijection).
	// Gates, not Prefixes: zen ROUTES nothing and WRAPS ai's "/v1". Stating it
	// here is what gives plugin/zen a grant to install the Claim on, without
	// re-making the routing claim that Coresident exists to remove.
	{Name: "plugins", Prefixes: []string{"/v1/admin/plugins"}, Embedded: true},
	// Governance: org-scoped DAOs over allowlisted noncritical parameters, with
	// Ed25519 member signatures, quorum, timelock and bounded emergency pauses.
	// Lazy: state lives in the canonical hanzo-sql/SQLite store and is opened on
	// the first governance request. No treasury custody or live treasury writes.
	{Name: "governance", Prefixes: []string{"/v1/governance"}, Embedded: true},
}
