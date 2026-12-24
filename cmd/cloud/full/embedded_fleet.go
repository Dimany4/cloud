// Copyright © 2026 Hanzo AI. MIT License.

package full

import (
	"context"
	"database/sql"
	"fmt"
	"hanzo.ai/authz/serve"
	"hanzo.ai/cloud/apps/account"
	"hanzo.ai/cloud/apps/ad"
	"hanzo.ai/cloud/apps/admission"
	"hanzo.ai/cloud/apps/affiliate"
	"hanzo.ai/cloud/apps/analytics"
	"hanzo.ai/cloud/apps/ask"
	"hanzo.ai/cloud/apps/auditlog"
	"hanzo.ai/cloud/apps/author"
	"hanzo.ai/cloud/apps/benchmark"
	"hanzo.ai/cloud/apps/blueprint"
	"hanzo.ai/cloud/apps/books"
	"hanzo.ai/cloud/apps/bot"
	"hanzo.ai/cloud/apps/campaign"
	"hanzo.ai/cloud/apps/captable"
	"hanzo.ai/cloud/apps/catalog"
	"hanzo.ai/cloud/apps/ci"
	"hanzo.ai/cloud/apps/cloudflare"
	"hanzo.ai/cloud/apps/code"
	"hanzo.ai/cloud/apps/company"
	"hanzo.ai/cloud/apps/compute"
	"hanzo.ai/cloud/apps/content"
	"hanzo.ai/cloud/apps/cyber"
	"hanzo.ai/cloud/apps/dataroom"
	"hanzo.ai/cloud/apps/dataset"
	"hanzo.ai/cloud/apps/deploy"
	"hanzo.ai/cloud/apps/domain"
	"hanzo.ai/cloud/apps/edge"
	"hanzo.ai/cloud/apps/email"
	"hanzo.ai/cloud/apps/engine"
	"hanzo.ai/cloud/apps/esign"
	"hanzo.ai/cloud/apps/eval"
	"hanzo.ai/cloud/apps/exec"
	"hanzo.ai/cloud/apps/experiment"
	"hanzo.ai/cloud/apps/explorer"
	"hanzo.ai/cloud/apps/form"
	"hanzo.ai/cloud/apps/framework"
	"hanzo.ai/cloud/apps/functions"
	"hanzo.ai/cloud/apps/gateway"
	"hanzo.ai/cloud/apps/governance"
	"hanzo.ai/cloud/apps/graph"
	"hanzo.ai/cloud/apps/guide"
	"hanzo.ai/cloud/apps/help"
	"hanzo.ai/cloud/apps/index"
	"hanzo.ai/cloud/apps/ingress"
	"hanzo.ai/cloud/apps/knowledge"
	"hanzo.ai/cloud/apps/kv"
	"hanzo.ai/cloud/apps/label"
	"hanzo.ai/cloud/apps/leaderboard"
	"hanzo.ai/cloud/apps/legal"
	"hanzo.ai/cloud/apps/library"
	"hanzo.ai/cloud/apps/link"
	"hanzo.ai/cloud/apps/lsp"
	"hanzo.ai/cloud/apps/market"
	"hanzo.ai/cloud/apps/marketplace"
	"hanzo.ai/cloud/apps/meet"
	"hanzo.ai/cloud/apps/ml"
	"hanzo.ai/cloud/apps/mq"
	"hanzo.ai/cloud/apps/network"
	"hanzo.ai/cloud/apps/node"
	"hanzo.ai/cloud/apps/patent"
	"hanzo.ai/cloud/apps/patrol"
	"hanzo.ai/cloud/apps/platform"
	"hanzo.ai/cloud/apps/plugin"
	"hanzo.ai/cloud/apps/principals"
	"hanzo.ai/cloud/apps/provider"
	"hanzo.ai/cloud/apps/provisioning"
	"hanzo.ai/cloud/apps/pubsub"
	"hanzo.ai/cloud/apps/reference"
	"hanzo.ai/cloud/apps/referral"
	"hanzo.ai/cloud/apps/review"
	"hanzo.ai/cloud/apps/sbom"
	"hanzo.ai/cloud/apps/search"
	"hanzo.ai/cloud/apps/security"
	"hanzo.ai/cloud/apps/seo"
	"hanzo.ai/cloud/apps/share"
	"hanzo.ai/cloud/apps/social"
	"hanzo.ai/cloud/apps/space"
	"hanzo.ai/cloud/apps/standing"
	"hanzo.ai/cloud/apps/studio"
	"hanzo.ai/cloud/apps/sync"
	"hanzo.ai/cloud/apps/tax"
	"hanzo.ai/cloud/apps/taxonomy"
	"hanzo.ai/cloud/apps/team"
	"hanzo.ai/cloud/apps/tel"
	"hanzo.ai/cloud/apps/template"
	"hanzo.ai/cloud/apps/translate"
	"hanzo.ai/cloud/apps/treasury"
	"hanzo.ai/cloud/apps/trust"
	"hanzo.ai/cloud/apps/validator"
	"hanzo.ai/cloud/apps/wallet"
	"hanzo.ai/cloud/apps/web3"
	"hanzo.ai/cloud/apps/world"
	"hanzo.ai/cloud/apps/worlds"
	"hanzo.ai/cloud/apps/x402"
	"hanzo.ai/cloud/internal/host"
	"hanzo.ai/cloud/manifest"
	cloud "hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/dialect"
	"hanzo.ai/cloud/sdk/locus"
	"hanzo.ai/cloud/sdk/principal"
	"hanzo.ai/cloud/sdk/spec"
	"hanzo.ai/namespace"
	luxlog "lux.network/log"
	"net/http"
	"zap-proto.io/zip"
)

func init() {
	spec.Describe("/v1/authz/check", http.MethodPost,
		"Ask whether a subject may act on an object",
		"Answers one policy question — may this subject take this action on this object — "+
			"against the CALLER'S OWN org policy set, and answers it with a bare allow/deny.\n\n"+
			"The org comes from the gateway-minted X-Org-Id and picks the per-org enforcer, so a "+
			"decision is always rendered by that tenant's policies and never by another's. A "+
			"request carrying no org is refused rather than answered from a shared or default set: "+
			"collapsing tenants together is the one failure a policy engine must not have.\n\n"+
			"Body: {sub, obj, act}, all three required. The reply echoes them beside `allow` so a "+
			"cached or logged decision carries the question it answered.")
	spec.Describe("/v1/authz/health", http.MethodGet,
		"Liveness of the policy engine",
		"Reports that the authz process is up. Unauthenticated by design and never org-scoped: "+
			"it answers while every tenant's enforcer is still cold, because a probe that needed a "+
			"tenant would fail for reasons that have nothing to do with the process being alive.")
	spec.Describe("/v1/authz/readyz", http.MethodGet,
		"Readiness of the policy engine",
		"Reports that the authz process is ready to serve decisions. Unauthenticated and not "+
			"org-scoped, for the same reason health is: readiness is a property of this process, "+
			"not of any one tenant's policy set.")
	spec.Describe("/v1/blueprint/sbom", http.MethodGet,
		"A blueprint's bill of images and what running it costs",
		"Answers a blueprint's SBOM — the container images its compose stack runs, each with the "+
			"CPU/memory footprint that was applied to it — together with the compute cost that "+
			"footprint prices out to on the active rate card.\n\n"+
			"ONE address, TWO shapes at 200: `?template=<id>` returns that blueprint's Estimate "+
			"alone (404 on an id no embedded blueprint carries), and no `template` returns "+
			"`{data:[Estimate]}` for every blueprint — the batch the console's template gallery "+
			"reads in one round-trip.\n\n"+
			"The blueprints are reference content embedded in the binary and validated at mount, "+
			"so this read is the same for every caller and is scoped to no tenant. The per-hour "+
			"figure it returns is the one the deploy path meters the deploying org on and the 20% "+
			"author royalty is taken from; GET /v1/blueprint/health echoes the rate card it was "+
			"priced from.")
}

// fleetPlugins are the remaining trusted OSS subsystems embedded in-process
// inside /cloud (Kill-List #1). Only custody (kms), untrusted-exec (sandbox),
// and Wire-port TCP brokers (kafka, amqp) remain external child binaries.
var fleetPlugins = []cloud.Plugin{
	{
		Name:     "pubsub",
		Price:    cloud.Free,
		Use:      pubsub.Use,
		Shutdown: pubsub.Shutdown,
	},
	{
		Name:  "kv",
		Price: cloud.Free,
		Use:   kv.Use,
	},
	{
		Name:       "mq",
		Price:      cloud.Free,
		Use:        mq.Use,
		Shutdown:   mq.Shutdown,
		OwnsHealth: true,
	},
	{
		Name:       "metrics",
		OwnsHealth: true,
		Price:      cloud.Free,
		Use:        host.UseMetrics,
	},
	{
		Name:     "ingress",
		Price:    cloud.Free,
		Use:      ingress.Use,
		Shutdown: ingress.Shutdown,
	},
	{
		Name:  "account",
		Price: cloud.Free,
		Use:   account.Use,
	},
	{
		Name:       "authz",
		OwnsHealth: true,
		Required:   true,
		Price:      cloud.Free,
		// The adapter lives HERE, on cloud's side: authz is a leaf and must never
		// import cloud, so cloud's plugin contract bends to the leaf rather than the
		// leaf learning about Deps.
		Root: func(app *zip.App, deps cloud.Deps) error { return serve.Use(app, luxlog.Default()) },
	},
	{
		Name:       "space",
		Price:      cloud.Metered,
		Use:        space.Use,
		OwnsHealth: true,
	},
	{
		Name:     "provisioning",
		Price:    cloud.Metered,
		Use:      provisioning.Use,
		Shutdown: provisioning.Shutdown,
		Prefixes: manifest.PrefixesFor("provisioning"),
	},
	{
		Name:       "platform",
		Price:      cloud.Metered,
		Use:        platform.UseEmbedded,
		Shutdown:   cloud.CtxShutdown(platform.Shutdown),
		OwnsHealth: true,
		Prefixes:   manifest.PrefixesFor("platform"),
	},
	{
		Name:       "domain",
		OwnsHealth: true,
		Price:      cloud.Metered,
		Use:        domain.Use,
	},
	{
		Name:     "link",
		Price:    cloud.Free,
		Use:      link.Use,
		Shutdown: link.Shutdown,
	},
	{
		Name:     "wallet",
		Price:    cloud.Metered,
		Use:      wallet.Use,
		Shutdown: cloud.CtxShutdown(wallet.Shutdown),
	},
	{
		Name:     "x402",
		Price:    cloud.Free,
		Use:      x402.Use,
		Shutdown: cloud.CtxShutdown(x402.Shutdown),
	},
	{
		Name:       "deploy",
		Price:      cloud.Free,
		Use:        deploy.Use,
		OwnsHealth: true,
	},
	{
		Name:     "function",
		Price:    cloud.Metered,
		Use:      functions.Use,
		Shutdown: cloud.CtxShutdown(functions.Shutdown),
	},
	{
		Name:     "template",
		Price:    cloud.Free,
		Use:      useTemplate,
		Shutdown: template.Shutdown,
	},
	{
		Name:       "blueprint",
		Price:      cloud.Free,
		OwnsHealth: true,
		// The adapter lives HERE, on cloud's side: blueprint is built from
		// hanzoai/cloud and must never import this host, so the host's plugin
		// contract bends to the app rather than the app learning about Deps.
		Use: func(app cloud.Router, deps cloud.Deps) error {
			return blueprint.Mount(app, luxlog.Default().New("subsystem", "blueprint"))
		},
	},
	{
		Name:     "framework",
		Price:    cloud.Free,
		Use:      framework.Use,
		Shutdown: cloud.CtxShutdown(framework.Shutdown),
	},
	{
		Name:     "knowledge",
		Price:    cloud.Metered,
		Use:      knowledge.Use,
		Shutdown: cloud.CtxShutdown(knowledge.Shutdown),
	},
	{
		Name:     "graph",
		Prefixes: manifest.PrefixesFor("graph"),
		Price:    cloud.Free,
		Use:      graph.Use,
		Shutdown: cloud.CtxShutdown(graph.Shutdown),
	},
	{
		Name:  "help",
		Price: cloud.Free,
		Use:   help.Use,
	},
	{
		Name:  "patrol",
		Price: cloud.Free,
		Use:   patrol.Use,
	},
	{
		Name:     "content",
		Price:    cloud.Metered,
		Use:      content.Use,
		Shutdown: cloud.CtxShutdown(content.Shutdown),
	},
	{
		Name:       "ml",
		Price:      cloud.Metered,
		Use:        ml.Use,
		OwnsHealth: true,
	},
	{
		Name:     "label",
		Price:    cloud.Free,
		Use:      label.Use,
		Shutdown: cloud.CtxShutdown(label.Shutdown),
	},
	{
		Name:     "reference",
		Price:    cloud.Free,
		Use:      reference.Use,
		Shutdown: cloud.CtxShutdown(reference.Shutdown),
	},
	{
		Name:  "dataset",
		Price: cloud.Metered,
		Use:   dataset.Use,
	},
	{
		Name: "leaderboard",
		// Declared: undeclared falls back to /v1/leaderboard, which this app does not
		// serve — the scope then guards a path with no routes and zip refuses to
		// compose (see plugin/account/main.go).
		Prefixes: manifest.PrefixesFor("leaderboard"),
		Price:    cloud.Free,
		Use:      leaderboard.Use,
		Shutdown: leaderboard.Shutdown,
	},
	{
		Name:     "ad",
		Price:    cloud.Free,
		Use:      ad.Use,
		Shutdown: cloud.CtxShutdown(ad.Shutdown),
	},
	{
		Name:     "campaign",
		Price:    cloud.Free,
		Use:      campaign.Use,
		Shutdown: cloud.CtxShutdown(campaign.Shutdown),
	},
	{
		Name:     "validator",
		Price:    cloud.Metered,
		Use:      validator.Use,
		Shutdown: cloud.CtxShutdown(validator.Shutdown),
	},
	{
		Name:     "social",
		Price:    cloud.Free,
		Use:      social.Use,
		Shutdown: cloud.CtxShutdown(social.Shutdown),
	},
	{
		Name:  "standing",
		Price: cloud.Free,
		Use:   standing.Use,
	},
	{
		Name:     "ci",
		Price:    cloud.Free,
		Use:      ci.Use,
		Shutdown: cloud.CtxShutdown(ci.Shutdown),
	},
	{
		Name:     "sync",
		Price:    cloud.Free,
		Use:      sync.Use,
		Shutdown: cloud.CtxShutdown(sync.Shutdown),
	},
	{
		Name:  "compute",
		Price: cloud.Metered,
		Use:   compute.Use,
	},
	{
		Name:     "captable",
		Price:    cloud.Free,
		Use:      captable.Use,
		Shutdown: captable.Shutdown,
	},
	{
		Name:     "code",
		Price:    cloud.Metered,
		Use:      code.Use,
		Shutdown: code.Shutdown,
	},
	{
		Name:  "lsp",
		Price: cloud.Metered,
		Use:   lsp.Use,
	},
	{
		Name:     "network",
		Price:    cloud.Free,
		Use:      network.Use,
		Shutdown: cloud.CtxShutdown(network.Shutdown),
	},
	{
		Name:  "share",
		Price: cloud.Metered,
		Use:   share.Use,
	},
	{
		Name:     "patent",
		Price:    cloud.Free,
		Use:      patent.Use,
		Shutdown: cloud.CtxShutdown(patent.Shutdown),
		// apps/patent registers /v1/patent/health in Mount.
		OwnsHealth: true,
	},
	{
		Name:  "form",
		Price: cloud.Free,
		Use:   form.Use,
	},
	{
		Name:  "review",
		Price: cloud.Free,
		Use:   review.Use,
	},
	{
		Name:       "dataroom",
		Price:      cloud.Free,
		Use:        dataroom.Use,
		Shutdown:   dataroom.Shutdown,
		OwnsHealth: true,
		Prefixes:   manifest.PrefixesFor("dataroom"),
	},
	{
		Name:  "explorer",
		Price: cloud.Free,
		Use:   explorer.Use,
	},
	{
		Name:  "market",
		Price: cloud.Free,
		Use:   market.Use,
	},
	{
		Name:       "security",
		Price:      cloud.Metered,
		Use:        security.Use,
		Shutdown:   cloud.CtxShutdown(security.Shutdown),
		OwnsHealth: true,
	},
	{
		Name:       "cyber",
		Use:        cyber.Use,
		Shutdown:   cloud.CtxShutdown(cyber.Shutdown),
		OwnsHealth: true,
		Price:      cloud.Free,
	},
	{
		Name: "provider",
		// The paths this app answers, read from the fleet's one list rather than
		// restated here (manifest/one_source_test.go). Two prefixes: the org
		// surface at the app's name, and the per-user connector plane at
		// /v1/connection. Each opens its own group and carries its own middleware.
		Prefixes: manifest.PrefixesFor("provider"),
		Price:    cloud.Free,
		Use:      provider.Use,
		Shutdown: provider.Shutdown,
	},
	{
		Name: "edge",
		Use:  edge.Use,
	},
	{
		Name:  "cloudflare",
		Price: cloud.Metered,
		Use:   cloudflare.Use,
	},
	{
		Name:       "sbom",
		Price:      cloud.Free,
		Use:        sbom.Use,
		OwnsHealth: true,
	},
	{
		Name:     "team",
		Price:    cloud.Free,
		Use:      team.Use,
		Shutdown: cloud.CtxShutdown(team.Shutdown),
	},
	{
		Name:       "meet",
		Price:      cloud.Metered,
		Use:        meet.Use,
		OwnsHealth: true,
	},
	{
		Name:  "email",
		Price: cloud.Free,
		Use:   email.Use,
	},
	{
		Name:  "gateway",
		Price: cloud.Free,
		Use:   gateway.Use,
	},
	{
		Name:  "exec",
		Price: cloud.Metered,
		Use:   exec.Use,
	},
	{
		Name:  "seo",
		Price: cloud.Metered,
		Use:   seo.Use,
	},
	{
		Name:       "index",
		Price:      cloud.Free,
		Use:        index.Use,
		Shutdown:   cloud.CtxShutdown(index.Shutdown),
		OwnsHealth: true,
	},
	{
		Name:  "catalog",
		Price: cloud.Free,
		Use:   catalog.Use,
	},
	{
		Name:     "taxonomy",
		Price:    cloud.Free,
		Use:      taxonomy.Use,
		Shutdown: taxonomy.Shutdown,
	},
	{
		Name:     "world",
		Price:    cloud.Free,
		Use:      world.Use,
		Shutdown: cloud.CtxShutdown(world.Shutdown),
	},
	{Name: "worlds", Price: cloud.Free, Use: worlds.Use},
	{
		Name:     "web3",
		Price:    cloud.Free,
		Use:      web3.Use,
		Shutdown: cloud.CtxShutdown(web3.Shutdown),
	},
	{
		Name:  "bot",
		Price: cloud.Free,
		Use:   bot.Use,
	},
	{
		Name:     "node",
		Price:    cloud.Free,
		Use:      node.Use,
		Shutdown: node.Shutdown,
	},
	{
		Name:     "author",
		Price:    cloud.Free,
		Use:      author.Use,
		Shutdown: cloud.CtxShutdown(author.Shutdown),
		Prefixes: manifest.PrefixesFor("author"),
	},
	{
		Name:  "audit",
		Price: cloud.Free,
		Use:   auditlog.Use,
	},
	{
		Name:     "affiliate",
		Price:    cloud.Free,
		Use:      affiliate.Use,
		Shutdown: cloud.CtxShutdown(affiliate.Shutdown),
		Prefixes: manifest.PrefixesFor("affiliate"),
	},
	{
		Name:       "esign",
		Price:      cloud.Free,
		Use:        esign.Use,
		Shutdown:   esign.Shutdown,
		OwnsHealth: true,
	},
	{
		Name:     "search",
		Price:    cloud.Free,
		Use:      search.Use,
		Prefixes: manifest.PrefixesFor("search"),
	},
	{
		Name:     "eval",
		Price:    cloud.Free,
		Use:      eval.Use,
		Shutdown: cloud.CtxShutdown(eval.Shutdown),
	},
	{
		Name:  "benchmark",
		Price: cloud.Free,
		Use:   benchmark.Use,
	},
	{
		Name:       "experiment",
		OwnsHealth: true,
		Price:      cloud.Free,
		Use:        experiment.Use,
		Shutdown:   cloud.CtxShutdown(experiment.Shutdown),
	},
	{
		Name:     "finance",
		Price:    cloud.Free,
		Use:      books.Use,
		Shutdown: cloud.CtxShutdown(books.Shutdown),
	},
	{
		Name: "treasury",
		// Declared: undeclared falls back to /v1/treasury, which this app does not
		// serve — the scope then guards a path with no routes and zip refuses to
		// compose (see plugin/account/main.go).
		Prefixes: manifest.PrefixesFor("treasury"),
		Price:    cloud.Free,
		Use:      treasury.Use,
		Shutdown: cloud.CtxShutdown(treasury.Shutdown),
	},
	{
		Name:       "analytics",
		Price:      cloud.Free,
		OwnsHealth: true, // Mount serves a real /v1/analytics/health probe.
		Use:        analytics.Use,
	},
	{
		Name: "admission",
		// Declared: undeclared falls back to /v1/admission, which this app does not
		// serve — the scope then guards a path with no routes and zip refuses to
		// compose (see plugin/account/main.go).
		Prefixes: manifest.PrefixesFor("admission"),
		Price:    cloud.Free,
		Use:      admission.Use,
		Shutdown: cloud.CtxShutdown(admission.Shutdown),
	},
	{
		Name:     "tel",
		Price:    cloud.Metered,
		Use:      tel.Use,
		Shutdown: cloud.CtxShutdown(tel.Shutdown),
	},
	{
		Name:  "engine",
		Price: cloud.Free,
		Use:   engine.Use,
	},
	{
		Name:     "marketplace",
		Price:    cloud.Free,
		Use:      marketplace.Use,
		Shutdown: marketplace.Shutdown,
	},
	{
		Name:     "referral",
		Price:    cloud.Free,
		Use:      referral.Use,
		Shutdown: cloud.CtxShutdown(referral.Shutdown),
		// The /v1/<Name> default covers /v1/referral but NOT the two admin leaves
		// this subsystem also serves, /v1/admin/referral/{bonuses,sweep}: those
		// were attributed to no subsystem by cloud.Declare, and middleware the
		// subsystem installed for them through the scoped Router was recorded as an
		// escape rather than installed. The list comes from the manifest so it
		// cannot drift from the prefixes the host routes here.
		Prefixes: manifest.PrefixesFor("referral"),
	},
	{
		Name:     "guide",
		Price:    cloud.Free,
		Use:      guide.Use,
		Shutdown: cloud.CtxShutdown(guide.Shutdown),
	},
	{
		Name:     "company",
		Price:    cloud.Metered,
		Use:      company.Use,
		Shutdown: company.Shutdown,
	},
	{
		Name:     "trust",
		Price:    cloud.Free,
		Use:      trust.Use,
		Shutdown: trust.Shutdown,
	},
	{
		Name:       "legal",
		Price:      cloud.Free,
		Use:        legal.Use,
		Shutdown:   cloud.CtxShutdown(legal.Shutdown),
		OwnsHealth: true,
	},
	{
		Name:     "tax",
		Price:    cloud.Metered,
		Use:      tax.Use,
		Shutdown: cloud.CtxShutdown(tax.Shutdown),
	},
	{
		Name:     "principal",
		Price:    cloud.Free,
		Use:      principals.Use,
		Shutdown: cloud.CtxShutdown(principals.Shutdown),
	},
	{
		Name:  "ask",
		Price: cloud.Metered,
		Use:   ask.Use,
	},
	{
		Name:     "translate",
		Price:    cloud.Metered,
		Use:      translate.Use,
		Shutdown: cloud.CtxShutdown(translate.Shutdown),
	},
	{
		Name:     "library",
		Price:    cloud.Free,
		Use:      library.Use,
		Shutdown: library.Shutdown,
	},
	{
		Name:     "studio",
		Price:    cloud.Metered,
		Use:      studio.Use,
		Shutdown: studio.Shutdown,
	},
	{
		Name:  "plugins",
		Price: cloud.Free,
		Root:  plugin.Use,
	},
	{
		Name:     "governance",
		Price:    cloud.Free,
		Use:      governance.Use,
		Shutdown: governance.Shutdown,
	},
}

func useTemplate(app cloud.Router, _ cloud.Deps) error {
	return template.Mount(app, template.Deps{
		Log:    luxlog.Default().New("subsystem", "template"),
		Org:    principal.OrgFrom,
		Acting: principal.Acting,
		Open:   openTemplate,
	})
}

func openTemplate(ctx context.Context, migrate func(context.Context, *sql.Tx) error) (*sql.DB, error) {
	return locus.Use(ctx, nil, namespace.System(), "templates", cloud.DataDir(), func(db *sql.DB) (*sql.DB, error) {
		if err := dialect.Of(db).Migrate(ctx, db, func(tx *sql.Tx) error { return migrate(ctx, tx) }); err != nil {
			return nil, fmt.Errorf("migrate: %w", err)
		}
		return db, nil
	})
}
