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

// Fleet health probes.
//
// These targets were blackbox scrape jobs in a separate metrics stack, which
// existed for one reason: o11y received pushed telemetry and could not ask a
// question. o11y/pkg/prober closed that gap, so the probes live here now,
// emitting hanzo_service_up through the same meter as every other metric.
//
// Availability is the one signal that cannot be pushed. A crashed service sends
// nothing, and nothing reads exactly like idle — so somebody has to knock.

package o11y

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	dsdriver "hanzo.ai/cloud/internal/driver/datastore"
	"hanzo.ai/cloud/sdk/env"

	luxlog "lux.network/log"

	"hanzo.ai/o11y/pkg/prober"
	"lux.network/metric"

	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/coord"
)

// fleetTargets is the ONE registry of where a Hanzo service answers, and both
// availability reads take their address from it: the fleet prober below, whose
// gauge becomes the public status document, and the scoped per-product read
// (status.go, through productmap.go). It used to be only the first of those. The
// second derived its own address by convention — `<product>.hanzo.svc.cluster.local`
// on port 80, trying /health then /healthz — which is a second answer to the
// question this table already answers, and it was wrong for nineteen of the
// twenty-seven products it covered, because most services here serve neither
// port 80 nor either of those paths. Two tables for one fact is how one of them
// goes stale unnoticed.
//
// The URL is each service's OWN address, not a uniform guess: ports differ,
// and /healthz, /health, /ping, /metrics and /api/public/health are all in use.
// Probing the wrong one reports a healthy service as down, and because the
// public status page publishes exactly this gauge, a wrong entry here is
// published to customers as an outage.
//
// Every entry is MEASURED from inside the cluster before it lands here. That is
// not ceremony: three of these were carried over verbatim from an old scrape
// config, drifted as the fleet moved underneath them, and stood as ongoing
// incidents against services that were up the whole time.
var fleetTargets = []prober.Target{
	// commerce is served by THIS binary at its own health route, like kms and iam
	// below. Its old standalone address refused every probe and stood as a
	// standing outage while /v1/commerce/health answered {"service":"commerce"}.
	{Name: "commerce", URL: "http://cloud.hanzo.svc:8000/v1/commerce/health"},

	// iam is served by THIS binary now. The standalone iam Deployment is scaled
	// to zero (charts/app/values/hanzo/iam.yaml: "RETIRED — identity is cloud's
	// embedded IAM now"), so iam.hanzo.svc selects no pods and refused every
	// probe — a healthy identity provider published as a standing outage, the
	// same shape kms had above and for the same reason. What a customer of
	// hanzo.ai reaches is cloud's embedded IAM.
	//
	// The path is still the OIDC discovery document, for the reason it always
	// was: it is the first thing every client fetches before it can sign anybody
	// in, so if it answers a customer can log in and if it does not, none can.
	// Unlike a health path it cannot drift away from the contract, because it IS
	// the contract. Measured 200 through the edge that fronts this address, and
	// it returns a real document (issuer https://hanzo.ai) rather than the SPA
	// catch-all an unrouted path would give.
	{Name: "iam", URL: "http://cloud.hanzo.svc:8000/v1/iam/.well-known/openid-configuration"},

	// kms is served by THIS binary. The standalone kms Deployment is scaled to
	// zero and its Service has no endpoints, so the old kms.hanzo.svc address
	// refused every connection and stood as a permanent false outage; what a
	// customer of kms.hanzo.ai reaches is cloud's embedded KMS. The path is
	// cloud's own KMS probe, which answers 503 when the master key is absent
	// (apps/kms/mount.go), so this stays a signal distinct from the cloud entry
	// below rather than a duplicate of it: the API can be up while KMS is
	// fail-closed, and a customer feels that as KMS being down.
	{Name: "kms", URL: "http://cloud.hanzo.svc:8000/v1/kms/health"},

	// audit is the deployment's one trail, held by the admin process, which every
	// audited request in every other process waits on for up to 5 s before it is
	// refused. It answers 503 once an append has waited 2 s, and the request is itself
	// recorded, so a trail that cannot take a record fails this probe too. KMS above
	// fails closed on the same trail; this is the signal that names the trail itself
	// (2026-10-30: three stalls of 2-3 min, every audited request refused, KMS shut).
	{Name: "audit", URL: "http://cloud.hanzo.svc:8000/v1/admin/audit/health"},

	// pricing, billing and models are folded into this binary: each keeps its name
	// and takes cloud's address, at the route a customer calls. pricing and billing
	// answer their own health route; models is the catalog itself, which every
	// client reads first and which is served from cache, so like iam's discovery
	// document it cannot drift away from the contract because it IS the contract.
	{Name: "pricing", URL: "http://cloud.hanzo.svc:8000/v1/pricing/health"},

	// chat lives at hanzo.ai/chat, where hanzo.chat sends everyone. Nothing in
	// the cluster serves it by a service name: the retired LibreChat Deployment
	// (chat.yaml, replicas: 0) left chat.hanzo.svc selecting no pods, and the
	// page is cloud's Sites plane, chosen by HOST at the edge (static-sites.yaml
	// hanzo-chat-redirect). A target is a URL with no host override, so the probe
	// reaches the chat the way a customer does, through the edge, at its route.
	{Name: "chat", URL: "https://hanzo.ai/chat"},
	{Name: "search", URL: "http://cloud.hanzo.svc:8000/v1/search/health"},
	{Name: "models", URL: "http://cloud.hanzo.svc:8000/v1/models"},
	// s3 runs `s3 server` (master+volume+filer+s3) whose cluster health route is
	// :9333/cluster/status (200); :9000/_health is treated as an S3 bucket lookup
	// and answers 403.
	{Name: "s3", URL: "http://s3.hanzo.svc:9333/cluster/status"},
	{Name: "datastore", URL: "http://datastore.hanzo.svc:8123/ping"},
	{Name: "billing", URL: "http://cloud.hanzo.svc:8000/v1/billing/health"},
	{Name: "cloud", URL: "http://cloud.hanzo.svc:8000/v1/health"},
	{Name: "visor", URL: "http://visor.hanzo.svc:19000/v1/health"},
	{Name: "base", URL: "http://cloud.hanzo.svc:8000/v1/base/health"},
	// console.hanzo.ai was retired in favor of platform.hanzo.ai (universe#344).
	{Name: "platform", URL: "https://platform.hanzo.ai/v1/health"},
	{Name: "studio", URL: "http://cloud.hanzo.svc:8000/v1/studio/health"},

	// The edge. Nothing else being reachable matters if this is not, and it was
	// absent from the scrape config this list came from — a gap inherited, not
	// chosen. The live Service in the hanzo namespace is hanzo-ingress on :8787.
	{Name: "ingress", URL: "http://hanzo-ingress.hanzo.svc:8787/ping"},
}

// WHAT IS NOT HERE, AND WHY.
//
// hanzo-playground is GONE from this list: its standalone Deployment and Service
// were retired when hanzo.bot moved to static hosting and cloud's embedded agent
// harness, so dialing hanzo-playground.hanzo.svc:80/metrics produced NXDOMAIN
// and fired HanzoServiceDown [critical] continuously.
//
// vector is GONE from this list: standalone vector.hanzo.svc was retired in
// favor of embedded pgvector / cloud search.
//
// hanzo-mpc is GONE from this list. There is no hanzo-mpc Deployment: the
// Service of that name in the hanzo namespace has no endpoints and selects
// nothing, so the probe refused on every cycle and published a standing incident
// for a workload that had already left. What serves mpc.hanzo.ai is a separate
// ring in its own namespace, and its API answers 307 to every path including
// ones that do not exist — a probe that can only say yes is not a measurement,
// so pointing at it would trade a false outage for a false all-clear. Nothing in
// this fleet measures MPC, and the list says so by not naming it.
//
// Services folded into cloud keep their NAME here but take cloud's address, as
// kms does above. The name is what a customer knows (kms.hanzo.ai), so dropping
// it would silently stop reporting on something people depend on; the address is
// where it actually answers. commerce, pricing, billing and models are that case
// too, at their own routes on cloud.
//
// bot-gateway is gone from this list because it is gone from the fleet: it was
// retired on 2026-11-27 (hanzo-inc/universe#232 deleted its Deployment and
// Service). The entry stayed, so the prober dialed a name that no longer
// resolved and HanzoServiceDown fired for it every four hours, its renotify
// interval (hanzo-inc/cloud#1142). A retired service leaves this table in the
// change that retires it.
//
// iam was that case and is now folded: its CR sits at replicas=0 while the
// address here still named iam.hanzo.svc, which is the failure this note warned
// about arriving from the other side. A fold that moves the workload without
// moving the address does not look like an outage, it IS reported as one, for as
// long as nobody re-reads the entry. The lesson the kms and iam entries share:
// when a service folds into cloud, its NAME stays (that is what a customer
// knows) and its ADDRESS becomes cloud's, in the same change.

// address returns where the named service answers and whether this fleet watches
// it at all. It is the only way to learn a service's address: a caller that
// cannot find one here must probe NOTHING, because an address nobody measured is
// how a healthy service is reported down.
//
// A linear scan over a couple of dozen entries costs less than the map that
// would have to be kept in step with the list beside it.
const (
	datastorePlaintextProbeURL = "http://datastore.hanzo.svc:8123/ping"
	datastoreMTLSProbeURL      = "https://datastore.hanzo.svc:8443/ping"
)

func datastoreProbeURL() string {
	if _, ok, err := dsdriver.ResolveTLSFiles(dsdriver.TLSOptions{Role: "o11y"}); err == nil && ok {
		return datastoreMTLSProbeURL
	}
	return datastorePlaintextProbeURL
}

func resolvedFleetTargets() []prober.Target {
	out := make([]prober.Target, len(fleetTargets))
	copy(out, fleetTargets)
	dsURL := datastoreProbeURL()
	for i := range out {
		if out[i].Name == "datastore" {
			out[i].URL = dsURL
		}
	}
	return out
}

func probeHTTPTransport() http.RoundTripper {
	if _, ok, err := dsdriver.ResolveTLSFiles(dsdriver.TLSOptions{Role: "o11y"}); err == nil && ok {
		if tlsCfg, _, berr := dsdriver.BuildTLSConfig(datastoreMTLSProbeURL, dsdriver.TLSOptions{Role: "o11y"}); berr == nil {
			dsTr := http.DefaultTransport.(*http.Transport).Clone()
			dsTr.TLSClientConfig = tlsCfg
			return &datastoreProbeTransport{
				def: http.DefaultTransport,
				ds:  dsTr,
			}
		}
	}
	return http.DefaultTransport
}

type datastoreProbeTransport struct {
	def http.RoundTripper
	ds  http.RoundTripper
}

func (t *datastoreProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req != nil && req.URL != nil && req.URL.Scheme == "https" && strings.HasPrefix(req.URL.Hostname(), "datastore") {
		return t.ds.RoundTrip(req)
	}
	return t.def.RoundTrip(req)
}

func address(name string) (string, bool) {
	for _, t := range resolvedFleetTargets() {
		if t.Name == name {
			return t.URL, true
		}
	}
	return "", false
}

// answered is the verdict both availability reads apply: did a server reply?
// 2xx is a yes. 3xx is also a yes, because a redirect comes from a process that
// is running and routing. Anything else is a no, INCLUDING a 404 — a 404 means
// the server is alive but this address is not the contract we think it is, and
// scoring that up would hide the exact defect that put three healthy services on
// the public status page as outages. It stays a no, and the reporter below names
// it so the address gets fixed in minutes rather than months.
//
// hanzoai/o11y's prober applies this same rule internally and status.go calls
// this function, so the two paths cannot disagree about what up means for one
// address — and two answers to that question, read side by side, are
// indistinguishable from an outage.
func answered(code int) bool { return code >= 200 && code < 400 }

// journal is the part of the logger this file uses. Naming the two methods
// instead of taking the whole Logger is what lets a test read what was written
// without standing up a logging stack.
type journal interface {
	Info(msg string, ctx ...any)
	Warn(msg string, ctx ...any)
}

// reporter is the probe client's transport, and it exists because the prober
// records a number and a number does not say why. A target that reads down
// because its Service has no endpoints and a target that reads down because it
// answers 404 on a path it never served are the same 0 in the gauge and
// completely different repairs; telling those two apart cost a live
// investigation. So every change of verdict is written out with the target, the
// exact address dialled, and the reason.
//
// It reports on CHANGE only. A target that has been down for a day would
// otherwise write the same line every 30 seconds and bury the one line that
// mattered.
type reporter struct {
	next http.RoundTripper
	// up is hanzo_service_up in the program's own registry — the same series,
	// name and label the meter pipeline has always written, produced here a
	// second time so the framework's export carries it natively. Two producers,
	// one truth: both record the same probe's verdict, so the series is
	// uninterrupted whichever pipeline a reader drinks from, and the old one can
	// be retired without a gap once every reader is confirmed on this road.
	// Nil when no registry was offered; recording is then skipped, never faked.
	up metric.GaugeVec
	// name maps a target's exact address to its name. A redirect lands on a
	// different address, is absent from this map, and passes through unreported:
	// only a probe's own first request is a verdict.
	name map[string]string
	log  journal

	mu sync.Mutex
	// last is the reason most recently reported per target. Empty means the
	// target answered.
	last map[string]string
}

func (r *reporter) RoundTrip(req *http.Request) (*http.Response, error) {
	name, watched := r.name[req.URL.String()]
	resp, err := r.next.RoundTrip(req)
	if !watched {
		return resp, err
	}
	verdict := 0.0
	switch {
	case err != nil:
		r.note(name, req.URL.String(), err.Error())
	case answered(resp.StatusCode):
		verdict = 1.0
		r.note(name, req.URL.String(), "")
	default:
		r.note(name, req.URL.String(), "HTTP "+strconv.Itoa(resp.StatusCode))
	}
	if r.up != nil {
		r.up.WithLabelValues(name).Set(verdict)
	}
	return resp, err
}

// note writes a line only when this target's verdict changed. A different reason
// for the same target is a different fact and is reported again — a target that
// went from refusing connections to answering 404 has moved, and the person
// reading needs to know which one they are chasing.
func (r *reporter) note(name, url, reason string) {
	r.mu.Lock()
	was, seen := r.last[name]
	if seen && was == reason {
		r.mu.Unlock()
		return
	}
	r.last[name] = reason
	r.mu.Unlock()

	if reason == "" {
		// A first sighting that is healthy is not news. Only a recovery is, and
		// only after something was reported broken.
		if seen {
			r.log.Info("fleet target recovered", "target", name, "url", url)
		}
		return
	}
	r.log.Warn("fleet target did not answer", "target", name, "url", url, "reason", reason)
}

// probeClient is the client the prober uses, carrying the reporter. It sets no
// Timeout of its own: the prober bounds every probe with a context deadline, and
// a second bound would be a second number to keep in step with the first.
func probeClient(log journal, up metric.GaugeVec) *http.Client {
	targets := resolvedFleetTargets()
	name := make(map[string]string, len(targets))
	for _, t := range targets {
		name[t.URL] = t.Name
	}
	return &http.Client{Transport: &reporter{
		next: probeHTTPTransport(),
		name: name,
		log:  log,
		up:   up,
		last: make(map[string]string, len(targets)),
	}}
}

// upgauge mints hanzo_service_up in the program's registry — the exact
// series name and label the meter pipeline has always published, so every rule
// and reader sees one uninterrupted series whichever producer wrote the sample.
// A nil registry yields a nil gauge and recording is skipped: a test that
// mounts probes without a registry measures the probing, not the export.
func upgauge(r metric.Registerer) metric.GaugeVec {
	if r == nil {
		return nil
	}
	return r.NewGaugeVec("hanzo_service_up",
		"1 when the service answered its probe, 0 when it did not", []string{"service"})
}

// fleetProber is pinned for the process life so Shutdown can stop it.
var (
	fleetProberMu     sync.Mutex
	fleetProber       *prober.Prober
	fleetProberCancel context.CancelFunc
)

// mountProbes starts the fleet health probes on the single replica holding the
// "o11y:probes" deployment lease (cutting redundant multi-replica probing 3x).
//
// Opt-out rather than opt-in: this is the availability signal alerting depends
// on, and a signal that defaults to off is one that is off in the deployment
// that needed it. O11Y_PROBES=false disables it; O11Y_PROBE_INTERVAL tunes the
// period.
func mountProbes(deps cloud.Deps, instruments metric.Registerer) error {
	log := luxlog.Default().New("subsystem", "o11y-probes")

	if strings.EqualFold(env.Or("O11Y_PROBES", ""), "false") {
		log.Info("fleet health probes disabled (O11Y_PROBES=false)")
		return nil
	}

	interval := 30 * time.Second
	if v := env.Or("O11Y_PROBE_INTERVAL", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			interval = d
		} else {
			log.Warn("ignoring unparseable O11Y_PROBE_INTERVAL", "value", v)
		}
	}

	p, err := prober.New(prober.Config{
		Targets:  resolvedFleetTargets(),
		Interval: interval,
		Client:   probeClient(log, upgauge(instruments)),
	})
	if err != nil {
		// Non-fatal: losing probes should not take the API plane down with them.
		log.Warn("fleet health probes not started", "err", err)
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	fleetProberMu.Lock()
	fleetProber = p
	fleetProberCancel = cancel
	fleetProberMu.Unlock()

	wake := make(chan struct{}, 1)
	coord.Wake(wake)
	go coord.RunAsLeader(ctx, nil, "o11y:probes", wake, interval, func(lctx context.Context) {
		p.Start(lctx)
		<-lctx.Done()
		p.Stop()
	})

	log.Info("fleet health probes running (leader-elected)",
		"targets", len(fleetTargets), "interval", interval, "metric", "hanzo_service_up")
	return nil
}

// stopProbes is called from the subsystem's Shutdown.
func stopProbes() {
	fleetProberMu.Lock()
	cancel := fleetProberCancel
	p := fleetProber
	fleetProberCancel = nil
	fleetProber = nil
	fleetProberMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if p != nil {
		p.Stop()
	}
}
