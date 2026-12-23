package platform

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"hanzo.ai/authz"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/audit"
	"hanzo.ai/cloud/sdk/fqdn"
	"hanzo.ai/cloud/sdk/principal"
	"hanzo.ai/cloud/sdk/text"
	"zap-proto.io/zip"
)

// settings.go — zero-env out-of-box defaults and live admin.hanzo.ai platform
// settings (GET/PUT /v1/admin/platform/settings).
//
// Bare hanzo-cloud starts cleanly for both local dev and cluster prod with zero
// mandatory runner/platform env vars:
//   - RunnerNamespace defaults to "hanzo-ci" when running inside a Kubernetes
//     cluster (KUBERNETES_SERVICE_HOST present), or local execution mode outside
//     a cluster.
//   - RunnerPairs defaults to defaultForgeRunnerPairs (the canonical Hanzo
//     estate org:namespace pairings) instead of refusing every Factory job when
//     an env var is unset.
//   - SuperAdmin operators at admin.hanzo.ai (owner == "admin", person only)
//     can inspect and update these settings live in hanzo-sql with full audit
//     logging and zero restarts.

const (
	// defaultRunnerNamespace is the out-of-box Kubernetes namespace where
	// ephemeral CI runner Jobs run when inside a Kubernetes cluster and no
	// live admin.hanzo.ai override is saved.
	defaultRunnerNamespace = "hanzo-ci"

	// defaultRunnerImage is the pinned runner container image used out of the
	// box when no live admin.hanzo.ai override (or cluster manifest pin) is set.
	defaultRunnerImage = "oci.hanzo.ai/hanzoai/git-runner:9.2.2"

	// defaultSitesHost is the canonical apex domain under which deployed apps
	// receive their default HTTPS hostname (<slug>.<sitesHost>).
	defaultSitesHost = "hanzo.app"
)

// defaultForgeRunnerPairs is the canonical Hanzo estate `<iam-org>:<namespace>`
// runner pairing list active out of the box when no live override is persisted
// in platform_settings. Matches the Factory's canonical Hanzo `[iam] ORGS`.
var defaultForgeRunnerPairs = []string{
	"hanzo:hanzoai",
	"hanzo:charts",
	"hanzo:hanzo-apps",
	"hanzo:hanzo-community",
	"hanzo:hanzo-dart",
	"hanzo:hanzo-docs",
	"hanzo:hanzo-inc",
	"hanzo:hanzozt",
}

// k8sNamespaceRE validates a Kubernetes DNS-1123 label namespace name.
var k8sNamespaceRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// PlatformSettings is the live operator configuration for the platform control
// plane, managed at admin.hanzo.ai via GET/PUT /v1/admin/platform/settings and
// persisted in hanzo-sql (or embedded SQLite locally). Unset fields resolve to
// canonical zero-env out-of-box defaults.
type PlatformSettings struct {
	// RunnerNamespace is the Kubernetes namespace where ephemeral CI runner Jobs
	// run. Empty auto-detects: "hanzo-ci" inside a Kubernetes cluster
	// (KUBERNETES_SERVICE_HOST present), or local mode outside a cluster.
	RunnerNamespace string `json:"runnerNamespace,omitempty" url:"-"`
	// RunnerPairs lists the Factory `<iam-org>:<namespace>` pairs admitted for
	// ephemeral Forge/Factory runners. Empty uses the canonical Hanzo estate
	// defaults; a non-empty list replaces the defaults.
	RunnerPairs []string `json:"runnerPairs,omitempty" url:"-"`
	// DisableForgeRunners refuses all Factory/Forge runner launches when true,
	// regardless of RunnerPairs.
	DisableForgeRunners bool `json:"disableForgeRunners,omitempty" url:"-"`
	// RunnerImage is the pinned container image for ephemeral CI runner Jobs.
	// Must target an owned registry host and namespace.
	RunnerImage string `json:"runnerImage,omitempty" url:"-"`
	// BuildNamespace is the isolated Kubernetes namespace where BuildKit Jobs
	// run. Empty defaults to "hanzo-build".
	BuildNamespace string `json:"buildNamespace,omitempty" url:"-"`
	// SitesHost is the apex domain for deployed app hostnames (<slug>.<sitesHost>).
	// Empty defaults to "hanzo.app".
	SitesHost string `json:"sitesHost,omitempty" url:"-"`
}

// PlatformSettingsView is the GET/PUT /v1/admin/platform/settings response.
type PlatformSettingsView struct {
	// Saved is false when nothing is persisted in platform_settings and the
	// zero-env defaults are in force.
	Saved bool `json:"saved"`
	// Mode reports the auto-detected execution mode: "cluster" when running in
	// Kubernetes (KUBERNETES_SERVICE_HOST present), or "local" outside a cluster.
	Mode string `json:"mode"`
	// Settings are the effective platform settings currently in force.
	Settings PlatformSettings `json:"settings"`
	// UpdatedAt is when settings were last saved, RFC 3339 UTC.
	UpdatedAt string `json:"updatedAt,omitempty"`
	// UpdatedBy is the SuperAdmin subject that last saved settings.
	UpdatedBy string `json:"updatedBy,omitempty"`
}

func inKubernetesCluster() bool {
	return strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != ""
}

func executionMode() string {
	if inKubernetesCluster() {
		return "cluster"
	}
	return "local"
}

func defaultPlatformSettings() PlatformSettings {
	ns := ""
	if inKubernetesCluster() {
		ns = defaultRunnerNamespace
	}
	img := strings.TrimSpace(os.Getenv(runnerImageEnv))
	if img == "" {
		img = defaultRunnerImage
	}
	return PlatformSettings{
		RunnerNamespace: ns,
		RunnerPairs:     slices.Clone(defaultForgeRunnerPairs),
		RunnerImage:     img,
		BuildNamespace:  defaultBuildNamespace,
		SitesHost:       defaultSitesHost,
	}
}

// normalizePlatformSettings validates and canonicalizes an operator settings
// document before persisting it to hanzo-sql.
func normalizePlatformSettings(in PlatformSettings) (PlatformSettings, error) {
	out := PlatformSettings{
		DisableForgeRunners: in.DisableForgeRunners,
	}
	if ns := strings.TrimSpace(in.RunnerNamespace); ns != "" {
		if !k8sNamespaceRE.MatchString(ns) {
			return PlatformSettings{}, zip.ErrBadRequest("runnerNamespace must be a valid Kubernetes namespace (^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$)")
		}
		out.RunnerNamespace = ns
	}
	if ns := strings.TrimSpace(in.BuildNamespace); ns != "" {
		if !k8sNamespaceRE.MatchString(ns) {
			return PlatformSettings{}, zip.ErrBadRequest("buildNamespace must be a valid Kubernetes namespace (^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$)")
		}
		out.BuildNamespace = ns
	}
	if img := strings.TrimSpace(in.RunnerImage); img != "" {
		clean, err := validateImageRef(img)
		if err != nil {
			return PlatformSettings{}, zip.ErrBadRequest("runnerImage: " + err.Error())
		}
		if !imageAllowed(clean) {
			return PlatformSettings{}, zip.ErrBadRequest("runnerImage must target an owned registry namespace")
		}
		out.RunnerImage = clean
	}
	if host := strings.TrimSpace(in.SitesHost); host != "" {
		clean := fqdn.Clean(host)
		if !fqdn.Valid(clean) {
			return PlatformSettings{}, zip.ErrBadRequest("sitesHost must be a valid domain name")
		}
		out.SitesHost = clean
	}
	if len(in.RunnerPairs) > 0 {
		seen := make(map[string]bool, len(in.RunnerPairs))
		pairs := make([]string, 0, len(in.RunnerPairs))
		for _, raw := range in.RunnerPairs {
			p := strings.ToLower(strings.TrimSpace(raw))
			if p == "" {
				continue
			}
			org, owner, ok := strings.Cut(p, ":")
			if !ok || !safeSegment(org) || !safeSegment(owner) {
				return PlatformSettings{}, zip.ErrBadRequest(fmt.Sprintf("runnerPairs entry %q must be <org>:<namespace> with safe segments", raw))
			}
			canon := org + ":" + owner
			if !seen[canon] {
				seen[canon] = true
				pairs = append(pairs, canon)
			}
		}
		out.RunnerPairs = pairs
	}
	return out, nil
}

// effectivePlatformSettings merges any persisted hanzo-sql operator settings
// onto the zero-env defaults. Safe when s or s.State.store is nil.
func effectivePlatformSettings(ctx context.Context, s *cloud.Service[state]) (PlatformSettings, PlatformSettingsRecord, bool, error) {
	eff := defaultPlatformSettings()
	if s == nil || s.State.store == nil {
		return eff, PlatformSettingsRecord{}, false, nil
	}
	rec, err := s.State.store.GetPlatformSettings(ctx)
	if errors.Is(err, errNotFound) {
		return eff, PlatformSettingsRecord{}, false, nil
	}
	if err != nil {
		return eff, PlatformSettingsRecord{}, false, err
	}
	var saved PlatformSettings
	if strings.TrimSpace(rec.Config) != "" {
		if err := json.Unmarshal([]byte(rec.Config), &saved); err != nil {
			return eff, rec, false, fmt.Errorf("decode platform settings: %w", err)
		}
	}
	if saved.RunnerNamespace != "" {
		eff.RunnerNamespace = saved.RunnerNamespace
	}
	if saved.DisableForgeRunners {
		eff.DisableForgeRunners = true
	}
	if len(saved.RunnerPairs) > 0 {
		eff.RunnerPairs = slices.Clone(saved.RunnerPairs)
	}
	if saved.RunnerImage != "" {
		eff.RunnerImage = saved.RunnerImage
	}
	if saved.BuildNamespace != "" {
		eff.BuildNamespace = saved.BuildNamespace
	}
	if saved.SitesHost != "" {
		eff.SitesHost = saved.SitesHost
	}
	return eff, rec, true, nil
}

// requirePlatformSuperAdmin enforces the strict SuperAdmin invariant on
// /v1/admin/platform/settings: validated person (never an application token)
// holding SuperAdmin authority in the reserved admin org (owner == "admin").
func requirePlatformSuperAdmin(ctx context.Context) (*zip.Ctx, error) {
	c, ok := cloud.Request(ctx)
	if !ok {
		return nil, zip.ErrForbidden("platform settings: SuperAdmin required")
	}
	org, ok := principal.Org(c)
	if !ok || !isSuperAdminAtHome(c, org) {
		return nil, zip.ErrForbidden("platform settings: SuperAdmin in admin org required")
	}
	return c, nil
}

// Reads the live platform control-plane settings managed by admin.hanzo.ai:
// runner namespace, Factory runner org:namespace pairings, runner image, build
// namespace, and sites apex host, together with the auto-detected execution
// mode (`cluster` or `local`). `saved` is false when no override is persisted
// in hanzo-sql and the zero-env defaults are in force.
//
// SuperAdmin only (`owner == "admin"`, person credential, never an app token).
func (o ops) getPlatformSettings(ctx context.Context, _ *cloud.Unit) (*PlatformSettingsView, error) {
	if _, err := requirePlatformSuperAdmin(ctx); err != nil {
		return nil, err
	}
	eff, rec, saved, err := effectivePlatformSettings(ctx, o.s)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "read platform settings: %v", err)
	}
	view := &PlatformSettingsView{
		Saved:    saved,
		Mode:     executionMode(),
		Settings: eff,
	}
	if saved {
		view.UpdatedAt = text.Unix(rec.UpdatedAt)
		view.UpdatedBy = rec.UpdatedBy
	}
	return view, nil
}

// Replaces the live platform control-plane settings in hanzo-sql (or embedded
// SQLite locally) and answers the effective settings now in force. Empty fields
// fall back to zero-env out-of-box defaults; non-empty fields override them
// live across replicas with no restart or environment variable changes.
//
// SuperAdmin only (`owner == "admin"`, person credential, never an app token).
// Every change is recorded on the tamper-evident audit trail (`platform.settings.set`)
// with before/after snapshots before taking effect.
func (o ops) setPlatformSettings(ctx context.Context, in *PlatformSettings) (*PlatformSettingsView, error) {
	c, err := requirePlatformSuperAdmin(ctx)
	if err != nil {
		return nil, err
	}
	if err := cloud.CSRF(ctx); err != nil {
		return nil, err
	}
	if in == nil {
		in = &PlatformSettings{}
	}
	clean, err := normalizePlatformSettings(*in)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(clean)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "encode platform settings: %v", err)
	}

	var before json.RawMessage
	if prev, gErr := o.s.State.store.GetPlatformSettings(ctx); gErr == nil {
		before = audit.Redact(json.RawMessage(prev.Config))
	} else if !errors.Is(gErr, errNotFound) {
		return nil, zip.Errorf(http.StatusInternalServerError, "load platform settings: %v", gErr)
	}

	who := cloud.Who(ctx)
	actorSub := cmp.Or(who.User, c.User())
	rec := audit.Record{
		Actor:     audit.Actor{Org: authz.AdminOrg, Sub: actorSub, Email: who.Email},
		Action:    "platform.settings.set",
		Resource:  audit.Resource{Type: "platform_settings", ID: platformSettingsRowID},
		Auth:      audit.AuthContext{Method: "attested", IsAdmin: true},
		Outcome:   audit.Outcome{Result: "success", Status: http.StatusOK},
		SourceIP:  who.IP,
		RequestID: who.RequestID,
		Before:    before,
		After:     audit.Redact(raw),
	}
	if o.s.State.audit != nil {
		if _, err := o.s.State.audit.Append(ctx, rec); err != nil {
			return nil, zip.Errorf(http.StatusServiceUnavailable, "platform settings: audit trail refused the change, so it was not made: %v", err)
		}
	}

	now := time.Now().Unix()
	if err := o.s.State.store.PutPlatformSettings(ctx, PlatformSettingsRecord{
		Config:    string(raw),
		UpdatedBy: actorSub,
		UpdatedAt: now,
	}); err != nil {
		if o.s.State.audit != nil {
			rec.Outcome = audit.Outcome{Result: "error", Status: http.StatusInternalServerError, Reason: err.Error()}
			_, _ = o.s.State.audit.Append(ctx, rec)
		}
		return nil, zip.Errorf(http.StatusInternalServerError, "persist platform settings: %v", err)
	}

	eff, stored, saved, err := effectivePlatformSettings(ctx, o.s)
	if err != nil {
		return nil, zip.Errorf(http.StatusInternalServerError, "read platform settings: %v", err)
	}
	return &PlatformSettingsView{
		Saved:     saved,
		Mode:      executionMode(),
		Settings:  eff,
		UpdatedAt: text.Unix(stored.UpdatedAt),
		UpdatedBy: stored.UpdatedBy,
	}, nil
}
