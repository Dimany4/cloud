// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"hanzo.ai/cloud/sdk/env"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ociPullRefreshParams configures the in-process oci-pull-refresh task that
// replaces the legacy batch/v1 CronJob/oci-pull-refresh. Every field has a
// safe production default matching deploy/k3s-cloud/oci-pull-refresh-cron.yaml.
type ociPullRefreshParams struct {
	IAMURL                  string   `json:"iamURL,omitempty"`
	ForgeTokenURL           string   `json:"forgeTokenURL,omitempty"`
	ServiceAccountNamespace string   `json:"serviceAccountNamespace,omitempty"`
	ServiceAccountName      string   `json:"serviceAccountName,omitempty"`
	Audience                string   `json:"audience,omitempty"`
	ExpirationSeconds       int64    `json:"expirationSeconds,omitempty"`
	Scope                   string   `json:"scope,omitempty"`
	Resource                string   `json:"resource,omitempty"`
	Registry                string   `json:"registry,omitempty"`
	Username                string   `json:"username,omitempty"`
	Targets                 []string `json:"targets,omitempty"`    // "namespace:secretName" (.dockerconfigjson)
	GitScope                string   `json:"gitScope,omitempty"`   // OAuth scope for gitTargets (default "read:repository")
	GitTargets              []string `json:"gitTargets,omitempty"` // "namespace:secretName" (patches data.password)
}

var defaultOCIPullTargets = []string{
	"hanzo:ghcr-secret",
	"hanzo-build:ghcr-secret",
	"hanzo-cd:ghcr-secret",
	"hanzo-sandboxes:ghcr-secret",
	"hanzo-sandboxes:registry-hanzo-ai",
	"lux-mainnet:ghcr-secret",
}

func (p *ociPullRefreshParams) withDefaults() {
	if p.IAMURL == "" {
		p.IAMURL = env.Or("OCI_PULL_REFRESH_IAM_URL", "https://api.hanzo.ai/v1/iam/oauth/token")
	}
	if p.ForgeTokenURL == "" {
		p.ForgeTokenURL = env.Or("OCI_PULL_REFRESH_FORGE_TOKEN_URL",
			"http://git:3030/v2/token?service=container_registry&scope=repository:hanzo-inc/cloud:pull")
	}
	if p.ServiceAccountNamespace == "" {
		p.ServiceAccountNamespace = "hanzo-build"
	}
	if p.ServiceAccountName == "" {
		p.ServiceAccountName = "hanzo-pusher"
	}
	if p.Audience == "" {
		p.Audience = "https://hanzo.ai"
	}
	if p.ExpirationSeconds <= 0 {
		p.ExpirationSeconds = 3600
	}
	if p.Scope == "" {
		p.Scope = "read:package"
	}
	if p.Resource == "" {
		p.Resource = "https://factory.hanzo.ai"
	}
	if p.Registry == "" {
		p.Registry = "oci.hanzo.ai"
	}
	if p.Username == "" {
		p.Username = "hanzo"
	}
	if len(p.Targets) == 0 {
		p.Targets = append([]string(nil), defaultOCIPullTargets...)
	}
	if p.GitScope == "" {
		p.GitScope = "read:repository"
	}
}

type dockerConfigDoc struct {
	Auths map[string]json.RawMessage `json:"auths"`
}

type dockerAuthEntry struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Auth     string `json:"auth"`
}

// runOCIPullRefresh mints a short-lived K8s TokenRequest assertion for
// hanzo-build:hanzo-pusher, exchanges it at Hanzo IAM (RFC 7523 jwt-bearer)
// for a read:package JWT scoped to https://factory.hanzo.ai, pre-flight
// verifies Forge /v2/token (fail-closed), and patches all target
// kubernetes.io/dockerconfigjson Secrets while preserving ghcr.io and any
// other existing registry credentials.
func runOCIPullRefresh(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg ociPullRefreshParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("oci-pull-refresh params: %w", err)
		}
	}
	cfg.withDefaults()

	cs := activityKube().kubeClient()
	if cs == nil {
		return "", fmt.Errorf("oci-pull-refresh: kubernetes client not available")
	}

	// 1. Mint short-lived ServiceAccount TokenRequest bound to cfg.Audience.
	trReq := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{cfg.Audience},
			ExpirationSeconds: &cfg.ExpirationSeconds,
		},
	}
	trResp, err := cs.CoreV1().ServiceAccounts(cfg.ServiceAccountNamespace).CreateToken(
		ctx, cfg.ServiceAccountName, trReq, metav1.CreateOptions{},
	)
	if err != nil {
		return "", fmt.Errorf("mint %s:%s SA token: %w", cfg.ServiceAccountNamespace, cfg.ServiceAccountName, err)
	}
	saJWT := strings.TrimSpace(trResp.Status.Token)
	if !looksLikeJWT(saJWT) {
		return "", fmt.Errorf("minted %s:%s SA token is not a valid JWT", cfg.ServiceAccountNamespace, cfg.ServiceAccountName)
	}

	// 2. Exchange SA JWT via RFC 7523 jwt-bearer at IAM for read:package token.
	form := url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"assertion":  {saJWT},
		"scope":      {cfg.Scope},
		"resource":   {cfg.Resource},
	}
	iamCtx, cancelIAM := context.WithTimeout(ctx, 20*time.Second)
	defer cancelIAM()
	iamReq, err := http.NewRequestWithContext(iamCtx, http.MethodPost, cfg.IAMURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("build IAM request: %w", err)
	}
	iamReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	iamResp, err := httpDo(iamReq)
	if err != nil {
		return "", fmt.Errorf("IAM token exchange: %w", err)
	}
	iamBody, _ := io.ReadAll(io.LimitReader(iamResp.Body, 1<<16))
	_ = iamResp.Body.Close()
	if iamResp.StatusCode < 200 || iamResp.StatusCode > 299 {
		return "", fmt.Errorf("IAM token exchange returned HTTP %d", iamResp.StatusCode)
	}
	var tokenOut struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(iamBody, &tokenOut); err != nil {
		return "", fmt.Errorf("decode IAM token response: %w", err)
	}
	iamTok := strings.TrimSpace(tokenOut.AccessToken)
	if !looksLikeJWT(iamTok) {
		return "", fmt.Errorf("IAM returned invalid access_token")
	}

	// 3. Pre-flight verify Forge /v2/token accepts the minted token (fail closed).
	fgCtx, cancelFG := context.WithTimeout(ctx, 20*time.Second)
	defer cancelFG()
	fgReq, err := http.NewRequestWithContext(fgCtx, http.MethodGet, cfg.ForgeTokenURL, nil)
	if err != nil {
		return "", fmt.Errorf("build Forge pre-flight request: %w", err)
	}
	fgReq.SetBasicAuth(cfg.Username, iamTok)
	fgResp, err := httpDo(fgReq)
	if err != nil {
		return "", fmt.Errorf("Forge /v2/token pre-flight: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(fgResp.Body, 4096))
	_ = fgResp.Body.Close()
	if fgResp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Forge /v2/token pre-flight failed (HTTP %d); refusing to patch secrets", fgResp.StatusCode)
	}

	// 4. Patch every target Secret's .dockerconfigjson, preserving ghcr.io & other registries.
	authVal := base64.StdEncoding.EncodeToString([]byte(cfg.Username + ":" + iamTok))
	entryBytes, err := json.Marshal(dockerAuthEntry{
		Username: cfg.Username,
		Password: iamTok,
		Auth:     authVal,
	})
	if err != nil {
		return "", fmt.Errorf("marshal registry auth: %w", err)
	}

	refreshed := 0
	preservedGHCR := 0
	for _, target := range cfg.Targets {
		ns, secName, ok := strings.Cut(strings.TrimSpace(target), ":")
		if !ok || ns == "" || secName == "" {
			return "", fmt.Errorf("invalid target %q (want namespace:secret)", target)
		}
		sec, err := cs.CoreV1().Secrets(ns).Get(ctx, secName, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get secret %s/%s: %w", ns, secName, err)
		}
		doc := dockerConfigDoc{Auths: map[string]json.RawMessage{}}
		if cur := sec.Data[".dockerconfigjson"]; len(cur) > 0 {
			var parsed dockerConfigDoc
			if json.Unmarshal(cur, &parsed) == nil && parsed.Auths != nil {
				doc.Auths = parsed.Auths
			}
		}
		if _, hasGHCR := doc.Auths["ghcr.io"]; hasGHCR {
			preservedGHCR++
		}
		doc.Auths[cfg.Registry] = entryBytes

		merged, err := json.Marshal(doc)
		if err != nil {
			return "", fmt.Errorf("marshal dockerconfigjson for %s/%s: %w", ns, secName, err)
		}
		patch, err := json.Marshal(map[string]any{
			"data": map[string]string{
				".dockerconfigjson": base64.StdEncoding.EncodeToString(merged),
			},
		})
		if err != nil {
			return "", fmt.Errorf("marshal patch for %s/%s: %w", ns, secName, err)
		}
		if _, err := cs.CoreV1().Secrets(ns).Patch(
			ctx, secName, types.StrategicMergePatchType, patch,
			metav1.PatchOptions{FieldManager: "cloud-cron"},
		); err != nil {
			return "", fmt.Errorf("patch secret %s/%s: %w", ns, secName, err)
		}
		refreshed++
	}

	gitRefreshed := 0
	if len(cfg.GitTargets) > 0 {
		gitForm := url.Values{
			"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
			"assertion":  {saJWT},
			"scope":      {cfg.GitScope},
			"resource":   {cfg.Resource},
		}
		gitCtx, cancelGit := context.WithTimeout(ctx, 20*time.Second)
		defer cancelGit()
		gitReq, err := http.NewRequestWithContext(gitCtx, http.MethodPost, cfg.IAMURL, strings.NewReader(gitForm.Encode()))
		if err != nil {
			return "", fmt.Errorf("build git IAM request: %w", err)
		}
		gitReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		gitResp, err := httpDo(gitReq)
		if err != nil {
			return "", fmt.Errorf("git IAM token exchange: %w", err)
		}
		gitBody, _ := io.ReadAll(io.LimitReader(gitResp.Body, 1<<16))
		_ = gitResp.Body.Close()
		if gitResp.StatusCode < 200 || gitResp.StatusCode > 299 {
			return "", fmt.Errorf("git IAM token exchange returned HTTP %d", gitResp.StatusCode)
		}
		var gitTokOut struct {
			AccessToken string `json:"access_token"`
		}
		if err := json.Unmarshal(gitBody, &gitTokOut); err != nil {
			return "", fmt.Errorf("decode git IAM token response: %w", err)
		}
		gitTok := strings.TrimSpace(gitTokOut.AccessToken)
		if !looksLikeJWT(gitTok) {
			return "", fmt.Errorf("IAM returned invalid git access_token")
		}
		gitPatch, err := json.Marshal(map[string]any{
			"data": map[string]string{
				"password": base64.StdEncoding.EncodeToString([]byte(gitTok)),
			},
		})
		if err != nil {
			return "", fmt.Errorf("marshal git secret patch: %w", err)
		}
		for _, target := range cfg.GitTargets {
			ns, secName, ok := strings.Cut(strings.TrimSpace(target), ":")
			if !ok || ns == "" || secName == "" {
				return "", fmt.Errorf("invalid git target %q (want namespace:secret)", target)
			}
			if _, err := cs.CoreV1().Secrets(ns).Patch(
				ctx, secName, types.StrategicMergePatchType, gitPatch,
				metav1.PatchOptions{FieldManager: "cloud-cron"},
			); err != nil {
				return "", fmt.Errorf("patch git secret %s/%s: %w", ns, secName, err)
			}
			gitRefreshed++
		}
	}

	return fmt.Sprintf("refreshed %d secrets for %s (forge pre-flight 200, preserved ghcr.io on %d/%d, gitTargets=%d)",
		refreshed, cfg.Registry, preservedGHCR, refreshed, gitRefreshed), nil
}

func looksLikeJWT(s string) bool {
	parts := strings.Split(s, ".")
	return len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != ""
}
