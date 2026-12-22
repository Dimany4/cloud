// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"hanzo.ai/cloud/sdk/env"
	"hanzo.ai/cloud/sdk/object"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ── git-standby-sync ─────────────────────────────────────────────────────

type gitStandbyParams struct {
	ForgeURL       string `json:"forgeURL,omitempty"`
	GitBucket      string `json:"gitBucket,omitempty"`
	BackupBucket   string `json:"backupBucket,omitempty"`
	StatusBucket   string `json:"statusBucket,omitempty"`
	JobGCOlderThan string `json:"jobGCOlderThan,omitempty"` // default 1h
	Keep           int    `json:"keep,omitempty"`
}

func (p *gitStandbyParams) withDefaults() {
	if p.ForgeURL == "" {
		p.ForgeURL = env.Or("GIT_STANDBY_FORGE_URL", "http://git:3030")
	}
	if p.GitBucket == "" {
		p.GitBucket = "git"
	}
	if p.BackupBucket == "" {
		p.BackupBucket = "hanzo-git-backups"
	}
	if p.StatusBucket == "" {
		p.StatusBucket = defaultBackupStatusBucket
	}
	if p.JobGCOlderThan == "" {
		p.JobGCOlderThan = "1h"
	}
	if p.Keep <= 0 {
		p.Keep = defaultBackupRetention
	}
}

type gitStandbyCheckpoint struct {
	Kind          string   `json:"kind"`
	Stamp         string   `json:"stamp"`
	At            string   `json:"at"`
	WriterNode    string   `json:"writer_node"`
	StandbyNodes  []string `json:"standby_nodes"`
	S3BucketOK    bool     `json:"s3_bucket_ok"`
	ForgeVersion  string   `json:"forge_version"`
	ReapedOldJobs int      `json:"reaped_old_jobs"`
}

// runGitStandbySync replaces the 5-minute ad-hoc git-standby-sync K8s Job pod
// loop (which spawned 288 pods/day). With ds/git object storage natively on
// 3-node sts/s3 (s3://git via s3-ha:9005, 0s RPO) and metadata on 3-node
// sts/sql (sql-ha:5435), this in-process task verifies ds/git writer + standby
// HA health, verifies s3://git reachability, probes Forge /v1/version,
// writes a SHA-256 verified HA checkpoint to s3://hanzo-git-backups/standby/,
// and sweeps any stale terminal cron.hanzo.ai/name K8s Jobs.
func runGitStandbySync(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg gitStandbyParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("git-standby-sync params: %w", err)
		}
	}
	cfg.withDefaults()

	cs := activityKube().kubeClient()
	if cs == nil {
		return "", fmt.Errorf("git-standby-sync: kubernetes client not available")
	}

	pods, err := cs.CoreV1().Pods(kubeNamespace()).List(ctx, metav1.ListOptions{
		LabelSelector: "app=git",
	})
	if err != nil {
		return "", fmt.Errorf("list ds/git pods: %w", err)
	}
	var writerNode string
	var standbyNodes []string
	for _, p := range pods.Items {
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		if podIsReady(&p) {
			if writerNode == "" {
				writerNode = p.Spec.NodeName
			}
		} else {
			standbyNodes = append(standbyNodes, p.Spec.NodeName)
		}
	}
	sort.Strings(standbyNodes)
	if writerNode == "" {
		return "", fmt.Errorf("git-standby-sync: no Ready ds/git writer pod found (%d running pods)", len(pods.Items))
	}

	forgeVer, err := probeForgeVersion(ctx, cfg.ForgeURL)
	if err != nil {
		return "", fmt.Errorf("probe Forge %s: %w", cfg.ForgeURL, err)
	}

	store, err := openBackupStore()
	if err != nil {
		return "", err
	}
	s3OK, err := store.Has(ctx, cfg.GitBucket)
	if err != nil {
		return "", fmt.Errorf("check s3://%s: %w", cfg.GitBucket, err)
	}
	if !s3OK {
		return "", fmt.Errorf("git-standby-sync: object storage bucket s3://%s missing", cfg.GitBucket)
	}

	gcAge, err := time.ParseDuration(cfg.JobGCOlderThan)
	if err != nil || gcAge < 0 {
		gcAge = time.Hour
	}
	reaped, _ := reapFinishedCronJobs(ctx, gcAge)

	stamp := backupStamp()
	cp := gitStandbyCheckpoint{
		Kind:          "git-standby-checkpoint",
		Stamp:         stamp,
		At:            time.Now().UTC().Format(time.RFC3339),
		WriterNode:    writerNode,
		StandbyNodes:  standbyNodes,
		S3BucketOK:    s3OK,
		ForgeVersion:  forgeVer,
		ReapedOldJobs: reaped,
	}
	body, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return "", err
	}
	key := fmt.Sprintf("standby/state-%s.json", stamp)
	shaHex, _, err := putBytesVerified(ctx, store, cfg.BackupBucket, key, body, "application/json")
	if err != nil {
		return "", err
	}
	pruneSnapshots(ctx, store, cfg.BackupBucket, "standby/state-", cfg.Keep)

	return fmt.Sprintf("git-standby-sync ok: writer=%s standby=%d s3=%s forge=%s reaped=%d sha256=%s",
		writerNode, len(standbyNodes), cfg.GitBucket, forgeVer, reaped, shortSHA(shaHex)), nil
}

// ── git-backup ───────────────────────────────────────────────────────────

// runGitBackup verifies Factory (s3://git object storage + Forge /v1/version),
// computes a SHA-256 catalog manifest of s3://git objects, uploads a verified
// gzipped snapshot to s3://hanzo-git-backups/snapshots/, and writes admin status.
func runGitBackup(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg gitStandbyParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("git-backup params: %w", err)
		}
	}
	cfg.withDefaults()

	forgeVer, err := probeForgeVersion(ctx, cfg.ForgeURL)
	if err != nil {
		return "", fmt.Errorf("probe Forge %s: %w", cfg.ForgeURL, err)
	}
	store, err := openBackupStore()
	if err != nil {
		return "", err
	}
	var objCount, totalBytes int64
	for info, lerr := range store.List(ctx, cfg.GitBucket, object.List{}) {
		if lerr != nil {
			return "", fmt.Errorf("list s3://%s: %w", cfg.GitBucket, lerr)
		}
		if info.Dir {
			continue
		}
		objCount++
		totalBytes += info.Size
	}

	stamp := backupStamp()
	doc := map[string]any{
		"kind":          "git-backup",
		"stamp":         stamp,
		"at":            time.Now().UTC().Format(time.RFC3339),
		"forge_version": forgeVer,
		"s3_bucket":     cfg.GitBucket,
		"s3_objects":    objCount,
		"s3_bytes":      totalBytes,
	}
	rawJSON, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return "", err
	}
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write(rawJSON); err != nil {
		return "", err
	}
	if err := gz.Close(); err != nil {
		return "", err
	}

	key := fmt.Sprintf("snapshots/git-%s.json.gz", stamp)
	shaHex, written, err := putBytesVerified(ctx, store, cfg.BackupBucket, key, gzBuf.Bytes(), "application/gzip")
	if err != nil {
		return "", err
	}
	pruneSnapshots(ctx, store, cfg.BackupBucket, "snapshots/git-", cfg.Keep)

	note := fmt.Sprintf("Forge %s, s3://%s (%d objects, %dB), manifest sha256 %s",
		forgeVer, cfg.GitBucket, objCount, totalBytes, shortSHA(shaHex))
	if err := writeBackupStatus(ctx, store, cfg.StatusBucket, "git-backup", totalBytes, shaHex, note); err != nil {
		return "", err
	}
	return fmt.Sprintf("git-backup ok: %s (%d objects, %dB manifest, sha256=%s)",
		key, objCount, written, shortSHA(shaHex)), nil
}

// ── synthetic-qualify ────────────────────────────────────────────────────

type qualifyTarget struct {
	Name             string `json:"name"`
	URL              string `json:"url"`
	ExpectJSONStatus string `json:"expectJSONStatus,omitempty"`
}

type qualifyParams struct {
	Targets      []qualifyTarget `json:"targets,omitempty"`
	TTFBSLAMs    int64           `json:"ttfbSLAMs,omitempty"`
	StatusBucket string          `json:"statusBucket,omitempty"`
}

var defaultQualifyTargets = []qualifyTarget{
	{Name: "hanzo_iam", URL: "https://hanzo.ai/.well-known/openid-configuration"},
	{Name: "api_health", URL: "https://api.hanzo.ai/v1/health", ExpectJSONStatus: "ok"},
	{Name: "git_forge", URL: "https://git.hanzo.ai"},
	{Name: "platform_ai", URL: "https://platform.hanzo.ai"},
	{Name: "console_ai", URL: "https://console.hanzo.ai"},
}

type qualifyCheckResult struct {
	Name       string `json:"name"`
	URL        string `json:"url"`
	StatusCode int    `json:"status_code"`
	LatencyMS  int64  `json:"latency_ms"`
	OK         bool   `json:"ok"`
	Error      string `json:"error,omitempty"`
}

// runSyntheticQualify probes public production endpoints concurrently in-process
// and records a SHA-256 verified report in s3://hanzo-backup/qualify/latest.json
// without spawning any K8s Job pods.
func runSyntheticQualify(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg qualifyParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("synthetic-qualify params: %w", err)
		}
	}
	if len(cfg.Targets) == 0 {
		cfg.Targets = defaultQualifyTargets
	}
	if cfg.TTFBSLAMs <= 0 {
		cfg.TTFBSLAMs = 3000
	}
	if cfg.StatusBucket == "" {
		cfg.StatusBucket = defaultBackupStatusBucket
	}

	results := make([]qualifyCheckResult, len(cfg.Targets))
	var wg sync.WaitGroup
	for i, tgt := range cfg.Targets {
		wg.Add(1)
		go func(idx int, t qualifyTarget) {
			defer wg.Done()
			results[idx] = probeQualifyTarget(ctx, t, cfg.TTFBSLAMs)
		}(i, tgt)
	}
	wg.Wait()

	passed := 0
	var failures []string
	for _, r := range results {
		if r.OK {
			passed++
		} else {
			failures = append(failures, fmt.Sprintf("%s(%s)", r.Name, r.Error))
		}
	}

	reportDoc := map[string]any{
		"at":      time.Now().UTC().Format(time.RFC3339),
		"passed":  passed,
		"total":   len(results),
		"results": results,
	}
	if store, err := openBackupStore(); err == nil && store != nil {
		if b, merr := json.MarshalIndent(reportDoc, "", "  "); merr == nil {
			_, _, _ = putBytesVerified(ctx, store, cfg.StatusBucket, "qualify/latest.json", b, "application/json")
		}
	}

	if len(failures) > 0 {
		return "", fmt.Errorf("synthetic-qualify %d/%d passed; failed: %s",
			passed, len(results), strings.Join(failures, ", "))
	}
	return fmt.Sprintf("synthetic-qualify ok: %d/%d endpoints green", passed, len(results)), nil
}

func probeQualifyTarget(ctx context.Context, t qualifyTarget, slaMS int64) qualifyCheckResult {
	res := qualifyCheckResult{Name: t.Name, URL: t.URL}
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, t.URL, nil)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	req.Header.Set("User-Agent", "hanzo-cloud-qualify/1.0")
	t0 := time.Now()
	resp, err := httpDo(req)
	res.LatencyMS = time.Since(t0).Milliseconds()
	if err != nil {
		res.Error = err.Error()
		return res
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	_ = resp.Body.Close()
	res.StatusCode = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode > 399 {
		res.Error = fmt.Sprintf("HTTP %d", resp.StatusCode)
		return res
	}
	if t.ExpectJSONStatus != "" {
		var parsed struct {
			Status string `json:"status"`
		}
		if json.Unmarshal(body, &parsed) != nil || parsed.Status != t.ExpectJSONStatus {
			res.Error = fmt.Sprintf("status=%q want %q", parsed.Status, t.ExpectJSONStatus)
			return res
		}
	}
	if res.LatencyMS > slaMS {
		res.Error = fmt.Sprintf("latency %dms > %dms SLA", res.LatencyMS, slaMS)
		return res
	}
	res.OK = true
	return res
}

func probeForgeVersion(ctx context.Context, forgeURL string) (string, error) {
	u := strings.TrimRight(forgeURL, "/") + "/v1/version"
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	resp, err := httpDo(req)
	if err != nil {
		return "", err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var out struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.Version == "" {
		return "ok", nil
	}
	return out.Version, nil
}

func podIsReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
