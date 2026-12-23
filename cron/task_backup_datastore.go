// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"

	"hanzo.ai/cloud/datastore"
	"hanzo.ai/cloud/sdk/env"
	"hanzo.ai/cloud/sdk/object"
)

type datastoreBackupParams struct {
	Bucket       string `json:"bucket,omitempty"`
	StatusBucket string `json:"statusBucket,omitempty"`
	S3URL        string `json:"s3URL,omitempty"`        // S3 HTTP URL reachable from Datastore server (default http://s3-ha:9005)
	FullInterval string `json:"fullInterval,omitempty"` // default 24h
	RetainDays   int    `json:"retainDays,omitempty"`   // default 30
	MinKeep      int    `json:"minKeep,omitempty"`      // default 3
	ForceFull    bool   `json:"forceFull,omitempty"`
}

func (p *datastoreBackupParams) withDefaults() {
	if p.Bucket == "" {
		p.Bucket = "hanzo-datastore-backups"
	}
	if p.StatusBucket == "" {
		p.StatusBucket = defaultBackupStatusBucket
	}
	if p.S3URL == "" {
		ep := strings.TrimSpace(env.Or("BACKUP_DATASTORE_S3_URL", ""))
		if ep == "" {
			ep = "http://s3-ha:9005"
		}
		p.S3URL = strings.TrimRight(ep, "/")
	}
	if p.FullInterval == "" {
		p.FullInterval = "24h"
	}
	if p.RetainDays <= 0 {
		p.RetainDays = 30
	}
	if p.MinKeep <= 0 {
		p.MinKeep = 3
	}
}

var (
	dsIdentRe    = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	dsQueryFn    = datastore.Query
	dsReadyFn    = datastore.Ready
	dsBackupS3AK = func() string { return env.Or("S3_ADMIN_ACCESS_KEY", "") }
	dsBackupS3SK = func() string { return env.Or("S3_ADMIN_SECRET_KEY", "") }
)

// runDatastoreBackup manages ClickHouse / Hanzo Datastore full .tar backups
// directly on sts/s3 (s3-ha) with end-to-end streaming tar + SHA-256 readback
// verification — zero K8s Job pods, zero external binaries.
func runDatastoreBackup(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg datastoreBackupParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("datastore-backup params: %w", err)
		}
	}
	cfg.withDefaults()

	fullEvery, err := time.ParseDuration(cfg.FullInterval)
	if err != nil || fullEvery <= 0 {
		fullEvery = 24 * time.Hour
	}

	store, err := openBackupStore()
	if err != nil {
		return "", err
	}
	if err := store.Ensure(ctx, cfg.Bucket); err != nil {
		return "", fmt.Errorf("ensure bucket %s: %w", cfg.Bucket, err)
	}

	// 1. Discover existing verified full-*.tar backups in chain/.
	const prefix = "chain/"
	tars := map[string]int64{}
	oks := map[string]bool{}
	for info, lerr := range store.List(ctx, cfg.Bucket, object.List{Prefix: prefix + "full-"}) {
		if lerr != nil {
			return "", fmt.Errorf("list %s/%s: %w", cfg.Bucket, prefix, lerr)
		}
		if info.Dir {
			continue
		}
		base := strings.TrimPrefix(info.Key, prefix)
		switch {
		case strings.HasSuffix(base, ".tar.ok"):
			oks[strings.TrimSuffix(base, ".tar.ok")] = true
		case strings.HasSuffix(base, ".tar"):
			tars[strings.TrimSuffix(base, ".tar")] = info.Size
		}
	}
	var validFulls []string
	for name := range oks {
		if tars[name] > 0 {
			validFulls = append(validFulls, name)
		}
	}
	sort.Strings(validFulls)

	var target string
	needFresh := cfg.ForceFull
	if !needFresh && len(validFulls) > 0 {
		newest := validFulls[len(validFulls)-1]
		if ts, ok := parseFullStamp(newest); ok && time.Since(ts) < fullEvery {
			target = newest
		} else {
			needFresh = true
		}
	} else {
		needFresh = true
	}

	// 2. If due, issue native ClickHouse BACKUP DATABASE ... TO S3(...) directly.
	if needFresh {
		if !dsReadyFn() {
			return "", fmt.Errorf("datastore-backup: datastore connection not ready")
		}
		dbs, err := listDatastoreDatabases(ctx)
		if err != nil {
			return "", err
		}
		if len(dbs) == 0 {
			return "", fmt.Errorf("datastore-backup: no non-system databases found")
		}
		ak, sk := dsBackupS3AK(), dsBackupS3SK()
		if ak == "" || sk == "" {
			return "", fmt.Errorf("datastore-backup: S3_ADMIN_ACCESS_KEY/SECRET_KEY required")
		}
		target = "full-" + backupStamp()
		dbClauses := make([]string, 0, len(dbs))
		for _, db := range dbs {
			dbClauses = append(dbClauses, "DATABASE `"+db+"`")
		}
		s3Target := fmt.Sprintf("%s/%s/%s%s.tar", cfg.S3URL, cfg.Bucket, prefix, target)
		stmt := fmt.Sprintf("BACKUP %s TO S3('%s', '%s', '%s') SETTINGS allow_s3_native_copy=0, max_backup_bandwidth=30000000, archive_adaptive_buffer_max_size_bytes=268435456, max_execution_time=0",
			strings.Join(dbClauses, ", "),
			escapeSingleQuote(s3Target),
			escapeSingleQuote(ak),
			escapeSingleQuote(sk),
		)
		rows, err := dsQueryFn(ctx, stmt)
		if err != nil {
			return "", fmt.Errorf("datastore BACKUP TO S3: %w", err)
		}
		if len(rows) > 0 {
			if status, _ := rows[0]["status"].(string); status != "" && status != "BACKUP_CREATED" {
				return "", fmt.Errorf("datastore backup unexpected status %q", status)
			}
		}
	}

	// 3. End-to-end streaming tar + SHA-256 readback verification of target.tar.
	tarKey := prefix + target + ".tar"
	info, err := store.Stat(ctx, cfg.Bucket, tarKey)
	if err != nil {
		return "", fmt.Errorf("stat %s/%s: %w", cfg.Bucket, tarKey, err)
	}
	if info.Size <= 0 {
		return "", fmt.Errorf("datastore backup %s is empty", tarKey)
	}

	body, err := store.Open(ctx, cfg.Bucket, tarKey, object.Get{})
	if err != nil {
		return "", fmt.Errorf("open %s/%s for verify: %w", cfg.Bucket, tarKey, err)
	}
	members, listing, shaHex, readBytes, verr := verifyTarStream(body, info.Size)
	_ = body.Close()
	if verr != nil {
		// Malformed archive is no backup: clear its .tar.ok marker so next run plans a fresh full.
		_ = store.Remove(ctx, cfg.Bucket, prefix+target+".tar.ok")
		return "", fmt.Errorf("verify %s: %w", tarKey, verr)
	}

	okKey := prefix + target + ".tar.ok"
	if needFresh {
		listKey := prefix + target + ".tar.list"
		_, _ = store.Put(ctx, cfg.Bucket, listKey, strings.NewReader(listing), int64(len(listing)), object.Put{
			ContentType: "text/plain; charset=utf-8",
		})
		marker := fmt.Sprintf("bytes=%d\nmembers=%d\nsha256=%s\n", readBytes, members, shaHex)
		if _, err := store.Put(ctx, cfg.Bucket, okKey, strings.NewReader(marker), int64(len(marker)), object.Put{
			ContentType: "text/plain; charset=utf-8",
		}); err != nil {
			return "", fmt.Errorf("write %s: %w", okKey, err)
		}
	} else {
		// Verify existing .tar.ok marker agrees with the live readback SHA-256.
		if mBody, merr := store.Open(ctx, cfg.Bucket, okKey, object.Get{}); merr == nil {
			rawMarker, _ := io.ReadAll(io.LimitReader(mBody, 4096))
			_ = mBody.Close()
			for _, line := range strings.Split(string(rawMarker), "\n") {
				if want, ok := strings.CutPrefix(strings.TrimSpace(line), "sha256="); ok && want != "" && want != shaHex {
					_ = store.Remove(ctx, cfg.Bucket, okKey)
					return "", fmt.Errorf("%s readback sha256 %s != marker %s", tarKey, shaHex, want)
				}
			}
		}
	}

	// 4. Retire fulls older than RetainDays while keeping at least MinKeep.
	retireDatastoreFulls(ctx, store, cfg.Bucket, prefix, validFulls, target, cfg.RetainDays, cfg.MinKeep)

	note := fmt.Sprintf("daily full %s, read end to end: %d members, %dB, sha256 %s", target, members, readBytes, shortSHA(shaHex))
	if err := writeBackupStatus(ctx, store, cfg.StatusBucket, "datastore-backup", readBytes, shaHex, note); err != nil {
		return "", err
	}
	return fmt.Sprintf("datastore-backup ok: %s (%d members, %dB, sha256=%s)", tarKey, members, readBytes, shortSHA(shaHex)), nil
}

func listDatastoreDatabases(ctx context.Context) ([]string, error) {
	rows, err := dsQueryFn(ctx, "SELECT name FROM system.databases WHERE name NOT IN ('system','INFORMATION_SCHEMA','information_schema') ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("list datastore databases: %w", err)
	}
	var out []string
	for _, r := range rows {
		name, _ := r["name"].(string)
		if name == "" || !dsIdentRe.MatchString(name) {
			continue
		}
		out = append(out, name)
	}
	return out, nil
}

// verifyTarStream reads a tar stream end to end, verifying every tar header
// and member body, exact byte length, and returning member count, listing, and
// streaming SHA-256 digest.
func verifyTarStream(r io.Reader, wantBytes int64) (members int, listing string, shaHex string, gotBytes int64, err error) {
	h := sha256.New()
	cr := &countingReader{r: io.TeeReader(r, h)}
	tr := tar.NewReader(cr)
	var listBuf bytes.Buffer
	for {
		hdr, terr := tr.Next()
		if terr == io.EOF {
			break
		}
		if terr != nil {
			return 0, "", "", cr.n, fmt.Errorf("corrupt tar header: %w", terr)
		}
		if _, cerr := io.Copy(io.Discard, tr); cerr != nil {
			return 0, "", "", cr.n, fmt.Errorf("corrupt tar member %q: %w", hdr.Name, cerr)
		}
		members++
		fmt.Fprintf(&listBuf, "%d\t%s\n", hdr.Size, hdr.Name)
	}
	// Drain trailing zero blocks so hash and byte count cover the entire object.
	if _, derr := io.Copy(io.Discard, cr); derr != nil {
		return 0, "", "", cr.n, fmt.Errorf("read tar trailer: %w", derr)
	}
	if members == 0 {
		return 0, "", "", cr.n, fmt.Errorf("tar archive contains zero members")
	}
	if wantBytes > 0 && cr.n != wantBytes {
		return 0, "", "", cr.n, fmt.Errorf("tar byte count mismatch: read %d, stored %d", cr.n, wantBytes)
	}
	return members, listBuf.String(), hex.EncodeToString(h.Sum(nil)), cr.n, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func parseFullStamp(name string) (time.Time, bool) {
	raw, ok := strings.CutPrefix(name, "full-")
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse("20060102-150405", raw)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

func retireDatastoreFulls(ctx context.Context, store object.Store, bucket, prefix string, existing []string, current string, retainDays, minKeep int) {
	all := append([]string(nil), existing...)
	found := false
	for _, x := range all {
		if x == current {
			found = true
			break
		}
	}
	if !found {
		all = append(all, current)
	}
	sort.Strings(all)
	if len(all) <= minKeep {
		return
	}
	cutoff := time.Now().UTC().Add(-time.Duration(retainDays) * 24 * time.Hour)
	for _, name := range all[:len(all)-minKeep] {
		ts, ok := parseFullStamp(name)
		if !ok || !ts.Before(cutoff) {
			continue
		}
		_ = store.Remove(ctx, bucket, prefix+name+".tar.list")
		_ = store.Remove(ctx, bucket, prefix+name+".tar.ok")
		_ = store.Remove(ctx, bucket, prefix+name+".tar")
	}
}

func escapeSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
