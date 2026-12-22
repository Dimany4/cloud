// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	hs3 "github.com/hanzos3/go"
	"hanzo.ai/cloud/sdk/env"
	"hanzo.ai/cloud/sdk/object"
)

type s3BackupParams struct {
	StatusBucket    string   `json:"statusBucket,omitempty"`
	ArchiveEndpoint string   `json:"archiveEndpoint,omitempty"` // optional secondary S3 archive target
	ArchiveBucket   string   `json:"archiveBucket,omitempty"`   // bucket on archive target (default hanzo-s3-mirror)
	SkipBuckets     []string `json:"skipBuckets,omitempty"`
	MaxSyncObjects  int      `json:"maxSyncObjects,omitempty"` // cap incremental copies per tick (default 500)
	Keep            int      `json:"keep,omitempty"`
}

var defaultS3SkipBuckets = []string{
	"hanzo-sql-backups",
	"hanzo-datastore-backups",
	"hanzo-kv-backups",
	"hanzo-base-backups",
	"hanzo-git-backups",
	"hanzo-backup",
	"cloud-backup",
	"buildcache",
	"git",
}

func (p *s3BackupParams) withDefaults() {
	if p.StatusBucket == "" {
		p.StatusBucket = defaultBackupStatusBucket
	}
	if p.ArchiveEndpoint == "" {
		p.ArchiveEndpoint = env.Or("BACKUP_ARCHIVE_ENDPOINT", "")
	}
	if p.ArchiveBucket == "" {
		p.ArchiveBucket = "hanzo-s3-mirror"
	}
	if len(p.SkipBuckets) == 0 {
		p.SkipBuckets = append([]string(nil), defaultS3SkipBuckets...)
	}
	if p.MaxSyncObjects <= 0 {
		p.MaxSyncObjects = 500
	}
	if p.Keep <= 0 {
		p.Keep = defaultBackupRetention
	}
}

type s3BucketInventory struct {
	Name      string `json:"name"`
	Objects   int64  `json:"objects"`
	Bytes     int64  `json:"bytes"`
	Synced    int64  `json:"synced,omitempty"`
	CatalogH  string `json:"catalog_sha256"`
	NewestMod string `json:"newest_mod,omitempty"`
}

type s3BackupManifest struct {
	Kind         string              `json:"kind"`
	Stamp        string              `json:"stamp"`
	At           string              `json:"at"`
	Buckets      []s3BucketInventory `json:"buckets"`
	TotalObjects int64               `json:"total_objects"`
	TotalBytes   int64               `json:"total_bytes"`
	SyncedCount  int64               `json:"synced_count"`
}

// runS3Backup enumerates live sts/s3 (s3-ha) buckets (excluding backup and
// ephemeral cache buckets), computes deterministic per-bucket object catalog
// SHA-256 digests, optionally incrementally replicates changed objects to a
// secondary archive S3 endpoint, writes a SHA-256 verified inventory manifest
// to s3://hanzo-backup/s3-inventory/, and updates admin.hanzo.ai status.
func runS3Backup(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg s3BackupParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("s3-backup params: %w", err)
		}
	}
	cfg.withDefaults()

	store, err := openBackupStore()
	if err != nil {
		return "", err
	}
	archiveCli, err := openArchiveS3Client(cfg.ArchiveEndpoint)
	if err != nil {
		return "", err
	}
	if archiveCli != nil {
		if exists, err := archiveCli.BucketExists(ctx, cfg.ArchiveBucket); err == nil && !exists {
			_ = archiveCli.MakeBucket(ctx, cfg.ArchiveBucket, hs3.MakeBucketOptions{Region: env.Or("S3_REGION", "us-east-1")})
		}
	}

	skip := make(map[string]bool, len(cfg.SkipBuckets))
	for _, b := range cfg.SkipBuckets {
		skip[strings.TrimSpace(b)] = true
	}

	buckets, err := store.Buckets(ctx)
	if err != nil {
		return "", fmt.Errorf("list s3 buckets: %w", err)
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Name < buckets[j].Name })

	stamp := backupStamp()
	manifest := s3BackupManifest{
		Kind:  "s3-inventory",
		Stamp: stamp,
		At:    time.Now().UTC().Format(time.RFC3339),
	}

	syncRemaining := cfg.MaxSyncObjects
	for _, b := range buckets {
		if skip[b.Name] || strings.HasSuffix(b.Name, "-ci-cache") {
			continue
		}
		catHash := sha256.New()
		inv := s3BucketInventory{Name: b.Name}
		var newest time.Time
		for info, lerr := range store.List(ctx, b.Name, object.List{}) {
			if lerr != nil {
				return "", fmt.Errorf("list bucket %s: %w", b.Name, lerr)
			}
			if info.Dir || isEphemeralS3Key(info.Key) {
				continue
			}
			inv.Objects++
			inv.Bytes += info.Size
			if info.Modified.After(newest) {
				newest = info.Modified
			}
			fmt.Fprintf(catHash, "%s\t%d\t%s\n", info.Key, info.Size, info.ETag)

			if archiveCli != nil && syncRemaining > 0 && info.Size <= 64<<20 {
				dstKey := b.Name + "/" + info.Key
				st, serr := archiveCli.StatObject(ctx, cfg.ArchiveBucket, dstKey, hs3.StatObjectOptions{})
				if serr != nil || st.Size != info.Size {
					if cerr := copyObjectToArchive(ctx, store, archiveCli, b.Name, info.Key, cfg.ArchiveBucket, dstKey, info.Size); cerr != nil {
						return "", cerr
					}
					inv.Synced++
					manifest.SyncedCount++
					syncRemaining--
				}
			}
		}
		inv.CatalogH = hex.EncodeToString(catHash.Sum(nil))
		if !newest.IsZero() {
			inv.NewestMod = newest.UTC().Format(time.RFC3339)
		}
		manifest.Buckets = append(manifest.Buckets, inv)
		manifest.TotalObjects += inv.Objects
		manifest.TotalBytes += inv.Bytes
	}

	rawJSON, err := json.MarshalIndent(manifest, "", "  ")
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

	key := fmt.Sprintf("s3-inventory/s3-%s.json.gz", stamp)
	shaHex, written, err := putBytesVerified(ctx, store, cfg.StatusBucket, key, gzBuf.Bytes(), "application/gzip")
	if err != nil {
		return "", err
	}
	pruneSnapshots(ctx, store, cfg.StatusBucket, "s3-inventory/s3-", cfg.Keep)

	note := fmt.Sprintf("%d buckets, %d objects (%d synced), %dB total, manifest sha256 %s",
		len(manifest.Buckets), manifest.TotalObjects, manifest.SyncedCount, manifest.TotalBytes, shortSHA(shaHex))
	if err := writeBackupStatus(ctx, store, cfg.StatusBucket, "s3-backup", manifest.TotalBytes, shaHex, note); err != nil {
		return "", err
	}
	return fmt.Sprintf("s3-backup ok: %s (%d buckets, %d objects, %dB manifest, sha256=%s)",
		key, len(manifest.Buckets), manifest.TotalObjects, written, shortSHA(shaHex)), nil
}

func isEphemeralS3Key(key string) bool {
	return strings.Contains(key, "/.uploads") ||
		strings.HasPrefix(key, ".uploads") ||
		strings.Contains(key, "/.probe/") ||
		strings.HasPrefix(key, ".probe/") ||
		strings.HasSuffix(key, ".tmp")
}

func copyObjectToArchive(ctx context.Context, src object.Store, dst *hs3.Client, srcBucket, srcKey, dstBucket, dstKey string, size int64) error {
	body, err := src.Open(ctx, srcBucket, srcKey, object.Get{})
	if err != nil {
		return fmt.Errorf("archive mirror open %s/%s: %w", srcBucket, srcKey, err)
	}
	defer body.Close()

	h := sha256.New()
	info, err := dst.PutObject(ctx, dstBucket, dstKey, io.TeeReader(body, h), size, hs3.PutObjectOptions{
		ContentType: body.Info.ContentType,
	})
	if err != nil {
		return fmt.Errorf("archive mirror put %s/%s: %w", dstBucket, dstKey, err)
	}
	if size >= 0 && info.Size != size {
		return fmt.Errorf("archive mirror size mismatch for %s/%s: got %d, want %d", dstBucket, dstKey, info.Size, size)
	}
	return nil
}
