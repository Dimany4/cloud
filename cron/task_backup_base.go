// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hanzoai/pgx/v5"
	"hanzo.ai/cloud/internal/driver/pq"
	"hanzo.ai/cloud/sdk/env"
)

type baseBackupParams struct {
	DSN          string `json:"dsn,omitempty"`
	DataDir      string `json:"dataDir,omitempty"`
	Bucket       string `json:"bucket,omitempty"`
	StatusBucket string `json:"statusBucket,omitempty"`
	Keep         int    `json:"keep,omitempty"`
}

func (p *baseBackupParams) withDefaults() {
	if p.DSN == "" {
		p.DSN = env.First("CLOUD_SQL_ADMIN_DSN", "CLOUD_SQL_DSN")
	}
	if p.DataDir == "" {
		p.DataDir = env.Or("CLOUD_DATA_DIR", "/var/lib/cloud")
	}
	if p.Bucket == "" {
		p.Bucket = "hanzo-base-backups"
	}
	if p.StatusBucket == "" {
		p.StatusBucket = defaultBackupStatusBucket
	}
	if p.Keep <= 0 {
		p.Keep = defaultBackupRetention
	}
}

type baseSchemaSummary struct {
	Schema string   `json:"schema"`
	Tables []string `json:"tables"`
	Bytes  int64    `json:"bytes"`
}

type baseBackupManifest struct {
	Kind       string              `json:"kind"`
	Stamp      string              `json:"stamp"`
	At         string              `json:"at"`
	Schemas    []baseSchemaSummary `json:"schemas"`
	LocalFiles int                 `json:"local_files"`
}

// baseSchemasFn collects Base schema metadata from hanzo-sql. Swappable in tests.
var baseSchemasFn = collectBaseSchemas

// runBaseBackup creates a SHA-256 verified gzipped tar archive of Hanzo Base
// schema metadata (from hanzo-sql) plus any local non-WAL Base/app data files
// under DataDir, uploads directly to sts/s3 (s3-ha) with full readback
// verification, prunes old snapshots, and updates admin.hanzo.ai status.
func runBaseBackup(ctx context.Context, raw json.RawMessage) (string, error) {
	var cfg baseBackupParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return "", fmt.Errorf("base-backup params: %w", err)
		}
	}
	cfg.withDefaults()

	store, err := openBackupStore()
	if err != nil {
		return "", err
	}
	stamp := backupStamp()

	var schemas []baseSchemaSummary
	if cfg.DSN != "" {
		schemas, err = baseSchemasFn(ctx, cfg.DSN)
		if err != nil {
			return "", fmt.Errorf("collect base schemas: %w", err)
		}
	}

	tmp, err := os.CreateTemp("", "hanzo-base-backup-*.tar.gz")
	if err != nil {
		return "", fmt.Errorf("create temp archive: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	localFiles, err := buildBaseArchive(tmp, stamp, schemas, cfg.DataDir)
	closeErr := tmp.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}

	key := fmt.Sprintf("snapshots/base-%s.tar.gz", stamp)
	shaHex, written, err := putFileVerified(ctx, store, cfg.Bucket, key, tmpPath, "application/gzip")
	if err != nil {
		return "", err
	}
	pruneSnapshots(ctx, store, cfg.Bucket, "snapshots/base-", cfg.Keep)

	note := fmt.Sprintf("in-process snapshot, %d schemas, %d files, %dB, read back sha256 %s",
		len(schemas), localFiles, written, shortSHA(shaHex))
	if err := writeBackupStatus(ctx, store, cfg.StatusBucket, "base-backup", written, shaHex, note); err != nil {
		return "", err
	}
	return fmt.Sprintf("base-backup ok: %s (%d schemas, %d files, %dB, sha256=%s)",
		key, len(schemas), localFiles, written, shortSHA(shaHex)), nil
}

func buildBaseArchive(w io.Writer, stamp string, schemas []baseSchemaSummary, dataDir string) (int, error) {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)

	localFiles := 0
	if dataDir != "" {
		if info, err := os.Stat(dataDir); err == nil && info.IsDir() {
			err = filepath.WalkDir(dataDir, func(path string, d fs.DirEntry, werr error) error {
				if werr != nil {
					return nil // skip transient unreadable files
				}
				if d.IsDir() {
					return nil
				}
				name := d.Name()
				if strings.HasSuffix(name, ".db-wal") || strings.HasSuffix(name, ".db-shm") || strings.HasSuffix(name, ".lock") {
					return nil
				}
				fi, serr := d.Info()
				if serr != nil || !fi.Mode().IsRegular() {
					return nil
				}
				// Skip oversized transient files (>16 MiB) so in-process archive stays bounded.
				if fi.Size() > 16<<20 {
					return nil
				}
				rel, rerr := filepath.Rel(dataDir, path)
				if rerr != nil {
					return nil
				}
				f, oerr := os.Open(path)
				if oerr != nil {
					return nil
				}
				data, rerr := io.ReadAll(io.LimitReader(f, (16<<20)+1))
				_ = f.Close()
				if rerr != nil || len(data) > 16<<20 {
					return nil
				}
				hdr := &tar.Header{
					Name:    "files/" + filepath.ToSlash(rel),
					Mode:    0o644,
					Size:    int64(len(data)),
					ModTime: fi.ModTime().UTC(),
				}
				if err := tw.WriteHeader(hdr); err != nil {
					return err
				}
				if _, err := tw.Write(data); err != nil {
					return err
				}
				localFiles++
				return nil
			})
			if err != nil {
				_ = tw.Close()
				_ = gz.Close()
				return 0, fmt.Errorf("walk dataDir %s: %w", dataDir, err)
			}
		}
	}

	manifest := baseBackupManifest{
		Kind:       "base-snapshot",
		Stamp:      stamp,
		At:         time.Now().UTC().Format(time.RFC3339),
		Schemas:    schemas,
		LocalFiles: localFiles,
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return 0, err
	}
	if err := tw.WriteHeader(&tar.Header{
		Name:    "manifest.json",
		Mode:    0o644,
		Size:    int64(len(manifestBytes)),
		ModTime: time.Now().UTC(),
	}); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return 0, err
	}
	if _, err := tw.Write(manifestBytes); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return 0, err
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		return 0, err
	}
	if err := gz.Close(); err != nil {
		return 0, err
	}
	return localFiles, nil
}

func collectBaseSchemas(ctx context.Context, dsn string) ([]baseSchemaSummary, error) {
	pgCfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse SQL DSN: %w", err)
	}
	if pgCfg.TLSConfig != nil {
		tlsCfg, terr := pq.EnforceTLS(pgCfg.TLSConfig)
		if terr != nil {
			return nil, terr
		}
		pgCfg.TLSConfig = tlsCfg
	}
	conn, err := pgx.ConnectConfig(ctx, pgCfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx)

	rows, err := conn.Query(ctx, `
		SELECT table_schema, table_name,
		       coalesce(pg_total_relation_size(quote_ident(table_schema) || '.' || quote_ident(table_name)), 0)
		FROM information_schema.tables
		WHERE table_type = 'BASE TABLE'
		  AND table_schema NOT IN ('pg_catalog', 'information_schema')
		  AND (table_schema LIKE '%base%' OR table_schema = 'public')
		ORDER BY table_schema, table_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	bySchema := map[string]*baseSchemaSummary{}
	var order []string
	for rows.Next() {
		var schema, table string
		var sz int64
		if err := rows.Scan(&schema, &table, &sz); err != nil {
			return nil, err
		}
		s := bySchema[schema]
		if s == nil {
			s = &baseSchemaSummary{Schema: schema}
			bySchema[schema] = s
			order = append(order, schema)
		}
		s.Tables = append(s.Tables, table)
		s.Bytes += sz
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]baseSchemaSummary, 0, len(order))
	for _, k := range order {
		out = append(out, *bySchema[k])
	}
	return out, nil
}
