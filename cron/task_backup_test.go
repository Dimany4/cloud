// Copyright © 2026 Hanzo AI. MIT License.

package cron

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hanzo.ai/cloud/sdk/object"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	luxlog "lux.network/log"
)

// corruptingStore wraps a real object.Store and tampers with readback bytes
// to prove putBytesVerified detects corruption and deletes the bad object.
type corruptingStore struct {
	object.Store
}

func (c corruptingStore) Open(ctx context.Context, bucket, key string, o object.Get) (*object.Body, error) {
	b, err := c.Store.Open(ctx, bucket, key, o)
	if err != nil {
		return nil, err
	}
	raw, _ := io.ReadAll(b)
	_ = b.Close()
	if len(raw) > 0 {
		raw[0] ^= 0xff
	}
	return &object.Body{ReadCloser: io.NopCloser(bytes.NewReader(raw)), Info: b.Info}, nil
}

func TestPutBytesVerifiedDetectsCorruption(t *testing.T) {
	mem := &object.Local{Dir: t.TempDir()}
	cs := corruptingStore{Store: mem}
	_, _, err := putBytesVerified(context.Background(), cs, "bkt", "obj.bin", []byte("hello-backup"), "application/octet-stream")
	if err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch error, got %v", err)
	}
	// Corrupt object must have been removed.
	if _, statErr := mem.Stat(context.Background(), "bkt", "obj.bin"); statErr == nil {
		t.Fatal("corrupt object was not deleted after readback mismatch")
	}
}

func TestSQLBackupInProcess(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore, oldSnap := openBackupStore, sqlSnapshotFn
	openBackupStore = func() (object.Store, error) { return store, nil }
	sqlSnapshotFn = func(_ context.Context, _ sqlBackupParams, stamp string) (*sqlBackupManifest, error) {
		return &sqlBackupManifest{
			Kind:             "sql-checkpoint",
			Stamp:            stamp,
			At:               "2026-12-22T07:00:00Z",
			SystemIdentifier: "7720487318168700346",
			CurrentLSN:       "42/ABCD0000",
			SwitchedWAL:      "0000000100000042000000AB",
			WALPrefix:        "wal-pg19",
			TotalBytes:       96000000000,
			Databases:        []sqlDBInventory{{Name: "cloud", Bytes: 69000000000}, {Name: "hanzo", Bytes: 14000000000}},
		}, nil
	}
	t.Cleanup(func() { openBackupStore, sqlSnapshotFn = oldStore, oldSnap })

	summary, err := runSQLBackup(context.Background(), nil)
	if err != nil {
		t.Fatalf("runSQLBackup: %v", err)
	}
	if !strings.Contains(summary, "sql-backup ok:") {
		t.Fatalf("summary = %q", summary)
	}
	st := readStoredStatusFromS3(context.Background(), "sql-backup")
	if st == nil || st.SHA256 == "" || st.Bytes <= 0 {
		t.Fatalf("stored status = %+v", st)
	}
	if parseArchivePrefix("/bin/wal-archive --bucket s3 --prefix wal-pg19/ --status s") != "wal-pg19" {
		t.Fatal("parseArchivePrefix failed")
	}
	if !isValidWALSegment("0000000100000042000000AB") || isValidWALSegment("short") {
		t.Fatal("isValidWALSegment failed")
	}
}

func TestKVBackupInProcess(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore, oldDump := openBackupStore, kvDumpFn
	openBackupStore = func() (object.Store, error) { return store, nil }
	kvDumpFn = func(_ context.Context, _ kvBackupParams, stamp, dstPath string) (int, error) {
		f, err := os.Create(dstPath)
		if err != nil {
			return 0, err
		}
		gz := gzip.NewWriter(f)
		enc := json.NewEncoder(gz)
		_ = enc.Encode(kvDumpHeader{Format: "hanzo-kv-dump-v1", Stamp: stamp, DBSize: 2, Version: 1})
		_ = enc.Encode(kvDumpRecord{Key: "session:1", PTTLMS: 60000, Dump: "AAAA"})
		_ = enc.Encode(kvDumpRecord{Key: "session:2", PTTLMS: 0, Dump: "BBBB"})
		_ = gz.Close()
		_ = f.Close()
		return 2, nil
	}
	t.Cleanup(func() { openBackupStore, kvDumpFn = oldStore, oldDump })

	summary, err := runKVBackup(context.Background(), nil)
	if err != nil {
		t.Fatalf("runKVBackup: %v", err)
	}
	if !strings.Contains(summary, "2 keys") {
		t.Fatalf("summary = %q", summary)
	}
	st := readStoredStatusFromS3(context.Background(), "kv-backup")
	if st == nil || st.SHA256 == "" || st.Bytes <= 0 {
		t.Fatalf("stored status = %+v", st)
	}
	for _, raw := range []string{"kv://user:pass@kv-ha:6381/0", "redis://user:pass@kv-ha:6381/0"} {
		opt, err := parseBackupKVURL(raw)
		if err != nil {
			t.Fatalf("parseBackupKVURL(%q): %v", raw, err)
		}
		if opt.Addr != "kv-ha:6381" {
			t.Fatalf("parseBackupKVURL(%q) Addr = %q, want kv-ha:6381", raw, opt.Addr)
		}
	}
}

func TestDatastoreBackupVerifyAndFreshFull(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore, oldQuery, oldReady, oldAK, oldSK := openBackupStore, dsQueryFn, dsReadyFn, dsBackupS3AK, dsBackupS3SK
	openBackupStore = func() (object.Store, error) { return store, nil }
	dsReadyFn = func() bool { return true }
	dsBackupS3AK = func() string { return "ak" }
	dsBackupS3SK = func() string { return "sk" }

	// Build a real valid tar archive that the mocked BACKUP TO S3 writes into store.
	makeTar := func() []byte {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		payload := []byte("clickhouse-metadata-table")
		_ = tw.WriteHeader(&tar.Header{Name: "metadata/hanzo/events.sql", Mode: 0o644, Size: int64(len(payload))})
		_, _ = tw.Write(payload)
		_ = tw.Close()
		return buf.Bytes()
	}

	var backupCalls int
	dsQueryFn = func(ctx context.Context, query string, _ ...any) ([]map[string]any, error) {
		if strings.Contains(query, "system.databases") {
			return []map[string]any{{"name": "hanzo"}, {"name": "event"}}, nil
		}
		if strings.HasPrefix(query, "BACKUP ") {
			backupCalls++
			// Extract full-<stamp>.tar name from S3 URL in SQL statement.
			idx := strings.Index(query, "chain/full-")
			end := strings.Index(query[idx:], ".tar'")
			key := query[idx : idx+end+4]
			tarData := makeTar()
			_, err := store.Put(ctx, "hanzo-datastore-backups", key, bytes.NewReader(tarData), int64(len(tarData)), object.Put{})
			if err != nil {
				return nil, err
			}
			return []map[string]any{{"status": "BACKUP_CREATED"}}, nil
		}
		return nil, nil
	}
	t.Cleanup(func() {
		openBackupStore, dsQueryFn, dsReadyFn, dsBackupS3AK, dsBackupS3SK = oldStore, oldQuery, oldReady, oldAK, oldSK
	})

	// First run: takes a fresh full + verifies tar end to end.
	summary1, err := runDatastoreBackup(context.Background(), nil)
	if err != nil {
		t.Fatalf("first runDatastoreBackup: %v", err)
	}
	if backupCalls != 1 || !strings.Contains(summary1, "1 members") {
		t.Fatalf("backupCalls=%d summary=%q", backupCalls, summary1)
	}

	// Second run inside 24h: verify-only (no duplicate BACKUP TO S3).
	summary2, err := runDatastoreBackup(context.Background(), nil)
	if err != nil {
		t.Fatalf("second runDatastoreBackup: %v", err)
	}
	if backupCalls != 1 || !strings.Contains(summary2, "1 members") {
		t.Fatalf("expected verify-only second run, backupCalls=%d summary=%q", backupCalls, summary2)
	}

	// Corrupt tar test on verifyTarStream.
	if _, _, _, _, err := verifyTarStream(bytes.NewReader([]byte("not-a-tar")), 9); err == nil {
		t.Fatal("expected error for corrupt tar stream")
	}
}

func TestBaseBackupInProcess(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore, oldSchemas := openBackupStore, baseSchemasFn
	openBackupStore = func() (object.Store, error) { return store, nil }
	baseSchemasFn = func(_ context.Context, _ string) ([]baseSchemaSummary, error) {
		return []baseSchemaSummary{{Schema: "base_hanzo", Tables: []string{"_collections", "posts"}, Bytes: 8192}}, nil
	}
	t.Cleanup(func() { openBackupStore, baseSchemasFn = oldStore, oldSchemas })

	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "app.json"), []byte(`{"ok":true}`), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "ignore.db-wal"), []byte("wal"), 0o644)

	params, _ := json.Marshal(baseBackupParams{DSN: "postgres://mock", DataDir: dir})
	summary, err := runBaseBackup(context.Background(), params)
	if err != nil {
		t.Fatalf("runBaseBackup: %v", err)
	}
	if !strings.Contains(summary, "1 schemas, 1 files") {
		t.Fatalf("summary = %q", summary)
	}
	st := readStoredStatusFromS3(context.Background(), "base-backup")
	if st == nil || st.SHA256 == "" || st.Bytes <= 0 {
		t.Fatalf("stored status = %+v", st)
	}
}

func TestS3BackupInProcess(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore := openBackupStore
	openBackupStore = func() (object.Store, error) { return store, nil }
	t.Cleanup(func() { openBackupStore = oldStore })

	ctx := context.Background()
	_ = store.Ensure(ctx, "uploads")
	_, _ = store.Put(ctx, "uploads", "blobs/abc", strings.NewReader("payload-123"), 11, object.Put{})
	_, _ = store.Put(ctx, "uploads", ".uploads/tmp", strings.NewReader("skip-me"), 7, object.Put{})
	_ = store.Ensure(ctx, "git")
	_, _ = store.Put(ctx, "git", "objects/pack", strings.NewReader("owned-by-git-backup"), 19, object.Put{})
	_ = store.Ensure(ctx, "buildcache")
	_, _ = store.Put(ctx, "buildcache", "layer", strings.NewReader("cache"), 5, object.Put{})

	summary, err := runS3Backup(ctx, nil)
	if err != nil {
		t.Fatalf("runS3Backup: %v", err)
	}
	if !strings.Contains(summary, "1 buckets, 1 objects") {
		t.Fatalf("summary = %q (should include git/blobs/abc, skip buildcache and .uploads)", summary)
	}
	st := readStoredStatusFromS3(ctx, "s3-backup")
	if st == nil || st.Bytes != 11 || st.SHA256 == "" {
		t.Fatalf("stored status = %+v", st)
	}
}

func TestGitStandbySyncGitBackupAndSyntheticQualify(t *testing.T) {
	store := &object.Local{Dir: t.TempDir()}
	oldStore := openBackupStore
	openBackupStore = func() (object.Store, error) { return store, nil }
	t.Cleanup(func() { openBackupStore = oldStore })

	ctx := context.Background()
	_ = store.Ensure(ctx, "git")
	_, _ = store.Put(ctx, "git", "packages/img", strings.NewReader("oci-layer"), 9, object.Put{})

	forgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/version" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"version":"1.28.8"}`))
	}))
	defer forgeSrv.Close()

	cs := fake.NewClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "git-writer", Namespace: "hanzo", Labels: map[string]string{"app": "git"}},
			Spec:       corev1.PodSpec{NodeName: "node-a"},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "git-standby", Namespace: "hanzo", Labels: map[string]string{"app": "git"}},
			Spec:       corev1.PodSpec{NodeName: "node-b"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		},
	)
	setWiring(&fakeKube{cs: cs}, luxlog.NewNoOpLogger(), quick)

	params, _ := json.Marshal(gitStandbyParams{ForgeURL: forgeSrv.URL})
	syncSummary, err := runGitStandbySync(ctx, params)
	if err != nil {
		t.Fatalf("runGitStandbySync: %v", err)
	}
	if !strings.Contains(syncSummary, "writer=node-a standby=1") || !strings.Contains(syncSummary, "forge=1.28.8") {
		t.Fatalf("syncSummary = %q", syncSummary)
	}

	bkSummary, err := runGitBackup(ctx, params)
	if err != nil {
		t.Fatalf("runGitBackup: %v", err)
	}
	if !strings.Contains(bkSummary, "1 objects") {
		t.Fatalf("bkSummary = %q", bkSummary)
	}

	// Synthetic qualify against local httptest server.
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer okSrv.Close()
	qParams, _ := json.Marshal(qualifyParams{
		Targets: []qualifyTarget{{Name: "api_health", URL: okSrv.URL, ExpectJSONStatus: "ok"}},
	})
	qSummary, err := runSyntheticQualify(ctx, qParams)
	if err != nil {
		t.Fatalf("runSyntheticQualify: %v", err)
	}
	if !strings.Contains(qSummary, "1/1 endpoints green") {
		t.Fatalf("qSummary = %q", qSummary)
	}
	// Verify SHA-256 sidecar written alongside qualify/latest.json.
	body, err := store.Open(ctx, defaultBackupStatusBucket, "qualify/latest.json", object.Get{})
	if err != nil {
		t.Fatalf("open qualify/latest.json: %v", err)
	}
	raw, _ := io.ReadAll(body)
	_ = body.Close()
	sum := sha256.Sum256(raw)
	scBody, err := store.Open(ctx, defaultBackupStatusBucket, "qualify/latest.json.sha256", object.Get{})
	if err != nil {
		t.Fatalf("open qualify/latest.json.sha256: %v", err)
	}
	scRaw, _ := io.ReadAll(scBody)
	_ = scBody.Close()
	if !strings.HasPrefix(string(scRaw), hex.EncodeToString(sum[:])) {
		t.Fatalf("sidecar sha mismatch: %q", string(scRaw))
	}
}
