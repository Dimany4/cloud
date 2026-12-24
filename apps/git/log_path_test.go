package git

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5/memfs"
	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/storage/memory"
)

func buildTestGitRepo(t testing.TB, fillerDirs, fillerFilesPerDir, trailingUnrelated int) (*gitRepository, Revision, map[string]string) {
	t.Helper()
	st := memory.NewStorage()
	fs := memfs.New()
	r, err := gogit.Init(st, fs)
	if err != nil {
		t.Fatalf("git init: %v", err)
	}
	wt, err := r.Worktree()
	if err != nil {
		t.Fatalf("worktree: %v", err)
	}

	when := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	writeCommit := func(msg string, author object.Signature, files map[string]string) plumbing.Hash {
		when = when.Add(time.Minute)
		author.When = when
		for p, body := range files {
			f, err := fs.Create(p)
			if err != nil {
				t.Fatalf("create %s: %v", p, err)
			}
			if _, err := f.Write([]byte(body)); err != nil {
				_ = f.Close()
				t.Fatalf("write %s: %v", p, err)
			}
			_ = f.Close()
			if _, err := wt.Add(p); err != nil {
				t.Fatalf("add %s: %v", p, err)
			}
		}
		h, err := wt.Commit(msg, &gogit.CommitOptions{Author: &author, Committer: &author})
		if err != nil {
			t.Fatalf("commit %q: %v", msg, err)
		}
		return h
	}

	dev := object.Signature{Name: "Dev", Email: "dev@hanzo.ai"}
	pushSig := object.Signature{Name: pushAuthor.Name, Email: pushAuthor.Email}

	initial := map[string]string{
		".github/workflows/ci.yml":      "name: ci\non: [push]\njobs:\n  test:\n    runs-on: linux\n",
		".github/workflows/release.yml": "name: release\non: [push]\njobs:\n  rel:\n    runs-on: linux\n",
		".github/workflows/lint.yml":    "name: lint\non: [push]\njobs:\n  lint:\n    runs-on: linux\n",
	}
	for d := range fillerDirs {
		for f := range fillerFilesPerDir {
			initial[fmt.Sprintf("pkg/dir%02d/file%02d.go", d, f)] = fmt.Sprintf("package dir%02d\nconst V%02d = %d\n", d, f, f)
		}
	}
	cInit := writeCommit("init", dev, initial)
	cEditCI := writeCommit("update ci workflow", dev, map[string]string{
		".github/workflows/ci.yml": "name: ci\non: [push]\njobs:\n  test:\n    runs-on: linux-amd64\n",
	})
	cPushLint := writeCommit("file-push lint workflow", pushSig, map[string]string{
		".github/workflows/lint.yml": "name: lint\non: [push]\njobs:\n  lint:\n    runs-on: linux-amd64\n",
	})

	lastHead := cPushLint
	for i := range trailingUnrelated {
		dirIdx := i % max(fillerDirs, 1)
		lastHead = writeCommit(fmt.Sprintf("app change %d", i), dev, map[string]string{
			fmt.Sprintf("pkg/dir%02d/file00.go", dirIdx): fmt.Sprintf("package dir%02d\nconst Iter = %d\n", dirIdx, i),
		})
	}

	expected := map[string]string{
		".github/workflows/ci.yml":      cEditCI.String(),
		".github/workflows/release.yml": cInit.String(),
		".github/workflows/lint.yml":    cPushLint.String(),
	}
	return &gitRepository{repo: r}, Revision(lastHead.String()), expected
}

func TestGitLogPathAndBatchLastTouch_ParityAndUnfiled(t *testing.T) {
	gr, head, expected := buildTestGitRepo(t, 8, 8, 40)
	ctx := context.Background()

	// 1. Single-path Log matches expected newest commit and full history order.
	for path, wantRev := range expected {
		got, err := gr.Log(ctx, head, path, 1)
		if err != nil {
			t.Fatalf("Log(%s): %v", path, err)
		}
		if len(got) != 1 || string(got[0].Rev) != wantRev {
			t.Fatalf("Log(%s, 1) = %+v, want rev %s", path, got, wantRev)
		}
	}
	ciHistory, err := gr.Log(ctx, head, ".github/workflows/ci.yml", 10)
	if err != nil {
		t.Fatalf("Log(ci.yml, 10): %v", err)
	}
	if len(ciHistory) != 2 {
		t.Fatalf("ci.yml history len = %d, want 2 (update + init)", len(ciHistory))
	}

	// 2. Batch LastTouch matches per-file Log in a single walk.
	paths := []string{
		".github/workflows/ci.yml",
		".github/workflows/release.yml",
		".github/workflows/lint.yml",
		".github/workflows/nonexistent.yml",
	}
	batch, err := gr.LastTouch(ctx, head, paths)
	if err != nil {
		t.Fatalf("LastTouch: %v", err)
	}
	for path, wantRev := range expected {
		ch, ok := batch[path]
		if !ok || string(ch.Rev) != wantRev {
			t.Fatalf("LastTouch[%s] = (%+v, %v), want rev %s", path, ch, ok, wantRev)
		}
	}
	if _, ok := batch[".github/workflows/nonexistent.yml"]; ok {
		t.Fatal("nonexistent path should not appear in LastTouch result")
	}

	// 3. unfiled skips lint.yml (touched by pushAuthor) and keeps ci.yml & release.yml.
	docs, err := workflows(ctx, gr, string(head))
	if err != nil {
		t.Fatalf("workflows: %v", err)
	}
	kept, err := unfiled(ctx, gr, string(head), docs)
	if err != nil {
		t.Fatalf("unfiled: %v", err)
	}
	if len(kept) != 2 {
		t.Fatalf("unfiled kept %d docs (%+v), want 2", len(kept), kept)
	}
	for _, d := range kept {
		if d.name == ".github/workflows/lint.yml" {
			t.Fatal("unfiled must exclude workflow last touched by pushAuthor")
		}
	}

	// 4. Context cancellation stops logPath cleanly.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := gr.Log(cctx, head, ".github/workflows/ci.yml", 1); err == nil {
		t.Fatal("expected cancelled context error from Log")
	}
}

func TestGitLogPath_DeleteReaddAndMerge(t *testing.T) {
	st := memory.NewStorage()
	fs := memfs.New()
	r, err := gogit.Init(st, fs)
	if err != nil {
		t.Fatal(err)
	}
	wt, err := r.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	dev := object.Signature{Name: "Dev", Email: "dev@hanzo.ai", When: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	commitFile := func(msg, p, body string, parents ...plumbing.Hash) plumbing.Hash {
		dev.When = dev.When.Add(time.Minute)
		if body == "" {
			if _, err := wt.Remove(p); err != nil {
				t.Fatalf("remove %s: %v", p, err)
			}
		} else {
			f, err := fs.Create(p)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write([]byte(body))
			_ = f.Close()
			if _, err := wt.Add(p); err != nil {
				t.Fatal(err)
			}
		}
		h, err := wt.Commit(msg, &gogit.CommitOptions{Author: &dev, Committer: &dev, Parents: parents})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}

	c1 := commitFile("add workflow", ".github/workflows/ci.yml", "v1\n")
	c2 := commitFile("delete workflow", ".github/workflows/ci.yml", "")
	c3 := commitFile("other file", "README.md", "hi\n")
	c4 := commitFile("readd workflow", ".github/workflows/ci.yml", "v2\n")
	// Merge commit with c4 and c3 as parents, identical tree to c4 -> TREESAME to c4, must NOT claim merge commit touched ci.yml.
	c4Obj, _ := r.CommitObject(c4)
	dev.When = dev.When.Add(time.Minute)
	mergeObj := &object.Commit{
		Author:       dev,
		Committer:    dev,
		Message:      "merge branch",
		TreeHash:     c4Obj.TreeHash,
		ParentHashes: []plumbing.Hash{c4, c3},
	}
	enc := st.NewEncodedObject()
	if err := mergeObj.Encode(enc); err != nil {
		t.Fatal(err)
	}
	mergeHash, err := st.SetEncodedObject(enc)
	if err != nil {
		t.Fatal(err)
	}

	gr := &gitRepository{repo: r}
	got, err := gr.Log(context.Background(), Revision(mergeHash.String()), ".github/workflows/ci.yml", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 commits (readd, delete, add), got %d: %+v", len(got), got)
	}
	want := []string{c4.String(), c2.String(), c1.String()}
	for i, w := range want {
		if string(got[i].Rev) != w {
			t.Fatalf("commit[%d] = %s, want %s", i, got[i].Rev, w)
		}
	}
}

func BenchmarkGitLogPath_Fast(b *testing.B) {
	gr, head, _ := buildTestGitRepo(b, 15, 10, 120)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := gr.Log(ctx, head, ".github/workflows/release.yml", 1)
		if err != nil || len(got) != 1 {
			b.Fatalf("Log failed: %v %d", err, len(got))
		}
	}
}

func BenchmarkGitLogPath_LegacyGoGitDiffTree(b *testing.B) {
	gr, head, _ := buildTestGitRepo(b, 15, 10, 120)
	path := ".github/workflows/release.yml"
	from := plumbing.NewHash(string(head))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		iter, err := gr.repo.Log(&gogit.LogOptions{From: from, FileName: &path})
		if err != nil {
			b.Fatal(err)
		}
		cm, err := iter.Next()
		iter.Close()
		if err != nil || cm == nil {
			b.Fatalf("legacy Log failed: %v", err)
		}
	}
}

func BenchmarkUnfiled_BatchLastTouch(b *testing.B) {
	gr, head, _ := buildTestGitRepo(b, 15, 10, 120)
	ctx := context.Background()
	docs, err := workflows(ctx, gr, string(head))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		kept, err := unfiled(ctx, gr, string(head), docs)
		if err != nil || len(kept) != 2 {
			b.Fatalf("unfiled: %v %d", err, len(kept))
		}
	}
}
