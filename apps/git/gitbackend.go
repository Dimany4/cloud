// gitbackend.go — git as ONE implementation of Repository (repository.go).
//
// This is the only file on the read path that knows go-git exists. Everything
// go-git-shaped stops here: *gogit.Repository, *object.Commit, plumbing.Hash,
// filemode.FileMode. Readers above it see refs, revisions, trees and bytes.
//
// The logic is lifted verbatim from the helpers this replaces (openGit,
// resolveRef, treeEntriesJSON, readmeAt, treeTextFiles) so the observable
// behaviour — ref-resolution fallbacks, dirs-before-files ordering, the binary
// check, the README candidate list — is unchanged. The one deliberate
// difference is that failures now come back as the model's sentinel errors
// instead of raw go-git errors, so a handler can tell "no such ref" from "this
// repository is broken" rather than reporting both as 404.

package git

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	gogitstorage "github.com/go-git/go-git/v5/storage"
	"hanzo.ai/cloud/sdk"
)

// gitRepository adapts a bare go-git repository to the Repository model. It
// keeps the stored Repo alongside it for the configured default branch, which
// is metadata we hold, not something the object store knows.
type gitRepository struct {
	repo *gogit.Repository
	meta Repo
}

// compile-time proof the backend satisfies the model.
var _ Repository = (*gitRepository)(nil)

// openRepository opens the bare repository backing a stored Repo and returns it
// as the model. This is the ONE entry point readers use; the go-git handle is not
// reachable through the returned value.
func openRepository(ctx context.Context, s *cloud.Service[state], r Repo) (Repository, error) {
	st, err := storerFor(ctx, s, r)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNoRepository, err)
	}
	repo, err := gogit.Open(st, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNoRepository, err)
	}
	return &gitRepository{repo: repo, meta: r}, nil
}

// storerFor is the go-git storage holding r's history: the repository's rows in the
// objects store for one whose history is here, its directory for a linked repository's
// cache and for one that could not be brought in (vault.go). A Repo given without its
// id is read from the org's metadata, since the rows are keyed by it.
func storerFor(ctx context.Context, s *cloud.Service[state], r Repo) (gogitstorage.Storer, error) {
	if r.ID == "" {
		store, err := storeFor(s, r.Org)
		if err != nil {
			return nil, err
		}
		if r, err = store.Get(ctx, r.Org, r.Project, r.Name); err != nil {
			return nil, err
		}
	}
	objs, err := s.State.vault.home(ctx, s, r)
	if err != nil {
		return nil, err
	}
	if objs != nil {
		return objs.Repo(ctx, r.ID), nil
	}
	return s.State.storage.storer(r.Org, r.Project, r.Name)
}

func (g *gitRepository) Refs(context.Context) (branches, tags []Ref, err error) {
	return collectGitRefs(g.repo.Branches()), collectGitRefs(g.repo.Tags()), nil
}

// collectGitRefs folds a go-git reference iterator into name+revision rows,
// sorted by name. An iterator error yields an empty set rather than a failure:
// an empty repository has no branches, and that is not an error to report.
func collectGitRefs(iter storer.ReferenceIter, err error) []Ref {
	out := []Ref{}
	if err != nil {
		return out
	}
	defer iter.Close()
	_ = iter.ForEach(func(ref *plumbing.Reference) error {
		out = append(out, Ref{Name: ref.Name().Short(), Rev: Revision(ref.Hash().String())})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (g *gitRepository) Resolve(_ context.Context, ref string) (Revision, string, error) {
	label := ref
	if label == "" {
		if h, err := g.repo.Head(); err == nil {
			label = h.Name().Short()
		} else {
			label = cmp.Or(strings.TrimSpace(g.meta.DefaultBranch), defaultBranchName)
		}
	}
	hash, err := g.repo.ResolveRevision(plumbing.Revision(label))
	if err != nil {
		// Fall back to the branch ref form for a bare branch name.
		ref2, e2 := g.repo.Reference(plumbing.NewBranchReferenceName(label), true)
		if e2 != nil {
			return "", label, fmt.Errorf("%w: %s", ErrNoRevision, label)
		}
		h := ref2.Hash()
		hash = &h
	}
	if _, err := g.repo.CommitObject(*hash); err != nil {
		return "", label, fmt.Errorf("%w: %s", ErrNoRevision, label)
	}
	return Revision(hash.String()), label, nil
}

// commitAt re-hydrates the go-git commit for an opaque revision. Every read
// method funnels through it, so a stale or bogus revision fails one way.
func (g *gitRepository) commitAt(rev Revision) (*object.Commit, error) {
	c, err := g.repo.CommitObject(plumbing.NewHash(string(rev)))
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrNoRevision, rev)
	}
	return c, nil
}

func (g *gitRepository) Tree(_ context.Context, rev Revision, dir string) ([]Entry, error) {
	commit, err := g.commitAt(rev)
	if err != nil {
		return nil, err
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNoRevision, err)
	}
	if dir != "" {
		if tree, err = tree.Tree(dir); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrNoPath, dir)
		}
	}
	dirs, files := []Entry{}, []Entry{}
	for i := range tree.Entries {
		e := tree.Entries[i]
		full := e.Name
		if dir != "" {
			full = dir + "/" + e.Name
		}
		if e.Mode == filemode.Dir {
			dirs = append(dirs, Entry{Name: e.Name, Path: full, Dir: true, Mode: modeString(e.Mode)})
			continue
		}
		var size int64
		if f, ferr := tree.TreeEntryFile(&e); ferr == nil {
			size = f.Size
		}
		files = append(files, Entry{Name: e.Name, Path: full, Size: size, Mode: modeString(e.Mode)})
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].Name < dirs[j].Name })
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return append(dirs, files...), nil
}

func (g *gitRepository) Blob(_ context.Context, rev Revision, path string, maxBytes int64) (Blob, error) {
	commit, err := g.commitAt(rev)
	if err != nil {
		return Blob{}, err
	}
	file, err := commit.File(path)
	if err != nil {
		return Blob{}, fmt.Errorf("%w: %s", ErrNoPath, path)
	}
	out := Blob{Path: path, Size: file.Size, Link: file.Mode == filemode.Symlink}
	if maxBytes > 0 && file.Size > maxBytes {
		out.Truncated = true
		return out, nil
	}
	bin, _ := file.IsBinary()
	out.Binary = bin
	reader, err := file.Reader()
	if err != nil {
		return Blob{}, fmt.Errorf("read blob %s: %w", path, err)
	}
	defer func() { _ = reader.Close() }()
	raw, err := io.ReadAll(reader)
	if err != nil {
		return Blob{}, fmt.Errorf("read blob %s: %w", path, err)
	}
	out.Content = raw
	return out, nil
}

func (g *gitRepository) Log(ctx context.Context, rev Revision, path string, limit int) ([]Change, error) {
	commit, err := g.commitAt(rev)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []Change{}, nil
	}
	if clean := strings.Trim(path, "/"); clean != "" {
		return g.logPath(ctx, commit, clean, limit)
	}
	iter, err := g.repo.Log(&gogit.LogOptions{From: commit.Hash})
	if err != nil {
		return nil, fmt.Errorf("log %s: %w", rev, err)
	}
	defer iter.Close()
	out := []Change{}
	for range limit {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		cm, e := iter.Next()
		if e != nil {
			break
		}
		out = append(out, commitChange(cm))
	}
	return out, nil
}

func commitChange(cm *object.Commit) Change {
	return Change{
		Rev:         Revision(cm.Hash.String()),
		Message:     cm.Message,
		AuthorName:  cm.Author.Name,
		AuthorEmail: cm.Author.Email,
		When:        cm.Author.When,
		Committed:   cm.Committer.When,
	}
}

type pathEntry struct {
	hash plumbing.Hash
	mode filemode.FileMode
	ok   bool
}

const (
	maxLogTreeCache   = 2048
	maxLogCommitCache = 4096
)

type pathTreeCache struct {
	repo  *gogit.Repository
	trees map[plumbing.Hash]*object.Tree
}

func newPathTreeCache(repo *gogit.Repository) *pathTreeCache {
	return &pathTreeCache{
		repo:  repo,
		trees: make(map[plumbing.Hash]*object.Tree, 64),
	}
}

func (c *pathTreeCache) tree(h plumbing.Hash) (*object.Tree, error) {
	if t, ok := c.trees[h]; ok {
		return t, nil
	}
	t, err := c.repo.TreeObject(h)
	if err != nil {
		return nil, err
	}
	if len(c.trees) >= maxLogTreeCache {
		clear(c.trees)
	}
	c.trees[h] = t
	return t, nil
}

// lookup walks only the len(segments) tree objects along a single path instead
// of diffing the entire repository tree.
func (c *pathTreeCache) lookup(rootTree plumbing.Hash, segments []string) (pathEntry, error) {
	h := rootTree
	for i, seg := range segments {
		t, err := c.tree(h)
		if err != nil {
			return pathEntry{}, err
		}
		var found *object.TreeEntry
		for j := range t.Entries {
			if t.Entries[j].Name == seg {
				found = &t.Entries[j]
				break
			}
		}
		if found == nil {
			return pathEntry{}, nil
		}
		if i == len(segments)-1 {
			return pathEntry{hash: found.Hash, mode: found.Mode, ok: true}, nil
		}
		if found.Mode != filemode.Dir {
			return pathEntry{}, nil
		}
		h = found.Hash
	}
	return pathEntry{hash: rootTree, mode: filemode.Dir, ok: true}, nil
}

// logPath walks commits from start in preorder and checks only the target path's
// Merkle entry against each commit's parents, avoiding go-git's full-repository
// merkletrie.DiffTree per commit.
func (g *gitRepository) logPath(ctx context.Context, start *object.Commit, cleanPath string, limit int) ([]Change, error) {
	segments := strings.Split(cleanPath, "/")
	tc := newPathTreeCache(g.repo)
	entries := make(map[plumbing.Hash]pathEntry, 64)
	entryOf := func(treeHash plumbing.Hash) (pathEntry, error) {
		if e, ok := entries[treeHash]; ok {
			return e, nil
		}
		e, err := tc.lookup(treeHash, segments)
		if err != nil {
			return pathEntry{}, err
		}
		if len(entries) >= maxLogCommitCache {
			clear(entries)
		}
		entries[treeHash] = e
		return e, nil
	}

	iter := object.NewCommitPreorderIter(start, nil, nil)
	defer iter.Close()

	out := make([]Change, 0, min(limit, 32))
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		cm, err := iter.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("log %s: %w", start.Hash, err)
		}

		cur, err := entryOf(cm.TreeHash)
		if err != nil {
			return nil, fmt.Errorf("log %s: %w", start.Hash, err)
		}

		touched := false
		if len(cm.ParentHashes) == 0 {
			touched = cur.ok
		} else {
			touched = true
			for _, ph := range cm.ParentHashes {
				p, perr := g.repo.CommitObject(ph)
				if perr != nil {
					if errors.Is(perr, plumbing.ErrObjectNotFound) {
						// Shallow-clone graft boundary: treat missing parent as empty tree.
						if !cur.ok {
							touched = false
							break
						}
						continue
					}
					return nil, fmt.Errorf("log %s: %w", start.Hash, perr)
				}
				if p.TreeHash == cm.TreeHash {
					touched = false
					break
				}
				par, lerr := entryOf(p.TreeHash)
				if lerr != nil {
					return nil, fmt.Errorf("log %s: %w", start.Hash, lerr)
				}
				if par == cur {
					touched = false
					break
				}
			}
		}

		if touched {
			out = append(out, commitChange(cm))
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

// LastTouch resolves the newest commit touching each path in paths in a single
// history walk. When all paths live under a shared directory (such as
// .github/workflows or .hanzo/workflows), commits whose directory tree hash
// matches a parent are skipped in one O(depth) check without inspecting leaves.
func (g *gitRepository) LastTouch(ctx context.Context, rev Revision, paths []string) (map[string]Change, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	start, err := g.commitAt(rev)
	if err != nil {
		return nil, err
	}

	type target struct {
		orig     string
		segments []string
		entries  map[plumbing.Hash]pathEntry
	}
	seen := make(map[string]struct{}, len(paths))
	pending := make([]*target, 0, len(paths))
	for _, raw := range paths {
		clean := strings.Trim(raw, "/")
		if clean == "" {
			continue
		}
		if _, dup := seen[raw]; dup {
			continue
		}
		seen[raw] = struct{}{}
		pending = append(pending, &target{
			orig:     raw,
			segments: strings.Split(clean, "/"),
			entries:  make(map[plumbing.Hash]pathEntry, 32),
		})
	}
	if len(pending) == 0 {
		return nil, nil
	}

	// Compute longest shared directory prefix across all targets (excluding final filename).
	var commonDir []string
	if len(pending[0].segments) > 1 {
		commonDir = append([]string(nil), pending[0].segments[:len(pending[0].segments)-1]...)
		for _, t := range pending[1:] {
			maxLen := min(len(commonDir), len(t.segments)-1)
			if maxLen < 0 {
				maxLen = 0
			}
			n := 0
			for n < maxLen && commonDir[n] == t.segments[n] {
				n++
			}
			commonDir = commonDir[:n]
			if len(commonDir) == 0 {
				break
			}
		}
	}

	tc := newPathTreeCache(g.repo)
	dirEntries := make(map[plumbing.Hash]pathEntry, 64)
	dirEntryOf := func(treeHash plumbing.Hash) (pathEntry, error) {
		if e, ok := dirEntries[treeHash]; ok {
			return e, nil
		}
		e, err := tc.lookup(treeHash, commonDir)
		if err != nil {
			return pathEntry{}, err
		}
		if len(dirEntries) >= maxLogCommitCache {
			clear(dirEntries)
		}
		dirEntries[treeHash] = e
		return e, nil
	}
	targetEntryOf := func(t *target, treeHash plumbing.Hash) (pathEntry, error) {
		if e, ok := t.entries[treeHash]; ok {
			return e, nil
		}
		e, err := tc.lookup(treeHash, t.segments)
		if err != nil {
			return pathEntry{}, err
		}
		if len(t.entries) >= maxLogCommitCache {
			clear(t.entries)
		}
		t.entries[treeHash] = e
		return e, nil
	}

	iter := object.NewCommitPreorderIter(start, nil, nil)
	defer iter.Close()

	out := make(map[string]Change, len(pending))
	parents := make([]*object.Commit, 0, 2)

	for len(pending) > 0 {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		cm, err := iter.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("log %s: %w", rev, err)
		}

		parents = parents[:0]
		shallowMissing := false
		sameRoot := false
		for _, ph := range cm.ParentHashes {
			p, perr := g.repo.CommitObject(ph)
			if perr != nil {
				if errors.Is(perr, plumbing.ErrObjectNotFound) {
					shallowMissing = true
					continue
				}
				return nil, fmt.Errorf("log %s: %w", rev, perr)
			}
			if p.TreeHash == cm.TreeHash {
				sameRoot = true
				break
			}
			parents = append(parents, p)
		}
		if sameRoot {
			continue
		}

		if len(commonDir) > 0 {
			curDir, derr := dirEntryOf(cm.TreeHash)
			if derr != nil {
				return nil, fmt.Errorf("log %s: %w", rev, derr)
			}
			if len(cm.ParentHashes) == 0 {
				if !curDir.ok {
					continue
				}
			} else {
				dirUnchanged := false
				if shallowMissing && !curDir.ok {
					dirUnchanged = true
				}
				for _, p := range parents {
					parDir, pderr := dirEntryOf(p.TreeHash)
					if pderr != nil {
						return nil, fmt.Errorf("log %s: %w", rev, pderr)
					}
					if parDir == curDir {
						dirUnchanged = true
						break
					}
				}
				if dirUnchanged {
					continue
				}
			}
		}

		remaining := pending[:0]
		for _, t := range pending {
			cur, lerr := targetEntryOf(t, cm.TreeHash)
			if lerr != nil {
				return nil, fmt.Errorf("log %s: %w", rev, lerr)
			}
			touched := false
			if len(cm.ParentHashes) == 0 {
				touched = cur.ok
			} else {
				touched = true
				if shallowMissing && !cur.ok {
					touched = false
				}
				for _, p := range parents {
					if !touched {
						break
					}
					par, plerr := targetEntryOf(t, p.TreeHash)
					if plerr != nil {
						return nil, fmt.Errorf("log %s: %w", rev, plerr)
					}
					if par == cur {
						touched = false
						break
					}
				}
			}
			if touched {
				out[t.orig] = commitChange(cm)
			} else {
				remaining = append(remaining, t)
			}
		}
		pending = remaining
	}
	return out, nil
}

func (g *gitRepository) WalkText(_ context.Context, rev Revision, maxFileBytes int64, fn func(path, content string) error) error {
	commit, err := g.commitAt(rev)
	if err != nil {
		return err
	}
	iter, err := commit.Files()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrNoRevision, err)
	}
	defer iter.Close()
	err = iter.ForEach(func(f *object.File) error {
		// Size first: skipping before Contents() is what keeps a multi-GB blob
		// out of the pod's memory.
		if maxFileBytes > 0 && f.Size > maxFileBytes {
			return nil
		}
		if bin, _ := f.IsBinary(); bin {
			return nil
		}
		txt, e := f.Contents()
		if e != nil {
			return nil // an unreadable blob is skipped, never fatal to the walk
		}
		if e := fn(f.Name, txt); e != nil {
			if errors.Is(e, StopWalk) {
				return storer.ErrStop
			}
			return e
		}
		return nil
	})
	if errors.Is(err, storer.ErrStop) {
		return nil
	}
	return err
}

// DefaultBranch reads the symbolic HEAD target. initBare points HEAD at the
// default branch, so this holds for a bare repository with no checkout.
func (g *gitRepository) DefaultBranch(context.Context) (string, error) {
	ref, err := g.repo.Reference(plumbing.HEAD, false) // false: keep the symbolic ref
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrNoRepository, err)
	}
	return ref.Target().Short(), nil
}

// readmeAt returns the tree-root README's filename + text content, if any. The
// ONE readme scan — the HTML repo home (ui.go) and the JSON /readme both use it.
func readmeAt(ctx context.Context, r Repository, rev Revision) (string, string, bool) {
	for _, cand := range []string{"README.md", "README.MD", "Readme.md", "README", "readme.md"} {
		b, err := r.Blob(ctx, rev, cand, 0)
		if err != nil || b.Binary {
			continue
		}
		return cand, string(b.Content), true
	}
	return "", "", false
}

func modeString(m filemode.FileMode) string { return fmt.Sprintf("%06o", uint32(m)) }
