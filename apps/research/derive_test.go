package research

// These tests hold the ledger to what it derives. holdout_blind, provenance_clean
// and was_replicated are never taken from a write: a run or a candidate that says
// them is ignored, and the value stored is the one research derived from what it
// holds, with the rule and the basis it rests on.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"hanzo.ai/cloud/internal/sqltest"
	"hanzo.ai/cloud/sdk"
	"hanzo.ai/cloud/sdk/principal"
	"zap-proto.io/zip"
)

// runRow is the listed run id.
func runRow(t *testing.T, app *zip.App, id string) map[string]any {
	t.Helper()
	code, out := asWith(t, app, "key", "GET", "/v1/research/runs?id="+id, nil, inProject)
	if code != http.StatusOK || len(rows(out)) != 1 {
		t.Fatalf("run %s: %d %v", id, code, out)
	}
	return rows(out)[0]
}

// derivation is the derivation of flag in a record's derived list.
func derivation(t *testing.T, rec map[string]any, flag string) map[string]any {
	t.Helper()
	ds, _ := rec["derived"].([]any)
	for _, d := range ds {
		if m := d.(map[string]any); m["flag"] == flag {
			return m
		}
	}
	t.Fatalf("no %s derivation in %v", flag, rec["derived"])
	return nil
}

// derivedFalse asserts that flag is derived false on rec, the stored boolean says
// the same, and the basis contains want.
func derivedFalse(t *testing.T, rec map[string]any, flag, want string) {
	t.Helper()
	d := derivation(t, rec, flag)
	if d["value"] != false || rec[flag] != false {
		t.Errorf("%s = %v / stored %v, want false: %v", flag, d["value"], rec[flag], d)
	}
	if b, _ := d["basis"].(string); !strings.Contains(b, want) {
		t.Errorf("%s basis = %q, want it to say %q", flag, b, want)
	}
}

// derivedTrue asserts that flag is derived true on rec by rule.
func derivedTrue(t *testing.T, rec map[string]any, flag, rule string) map[string]any {
	t.Helper()
	d := derivation(t, rec, flag)
	if d["value"] != true || rec[flag] != true || d["rule"] != rule || d["basis"] == "" || d["at"] == "" {
		t.Errorf("%s = %v / stored %v, want true by %s with a basis", flag, d["value"], rec[flag], rule)
	}
	return d
}

// A run that says it is blind and clean is believed by no one: research derives
// both from the hypothesis it holds and the decontamination record it holds.
func TestAClientsOwnBooleansAreNeverStored(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)

		liar := runOf("liar", "art-liar", 78, 92)
		liar.Hypothesis, liar.ProvenanceAuditRef = "", ""
		liar.HoldoutBlind, liar.ProvenanceClean = boolPtr(true), boolPtr(true)
		fileRuns(t, app, liar)
		row := runRow(t, app, "liar")
		derivedFalse(t, row, "holdout_blind", "names no pre-registered hypothesis")
		derivedFalse(t, row, "provenance_clean", "names a decontamination record")

		// The same run, now naming what it rests on, derives true, by rule.
		honest := runOf("liar", "art-liar", 78, 92)
		honest.HoldoutBlind, honest.ProvenanceClean = boolPtr(false), boolPtr(false)
		fileRuns(t, app, honest)
		row = runRow(t, app, "liar")
		hid := fixtureHypothesisID(fixtureGate, fixtureDataset)
		d := derivedTrue(t, row, "holdout_blind", "registered_before_start")
		if refs, _ := d["refs"].([]any); len(refs) != 1 || refs[0] != hid {
			t.Errorf("holdout_blind refs = %v, want the hypothesis %s", d["refs"], hid)
		}
		if row["hypothesis"] != hid {
			t.Errorf("hypothesis = %v, want %s", row["hypothesis"], hid)
		}
		derivedTrue(t, row, "provenance_clean", "decontam_record_clean")

		// A candidate rests on the runs that name it: its one run derives both, and
		// a single run is not a replication. What a qualification says of it is not
		// an input, whatever the body carries.
		id := propose(t, app, "app", "art-liar")
		if code, m := asWith(t, app, "agent", "POST", "/v1/research/candidates/"+id+"/qualify", map[string]any{
			"evidence_refs": []string{fixturePerQuestionURI}, "holdout_blind": false, "provenance_clean": false, "was_replicated": true,
			"product_fitness": map[string]any{"verified_success": 0.8, "robustness": 0.8, "safety": 1},
		}, inProject); code != http.StatusOK {
			t.Fatalf("qualify: %d %v", code, m)
		}
		cand := candidate(t, app, id)
		derivedTrue(t, cand, "holdout_blind", "every_run_holdout_blind")
		derivedTrue(t, cand, "provenance_clean", "every_run_provenance_clean")
		derivedFalse(t, cand, "was_replicated", "replication needs two")
	})
}

// holdout_blind is true only when a hypothesis the server registered fixes the
// run's gate and dataset and precedes it, by the server's clock and sequence.
func TestHoldoutBlindIsDerivedFromTheRegistration(t *testing.T) {
	for _, tc := range []struct {
		name, why string
		change    func(t *testing.T, app *zip.App, r *Run)
	}{
		{"names no hypothesis", "names no pre-registered hypothesis", func(_ *testing.T, _ *zip.App, r *Run) { r.Hypothesis = "" }},
		{"another gate", "fixes gate", func(t *testing.T, app *zip.App, r *Run) {
			registerFixture(t, app, "other-gate@1", fixtureDataset)
			r.Hypothesis = fixtureHypothesisID("other-gate@1", fixtureDataset)
		}},
		{"another dataset", "not among the hypothesis' dataset_refs", func(t *testing.T, app *zip.App, r *Run) {
			registerFixture(t, app, fixtureGate, "other-data")
			r.Hypothesis = fixtureHypothesisID(fixtureGate, "other-data")
		}},
		{"no dataset digest", "no dataset digest", func(_ *testing.T, _ *zip.App, r *Run) { r.DatasetDigest = "" }},
		{"started before registering", "not before the run's reported start", func(_ *testing.T, _ *zip.App, r *Run) { r.When = "2000-01-01T00:00:00Z" }},
		{"confesses a leak", "holdout items influenced selection", func(_ *testing.T, _ *zip.App, r *Run) { r.HoldoutInfluencedSelection = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
				quietDelivery(t)
				app := mountThread(t)
				studyAndRuns(t, app)
				r := runOf("subject", "art-subject", 78, 92)
				tc.change(t, app, &r)
				fileRuns(t, app, r)
				derivedFalse(t, runRow(t, app, "subject"), "holdout_blind", tc.why)
			})
		})
	}

	t.Run("registered after the run was filed", func(t *testing.T) {
		sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
			quietDelivery(t)
			app := mountThread(t)
			s, base, _ := improvementFixture()
			if code, out := asWith(t, app, "harness", "POST", "/v1/research/studies", studyBatch{Studies: []Study{s}}, inProject); code != http.StatusOK {
				t.Fatalf("study: %d %v", code, out)
			}
			fileRuns(t, app, base)
			// The run is filed first, naming nothing, then the hypothesis is
			// registered, then the run is filed again naming it. The registration
			// follows the run's first filing, and no start time can undo that.
			r := runOf("late", "art-late", 78, 92)
			r.Hypothesis = ""
			fileRuns(t, app, r)
			registerFixture(t, app, fixtureGate, fixtureDataset)
			r.Hypothesis = fixtureHypothesisID(fixtureGate, fixtureDataset)
			fileRuns(t, app, r)
			derivedFalse(t, runRow(t, app, "late"), "holdout_blind", "after the run was first filed")
		})
	})
}

// provenance_clean is read from the decontamination record's own counts, bound to
// the dataset the run scored. The record's own verdict is not read.
func TestProvenanceCleanIsDerivedFromTheRecordsCounts(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)
		variant := func(edit func(m map[string]any)) map[string]any {
			m := decontamination(fixtureDataset, 0)
			edit(m)
			return m
		}
		for _, tc := range []struct {
			name, why string
			record    map[string]any
		}{
			{"hits under a clean verdict", "overlaps", variant(func(m map[string]any) { m["lexical_hits"], m["clean"] = 3, true })},
			{"another dataset", "does not name the dataset digest", decontamination("other-data", 0)},
			{"a short window", "n-gram window", variant(func(m map[string]any) { m["ngram_size"] = 8 })},
			{"duplicates across splits", "duplicate ids", variant(func(m map[string]any) { m["duplicate_ids"] = []string{"q1"} })},
			{"a close neighbour", "semantic similarity", variant(func(m map[string]any) { m["max_observed_cosine"] = 0.9 })},
			{"nothing compared", "compares no documents", variant(func(m map[string]any) { m["dev_count"] = 0 })},
			{"not a report", "does not name the dataset digest", map[string]any{"clean": true}},
		} {
			uri := serverReport(t, tc.record)
			r := runOf("run-"+strings.ReplaceAll(tc.name, " ", "-"), "art-prov", 78, 92)
			r.ProvenanceAuditRef = uri
			fileRuns(t, app, r)
			t.Run(tc.name, func(t *testing.T) { derivedFalse(t, runRow(t, app, r.ID), "provenance_clean", tc.why) })
		}

		missing := runOf("run-missing", "art-prov", 78, 92)
		missing.ProvenanceAuditRef = "evidence://fixture/never-filed"
		fileRuns(t, app, missing)
		derivedFalse(t, runRow(t, app, "run-missing"), "provenance_clean", "not in this project's store")

		clean := runOf("run-clean", "art-prov", 78, 92)
		fileRuns(t, app, clean)
		derivedTrue(t, runRow(t, app, "run-clean"), "provenance_clean", "decontam_record_clean")
	})
}

// was_replicated is true only when two runs of one design were filed by identities
// that share nothing: what a run says of its own agent or origin is not read.
func TestReplicationNeedsFilersWhoShareNothing(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)
		id := idOf("app", "art-rep", "harness.policy")

		// Two runs by one filer, the second saying it replicates the first and
		// naming another agent, are one filer's runs.
		one := runOf("rep-1", "art-rep", 78, 92)
		two := runOf("rep-2", "art-rep", 79, 91)
		two.ReplicatedFrom, two.AgentModel, two.AgentHarness = "rep-1", "another-model", "another-harness"
		fileRuns(t, app, one, two)
		derivedFalse(t, candidate(t, app, id), "was_replicated", "has a partner")

		// The same design filed by an independent key replicates.
		three := runOf("rep-3", "art-rep", 78, 92)
		if code, out := asWith(t, app, "replicator", "POST", serverRuns, runBatch{Runs: prepared(t, app, []Run{three})}, inProject); code != http.StatusOK {
			t.Fatalf("replicator: %d %v", code, out)
		}
		d := derivedTrue(t, candidate(t, app, id), "was_replicated", "independent_filers")
		if refs, _ := d["refs"].([]any); len(refs) != 2 {
			t.Errorf("was_replicated refs = %v, want the two runs that replicate", d["refs"])
		}
	})
}

// A run names its candidate and its hypothesis by id, and an id the project does
// not hold is refused when the link is made, not found missing at the gate.
func TestARunNamesWhatTheProjectHolds(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)

		ghost := runOf("ghost", "art-ghost", 78, 92)
		ghost.Candidate = "sha256:" + strings.Repeat("a", 64)
		if code, out := asWith(t, app, "harness", "POST", serverRuns, runBatch{Runs: []Run{ghost}}, inProject); code != http.StatusUnprocessableEntity || !strings.Contains(out["detail"].(string), "which this project does not hold") {
			t.Errorf("a run naming a candidate nobody filed: %d %v, want 422", code, out)
		}
		lost := runOf("lost", "art-lost", 78, 92)
		lost.Candidate, lost.Hypothesis = "", "sha256:"+strings.Repeat("b", 64)
		if code, out := asWith(t, app, "harness", "POST", serverRuns, runBatch{Runs: []Run{lost}}, inProject); code != http.StatusUnprocessableEntity || !strings.Contains(out["detail"].(string), "which this project does not hold") {
			t.Errorf("a run naming a hypothesis nobody registered: %d %v, want 422", code, out)
		}
		malformed := runOf("malformed", "art-malformed", 78, 92)
		malformed.Hypothesis = "not-a-digest"
		if code, out := asWith(t, app, "harness", "POST", serverRuns, runBatch{Runs: []Run{malformed}}, inProject); code != http.StatusUnprocessableEntity {
			t.Errorf("a run naming a hypothesis that is no digest: %d %v, want 422", code, out)
		}
		if code, out := asWith(t, app, "key", "GET", "/v1/research/runs?id=ghost,lost,malformed", nil, inProject); code != http.StatusOK || out["total"].(float64) != 0 {
			t.Errorf("a refused run was recorded: %d %v", code, out)
		}

		// The runs of one candidate are the runs that name it.
		mine := runOf("mine-1", "art-link", 78, 92)
		other := runOf("other-1", "art-other", 78, 92)
		fileRuns(t, app, mine, other)
		id := idOf("app", "art-link", "harness.policy")
		code, out := asWith(t, app, "key", "GET", "/v1/research/runs?candidate="+id, nil, inProject)
		if code != http.StatusOK || len(rows(out)) != 1 || rows(out)[0]["id"] != "mine-1" || rows(out)[0]["candidate"] != id {
			t.Errorf("runs of candidate %s: %d %v, want only mine-1", id, code, out)
		}
	})
}

// A hypothesis' proposer is the authenticated caller, as a candidate's is: a
// verifier reads it as who registered the design.
func TestAHypothesisIsProposedByTheCaller(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		app := mountThread(t)
		h := HypothesisRecord{Statement: "s", NullHypothesis: "n", GateRef: "g", Proposer: "did:hanzo:someone-else"}
		if code, out := asWith(t, app, "harness", "POST", "/v1/research/hypotheses", h, inProject); code != http.StatusUnprocessableEntity {
			t.Errorf("a hypothesis proposed as someone else: %d %v, want 422", code, out)
		}
		h.Proposer = canonicalDID(credentials["harness"].User)
		if code, out := asWith(t, app, "harness", "POST", "/v1/research/hypotheses", h, inProject); code != http.StatusOK || out["proposer"] != h.Proposer {
			t.Errorf("a hypothesis proposed as the caller: %d %v, want 200", code, out)
		}
		h.Proposer = ""
		if code, out := asWith(t, app, "harness", "POST", "/v1/research/hypotheses", h, inProject); code != http.StatusOK || out["proposer"] != canonicalDID(credentials["harness"].User) {
			t.Errorf("a hypothesis with no proposer: %d %v, want the caller", code, out)
		}
	})
}

// A run that scored a dataset before its hypothesis was registered has shown the
// design the scores: a run filed afterwards under another id, in another project, a
// retracted one or one that recorded no digest cannot make the registration earlier.
func TestAnEarlierLookDefeatsHoldoutBlind(t *testing.T) {
	elsewhere := func(r *http.Request) { r.Header.Set("X-Project-Id", "elsewhere") }
	for _, tc := range []struct {
		name  string
		look  func(r *Run)
		where func(r *http.Request)
		after func(t *testing.T, app *zip.App, r Run)
		blind bool
	}{
		{"a run of another id", func(r *Run) {}, inProject, nil, false},
		{"a run of another project", func(r *Run) {}, elsewhere, nil, false},
		{"a run retracted since", func(r *Run) {}, inProject, func(t *testing.T, app *zip.App, r Run) {
			r.Revision = "retracted"
			fileRuns(t, app, r)
		}, false},
		{"a run that recorded no digest of that benchmark", func(r *Run) { r.DatasetDigest = "" }, inProject, nil, false},
		{"the same digest under another benchmark", func(r *Run) { r.Benchmark = "relabelled" }, inProject, nil, false},
		{"a run of another dataset", func(r *Run) { r.DatasetDigest = "other-data" }, inProject, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
				quietDelivery(t)
				app := mountThread(t)
				s, base, _ := improvementFixture()
				if code, out := asWith(t, app, "harness", "POST", "/v1/research/studies", studyBatch{Studies: []Study{s}}, inProject); code != http.StatusOK {
					t.Fatalf("study: %d %v", code, out)
				}
				// R1 is scored and its score looked at, naming no hypothesis. Then the
				// design is registered, and R2 is filed under another id naming it.
				first := runOf("looked-at", "art-look", 78, 92)
				first.Hypothesis, first.Candidate = "", ""
				tc.look(&first)
				if code, out := asWith(t, app, "harness", "POST", serverRuns, runBatch{Runs: []Run{first}}, tc.where); code != http.StatusOK {
					t.Fatalf("first look: %d %v", code, out)
				}
				if tc.after != nil {
					tc.after(t, app, first)
				}
				registerFixture(t, app, fixtureGate, fixtureDataset)
				fileRuns(t, app, base)
				second := runOf("filed-after", "art-after", 78, 92)
				fileRuns(t, app, second)
				row := runRow(t, app, "filed-after")
				if tc.blind {
					derivedTrue(t, row, "holdout_blind", "registered_before_start")
					return
				}
				derivedFalse(t, row, "holdout_blind", "before the hypothesis was registered")
			})
		})
	}
}

// provenance_clean needs a decontamination record that names the training data the
// candidate says it was built from, and that the store recorded a filer for. A
// record anyone uploaded that shows zero hits over data nobody named shows nothing.
func TestProvenanceNeedsTheCandidatesTrainingData(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)
		file := func(art string, training []string, record map[string]any) map[string]any {
			t.Helper()
			uri := serverReport(t, record)
			if code, out := asWith(t, app, "app", "POST", "/v1/research/candidates", EvolutionCandidate{
				ParentIDs: []string{"root"}, MutationSurface: "harness.policy", ArtifactDigest: artifact(art), DiffRef: artifact("diff " + art), GateRef: "held-out@1",
				ProductFitness: &ProductFitness{VerifiedSuccess: 0.8, Robustness: 0.8, Safety: 1}, TrainingDataRefs: training,
			}, inProject); code != http.StatusOK {
				t.Fatalf("candidate %s: %d %v", art, code, out)
			}
			r := runOf("run-"+art, art, 78, 92)
			r.ProvenanceAuditRef = uri
			fileRuns(t, app, r)
			return runRow(t, app, r.ID)
		}
		other := artifact("somebody else's data")

		// Zero hits over a dataset, uploaded as a report that names no training data.
		bare := decontamination(fixtureDataset, 0)
		delete(bare, "dev_digests")
		derivedFalse(t, file("bare", []string{fixtureTraining}, bare), "provenance_clean", "does not name every training data digest")

		// The record names training data, and not the data the candidate named.
		derivedFalse(t, file("elsewhere", []string{other}, decontamination(fixtureDataset, 0)), "provenance_clean", "does not name every training data digest")

		// One of two training sets is covered and the other is not.
		derivedFalse(t, file("half", []string{fixtureTraining, other}, decontamination(fixtureDataset, 0)), "provenance_clean", "does not name every training data digest")

		// A candidate that names no training data has nothing to cover.
		derivedFalse(t, file("none", nil, decontamination(fixtureDataset, 0)), "provenance_clean", "names no training data")

		// The record names all of what the candidate named, in any spelling.
		both := decontamination(fixtureDataset, 0)
		both["dev_digests"] = []string{strings.TrimPrefix(other, "sha256:"), fixtureTraining}
		d := derivedTrue(t, file("both", []string{fixtureTraining, other}, both), "provenance_clean", "decontam_record_clean")
		if b, _ := d["basis"].(string); !strings.Contains(b, "filed by") {
			t.Errorf("provenance_clean basis = %q, want it to say who filed the record", b)
		}
	})
}

// A record is read in the project that filed it: evidence filed in another project
// shows nothing here, however clean it is, and an artifact with no recorded filer
// shows nothing in its own project.
func TestAProvenanceRecordIsReadInItsOwnProject(t *testing.T) {
	sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
		quietDelivery(t)
		app := mountThread(t)
		studyAndRuns(t, app)

		// An artifact is named by its bytes and belongs to the project that stored
		// them first, so another project's record has bytes of its own.
		report := decontamination(fixtureDataset, 0)
		report["note"] = "another project's record"
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		st, err := storeFor(mountedStores, "acme")
		if err != nil {
			t.Fatal(err)
		}
		hash, err := mountedOps.fileMadeByEval(context.Background(), st, "elsewhere", harnessSubject, ResearchArtifact{Kind: "result", MediaType: "application/json"}, raw, nil)
		if err != nil {
			t.Fatalf("a record in another project: %v", err)
		}
		uri := "sha256:" + hash
		r := runOf("run-borrowed", "art-borrowed", 78, 92)
		r.ProvenanceAuditRef = uri
		fileRuns(t, app, r)
		derivedFalse(t, runRow(t, app, "run-borrowed"), "provenance_clean", "not in this project's store")
	})
}

// find reads a stored artifact only when the store recorded who filed it and the
// project it was filed in is this one.
func TestAnArtifactWithNoFilerOrInAnotherProjectShowsNothing(t *testing.T) {
	ctx := context.Background()
	stores := cloud.NewOrgStore(cloud.Base{DataDir: t.TempDir()}, "research", openStore)
	t.Cleanup(func() { _ = stores.CloseAll() })
	st, err := stores.For(principal.MustOrgNamespace("acme", ""))
	if err != nil {
		t.Fatalf("For: %v", err)
	}
	// put stores a clean decontamination report as an artifact of project, filed by
	// filer, and answers the digest that names it; note makes its bytes its own.
	put := func(project, filer, producer, note string) string {
		t.Helper()
		report := decontamination(fixtureDataset, 0)
		report["note"] = note
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		h := hex.EncodeToString(sum[:])
		if _, _, err := st.putArtifactMadeBy(ctx, project, filer, producer, ResearchArtifact{SHA256: h, Ref: "sha256:" + h, Kind: "result"}, raw); err != nil {
			t.Fatalf("putArtifact %s: %v", note, err)
		}
		return "sha256:" + h
	}
	cand := candidateRecord{TrainingDataRefs: []string{fixtureTraining}}
	for _, tc := range []struct {
		name, project, filer, producer, why string
	}{
		{"made by the eval service", proj, "acme/harness", producerEval, ""},
		{"made by the eval service for no filer", proj, "", producerEval, "no recorded filer"},
		{"filed by a caller", proj, "acme/harness", "", "filed by a caller"},
		{"filed by a caller with no recorded filer", proj, "", "", "filed by a caller"},
		{"made in another project", "elsewhere", "acme/harness", producerEval, "not in this project's store"},
		{"made in no project", "", "acme/harness", producerEval, "not in this project's store"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := Run{DatasetDigest: fixtureDataset, ProvenanceAuditRef: put(tc.project, tc.filer, tc.producer, tc.name)}
			x, err := newReads(ctx, st.db, proj)
			if err != nil {
				t.Fatalf("newReads: %v", err)
			}
			d := x.provenanceClean(run, cand)
			if tc.why == "" && !d.Value || tc.why != "" && (d.Value || !strings.Contains(d.Basis, tc.why)) {
				t.Errorf("provenance_clean = %v (%s), want %v %q", d.Value, d.Basis, tc.why == "", tc.why)
			}
		})
	}
}

// Only a person signed in as themselves replicates. An application, an API key or
// two of them made by one admin are one filer's work however many names they carry.
func TestOnlyPeopleReplicate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		first, other string
		replicated   bool
	}{
		{"two applications", "app2", "app", false},
		{"two keys", "key", "key2", false},
		{"a key and a person", "key", "replicator", false},
		{"a person and an application", "replicator", "app2", false},
		{"an agent acting for a person and a person", "agent", "replicator", false},
		{"two people", "harness", "replicator", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqltest.Engines(t, func(t *testing.T, _ sqltest.Open) {
				quietDelivery(t)
				app := mountThread(t)
				studyAndRuns(t, app)
				// Mallory's key files the candidate, so that no replicator is its filer.
				id := idOf("mallory", "art-people", "harness.policy")
				one := runOf("people-1", "art-people", 78, 92)
				two := runOf("people-2", "art-people", 78, 92)
				one.Candidate, two.Candidate = id, id
				for who, r := range map[string]Run{tc.first: one, tc.other: two} {
					if code, out := asWith(t, app, who, "POST", serverRuns, runBatch{Runs: prepared(t, app, []Run{r})}, inProject); code != http.StatusOK {
						t.Fatalf("%s files %s: %d %v", who, r.ID, code, out)
					}
				}
				cand := candidate(t, app, id)
				if tc.replicated {
					derivedTrue(t, cand, "was_replicated", "independent_filers")
					return
				}
				derivedFalse(t, cand, "was_replicated", "has a partner")
			})
		})
	}
}
