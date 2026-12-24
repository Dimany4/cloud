package governance

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"hanzo.ai/cloud/sdk"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

func flipBase64(t *testing.T, text string) string {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(raw) == 0 {
		t.Fatalf("decode base64: %v", err)
	}
	raw[0] ^= 0x01
	return base64.StdEncoding.EncodeToString(raw)
}

func rewritePayload(t *testing.T, rec *RecordView, fn func(any)) {
	t.Helper()
	val, _, err := decodePayload(rec.Kind, rec.Payload)
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	fn(val)
	b, err := json.Marshal(val)
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	rec.Payload = b
}

func rechainRecords(t *testing.T, recs []RecordView) []RecordView {
	t.Helper()
	out := make([]RecordView, len(recs))
	prev := zeroHash
	for i, r := range recs {
		_, canonical, err := decodePayload(r.Kind, r.Payload)
		if err != nil {
			t.Fatalf("rechain record %d: %v", i+1, err)
		}
		env := recordEnvelope{
			Seq: int64(i + 1), Kind: r.Kind, At: r.At, PrevHash: prev,
			Payload: json.RawMessage(canonical),
		}
		h, err := recordHash(env)
		if err != nil {
			t.Fatalf("rechain hash %d: %v", i+1, err)
		}
		out[i] = RecordView{
			Seq: env.Seq, Kind: env.Kind, At: env.At, PrevHash: prev,
			Hash: h, Payload: append(json.RawMessage(nil), canonical...),
		}
		prev = h
	}
	return out
}

func executedFlowRecords(t *testing.T) []RecordView {
	t.Helper()
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	dao := mustGenesis(t, app, org, signers)
	q := queuedProposal(t, app, clk, org, dao, signers, "nonce-replay-01")
	clk.unix = q.Eta
	path := "/v1/governance/proposals/" + q.ID + "/execute"
	code, body := postID(t, app, path, org)
	expectStatus(t, http.MethodPost, path, code, body, http.StatusOK)
	return mustRecords(t, app, org).Records
}

// TestMultiPartyTimelockedParamChange is the acceptance walkthrough: a
// multi-party DAO changes one allowlisted noncritical parameter through a
// timelocked vote, and the append-only records replay to the same state.
func TestMultiPartyTimelockedParamChange(t *testing.T) {
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	dao := mustGenesis(t, app, org, signers)

	wantRules := defaultRules()
	wantParams := defaultParams()
	wantMembers := membersOf(signers...)
	body := genesisBody{Org: org, Rules: wantRules, Members: wantMembers, InitialParams: wantParams}
	digest, err := genesisDigest(body)
	if err != nil {
		t.Fatalf("genesisDigest: %v", err)
	}
	if dao.Org != org || dao.GenesisHash != hexOf(digest) {
		t.Fatalf("genesis identity = (%q,%s), want (%q,%s)", dao.Org, dao.GenesisHash, org, hexOf(digest))
	}
	if !reflect.DeepEqual(dao.Rules, wantRules) {
		t.Fatalf("rules = %+v, want %+v", dao.Rules, wantRules)
	}
	if !reflect.DeepEqual(dao.Members, wantMembers) {
		t.Fatalf("members = %+v, want %+v", dao.Members, wantMembers)
	}
	if !reflect.DeepEqual(dao.Params, wantParams) {
		t.Fatalf("params = %+v, want %+v", dao.Params, wantParams)
	}
	if dao.CreatedAt != testGenesisTime || dao.UpdatedAt != testGenesisTime || dao.RecordCount != 1 || len(dao.HeadHash) != 64 {
		t.Fatalf("genesis view = %+v", dao)
	}

	code, resp := call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, resp, http.StatusOK)
	if got := decodeBody[DAOView](t, resp); !reflect.DeepEqual(got, dao) {
		t.Fatalf("GET dao = %+v, want %+v", got, dao)
	}
	code, resp = call(t, app, http.MethodGet, "/v1/governance/params", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/params", code, resp, http.StatusOK)
	pv := decodeBody[ParamsView](t, resp)
	if pv.GenesisHash != dao.GenesisHash || pv.Params != wantParams || pv.UpdatedAt != testGenesisTime || pv.HeadHash != dao.HeadHash {
		t.Fatalf("GET params = %+v", pv)
	}

	p := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 300, "nonce-fee-0001")
	if p.ID != "p-1" || p.Status != "open" || p.Kind != kindParam || p.Param != ParamFeeBps {
		t.Fatalf("proposal = %+v", p)
	}
	if p.CreatedAt != testGenesisTime || p.VotingEndsAt != testGenesisTime+wantRules.VotingPeriodSecs {
		t.Fatalf("proposal times = created %d ends %d", p.CreatedAt, p.VotingEndsAt)
	}
	if p.DAOGenesisHash != dao.GenesisHash || len(p.Digest) != 64 || p.Passed || p.ForWeight != 0 || p.ActivePauseUntil != 0 {
		t.Fatalf("proposal fields = %+v", p)
	}

	code, resp = call(t, app, http.MethodGet, "/v1/governance/proposals", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/proposals", code, resp, http.StatusOK)
	listed := decodeBody[ProposalListView](t, resp)
	if len(listed.Proposals) != 1 || !reflect.DeepEqual(listed.Proposals[0], p) {
		t.Fatalf("GET proposals = %+v, want %+v", listed, p)
	}

	dupNonce := proposalFor(t, org, dao.GenesisHash, signers[0], kindParam, ParamFeeBps, 250, 400, "nonce-fee-0001")
	code, resp = call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org, dupNonce, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, resp, http.StatusConflict)

	afterAlice := mustVote(t, app, org, p, signers[0], "for")
	if afterAlice.ForWeight != 1 || afterAlice.AgainstWeight != 0 || afterAlice.AbstainWeight != 0 {
		t.Fatalf("tally after alice = %+v", afterAlice)
	}
	if afterAlice.QuorumReached || !afterAlice.ThresholdReached || afterAlice.Passed {
		t.Fatalf("outcome after alice = quorum %v threshold %v passed %v", afterAlice.QuorumReached, afterAlice.ThresholdReached, afterAlice.Passed)
	}
	afterBob := mustVote(t, app, org, p, signers[1], "for")
	if afterBob.ForWeight != 2 || !afterBob.QuorumReached || !afterBob.ThresholdReached || !afterBob.Passed {
		t.Fatalf("outcome after bob = %+v", afterBob)
	}
	afterCarol := mustVote(t, app, org, p, signers[2], "against")
	if afterCarol.ForWeight != 2 || afterCarol.AgainstWeight != 1 || afterCarol.AbstainWeight != 0 {
		t.Fatalf("tally after carol = %+v", afterCarol)
	}
	if !afterCarol.QuorumReached || !afterCarol.ThresholdReached || !afterCarol.Passed || afterCarol.Status != "open" {
		t.Fatalf("outcome after carol = %+v", afterCarol)
	}
	if got := mustGetProposal(t, app, org, p.ID); !reflect.DeepEqual(got, afterCarol) {
		t.Fatalf("GET proposal = %+v, want %+v", got, afterCarol)
	}

	queuePath := "/v1/governance/proposals/" + p.ID + "/queue"
	clk.unix = p.VotingEndsAt - 1
	code, resp = postID(t, app, queuePath, org)
	expectStatus(t, http.MethodPost, queuePath, code, resp, http.StatusConflict)
	if got := mustGetProposal(t, app, org, p.ID); got.Status != "open" || got.QueuedAt != 0 {
		t.Fatalf("early queue mutated proposal: %+v", got)
	}

	clk.unix = p.VotingEndsAt
	code, resp = postID(t, app, queuePath, org)
	expectStatus(t, http.MethodPost, queuePath, code, resp, http.StatusOK)
	queued := decodeBody[ProposalView](t, resp)
	if queued.Status != "queued" || queued.QueuedAt != p.VotingEndsAt || queued.Eta != p.VotingEndsAt+wantRules.TimelockSecs || !queued.Passed || queued.ActivePauseUntil != 0 {
		t.Fatalf("queued proposal = %+v", queued)
	}
	code, resp = postID(t, app, queuePath, org)
	expectStatus(t, http.MethodPost, queuePath, code, resp, http.StatusConflict)

	execPath := "/v1/governance/proposals/" + p.ID + "/execute"
	clk.unix = queued.Eta - 1
	code, resp = postID(t, app, execPath, org)
	expectStatus(t, http.MethodPost, execPath, code, resp, http.StatusConflict)
	if got := mustGetProposal(t, app, org, p.ID); got.Status != "queued" {
		t.Fatalf("early execute mutated proposal: %+v", got)
	}

	clk.unix = queued.Eta
	code, resp = postID(t, app, execPath, org)
	expectStatus(t, http.MethodPost, execPath, code, resp, http.StatusOK)
	executed := decodeBody[ProposalView](t, resp)
	if executed.Status != "executed" || executed.ExecutedAt != queued.Eta || executed.ForWeight != 2 || executed.AgainstWeight != 1 || !executed.Passed {
		t.Fatalf("executed proposal = %+v", executed)
	}
	code, resp = postID(t, app, execPath, org)
	expectStatus(t, http.MethodPost, execPath, code, resp, http.StatusConflict)

	wantFinal := wantParams
	wantFinal.FeeBps = 300
	code, resp = call(t, app, http.MethodGet, "/v1/governance/params", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/params", code, resp, http.StatusOK)
	finalParams := decodeBody[ParamsView](t, resp)
	if finalParams.Params != wantFinal || finalParams.UpdatedAt != queued.Eta {
		t.Fatalf("final params = %+v, want %+v", finalParams, wantFinal)
	}

	recs := mustRecords(t, app, org)
	if recs.GenesisHash != dao.GenesisHash || len(recs.Records) != 7 || recs.HeadHash != recs.Records[6].Hash {
		t.Fatalf("records envelope = %+v", recs)
	}
	wantKinds := []string{recordKindGenesis, recordKindProposal, recordKindVote, recordKindVote, recordKindVote, recordKindQueue, recordKindExecute}
	wantAts := []int64{testGenesisTime, testGenesisTime, testGenesisTime, testGenesisTime, testGenesisTime, p.VotingEndsAt, queued.Eta}
	prev := zeroHash
	for i, r := range recs.Records {
		if r.Seq != int64(i+1) || r.Kind != wantKinds[i] || r.At != wantAts[i] || r.PrevHash != prev || len(r.Hash) != 64 {
			t.Fatalf("record %d = %+v (want kind %s at %d prev %s)", i+1, r, wantKinds[i], wantAts[i], prev)
		}
		prev = r.Hash
	}

	code, resp = call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, resp, http.StatusOK)
	finalDAO := decodeBody[DAOView](t, resp)
	if finalDAO.Params != wantFinal || finalDAO.RecordCount != 7 || finalDAO.HeadHash != recs.HeadHash || finalDAO.UpdatedAt != queued.Eta {
		t.Fatalf("final DAO = %+v", finalDAO)
	}
	if !reflect.DeepEqual(finalDAO.Rules, wantRules) || !reflect.DeepEqual(finalDAO.Members, wantMembers) {
		t.Fatalf("execution changed immutable rules or members: %+v", finalDAO)
	}

	code, resp = call(t, app, http.MethodGet, "/v1/governance/proposals", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/proposals", code, resp, http.StatusOK)
	finalList := decodeBody[ProposalListView](t, resp)
	if len(finalList.Proposals) != 1 || !reflect.DeepEqual(finalList.Proposals[0], executed) {
		t.Fatalf("final proposals = %+v, want %+v", finalList, executed)
	}

	replayed, err := Replay(recs.Records)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if !replayed.Valid || replayed.Org != org || replayed.GenesisHash != dao.GenesisHash || replayed.HeadHash != recs.HeadHash || replayed.Records != 7 {
		t.Fatalf("Replay result = %+v", replayed)
	}
	if replayed.Params != wantFinal {
		t.Fatalf("replayed params = %+v, want %+v", replayed.Params, wantFinal)
	}
	if len(replayed.Proposals) != 1 || !reflect.DeepEqual(replayed.Proposals[0], executed) {
		t.Fatalf("replayed proposal = %+v, want %+v", replayed.Proposals, executed)
	}
}

func TestGovernanceStateSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	org := "acme"
	signers := threeSigners()

	app1, s1, clk := mountGovernanceAt(t, dir)
	dao := mustGenesis(t, app1, org, signers)
	q := queuedProposal(t, app1, clk, org, dao, signers, "nonce-reopen-01")
	clk.unix = q.Eta
	path := "/v1/governance/proposals/" + q.ID + "/execute"
	code, body := postID(t, app1, path, org)
	expectStatus(t, http.MethodPost, path, code, body, http.StatusOK)
	wantDAO := func() DAOView {
		code, body := call(t, app1, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
		expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusOK)
		return decodeBody[DAOView](t, body)
	}()
	wantRecs := mustRecords(t, app1, org)
	if err := s1.store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	app2, _, clk2 := mountGovernanceAt(t, dir)
	clk2.unix = clk.unix
	code, body = call(t, app2, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusOK)
	gotDAO := decodeBody[DAOView](t, body)
	if !reflect.DeepEqual(gotDAO, wantDAO) {
		t.Fatalf("reopened dao = %+v, want %+v", gotDAO, wantDAO)
	}
	gotRecs := mustRecords(t, app2, org)
	if !reflect.DeepEqual(gotRecs, wantRecs) {
		t.Fatalf("reopened records differ")
	}
	if _, err := Replay(gotRecs.Records); err != nil {
		t.Fatalf("replay after reopen: %v", err)
	}

	p2 := mustProposal(t, app2, org, gotDAO, signers[1], ParamFeeBps, 300, 350, "nonce-reopen-02")
	if p2.ID != "p-2" || p2.PrevValue != 300 || p2.NewValue != 350 {
		t.Fatalf("p-2 = %+v", p2)
	}
	full := mustRecords(t, app2, org)
	if len(full.Records) != 8 {
		t.Fatalf("records after p-2 = %d, want 8", len(full.Records))
	}
	replayed, err := Replay(full.Records)
	if err != nil {
		t.Fatalf("Replay after p-2: %v", err)
	}
	if len(replayed.Proposals) != 2 || replayed.Proposals[1].ID != "p-2" || replayed.Params.FeeBps != 300 {
		t.Fatalf("replayed after p-2 = %+v", replayed)
	}
}

func TestReplayRejectsTamperedChains(t *testing.T) {
	recs := executedFlowRecords(t)
	if res, err := Replay(recs); err != nil || !res.Valid {
		t.Fatalf("baseline Replay = (%+v,%v)", res, err)
	}
	if res, err := Replay(rechainRecords(t, recs)); err != nil || !res.Valid || res.HeadHash != recs[len(recs)-1].Hash {
		t.Fatalf("rechained pristine Replay = (%+v,%v)", res, err)
	}

	t.Run("empty", func(t *testing.T) {
		if _, err := Replay(nil); err == nil {
			t.Fatal("Replay(nil) accepted")
		}
	})

	t.Run("does not start at genesis", func(t *testing.T) {
		if _, err := Replay(recs[1:]); err == nil {
			t.Fatal("Replay without genesis accepted")
		}
	})

	cases := []struct {
		name   string
		mutate func(t *testing.T, in []RecordView)
	}{
		{"sequence gap", func(t *testing.T, in []RecordView) { in[2].Seq = 9 }},
		{"prev hash mismatch", func(t *testing.T, in []RecordView) { in[2].PrevHash = strings.Repeat("a", 64) }},
		{"record hash mismatch", func(t *testing.T, in []RecordView) { in[3].Hash = flipHex(in[3].Hash) }},
		{"unknown record kind", func(t *testing.T, in []RecordView) { in[1].Kind = "mystery" }},
		{"payload changed without rehash", func(t *testing.T, in []RecordView) {
			in[1].Payload = bytes.Replace(in[1].Payload, []byte(`"newValue":300`), []byte(`"newValue":301`), 1)
			if bytes.Equal(in[1].Payload, recs[1].Payload) {
				t.Fatal("payload replacement did not match")
			}
		}},
		{"time moves backwards", func(t *testing.T, in []RecordView) { in[3].At = in[2].At - 1 }},
		{"non-canonical payload", func(t *testing.T, in []RecordView) {
			_, canonical, err := decodePayload(in[1].Kind, in[1].Payload)
			if err != nil {
				t.Fatalf("decode payload: %v", err)
			}
			var indented bytes.Buffer
			if err := json.Indent(&indented, canonical, "", "  "); err != nil {
				t.Fatalf("indent: %v", err)
			}
			in[1].Payload = append(json.RawMessage(nil), indented.Bytes()...)
		}},
		{"null payload", func(t *testing.T, in []RecordView) { in[1].Payload = json.RawMessage("null") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]RecordView(nil), recs...)
			tc.mutate(t, bad)
			if _, err := Replay(bad); err == nil {
				t.Fatalf("Replay accepted tampered chain (%s)", tc.name)
			}
		})
	}

	t.Run("non-canonical payload error names canonical", func(t *testing.T) {
		bad := append([]RecordView(nil), recs...)
		_, canonical, _ := decodePayload(bad[1].Kind, bad[1].Payload)
		var indented bytes.Buffer
		_ = json.Indent(&indented, canonical, "", "  ")
		bad[1].Payload = append(json.RawMessage(nil), indented.Bytes()...)
		_, err := Replay(bad)
		if err == nil || !strings.Contains(err.Error(), "canonical") {
			t.Fatalf("error = %v, want canonical rejection", err)
		}
	})

	forged := []struct {
		name   string
		mutate func(t *testing.T, in []RecordView)
	}{
		{"vote choice signature forgery", func(t *testing.T, in []RecordView) {
			rewritePayload(t, &in[2], func(v any) { v.(*votePayload).Intent.Choice = "against" })
		}},
		{"proposal value signature forgery", func(t *testing.T, in []RecordView) {
			rewritePayload(t, &in[1], func(v any) { v.(*proposalPayload).Intent.NewValue = 301 })
		}},
		{"genesis weight signature forgery", func(t *testing.T, in []RecordView) {
			rewritePayload(t, &in[0], func(v any) { v.(*genesisPayload).Body.Members[0].Weight = 2 })
		}},
		{"early queue", func(t *testing.T, in []RecordView) { in[5].At = in[4].At + 1 }},
		{"early execute", func(t *testing.T, in []RecordView) { in[6].At = in[5].At + 1 }},
	}
	for _, tc := range forged {
		t.Run("rehashed "+tc.name, func(t *testing.T) {
			bad := append([]RecordView(nil), recs...)
			tc.mutate(t, bad)
			bad = rechainRecords(t, bad)
			if _, err := Replay(bad); err == nil {
				t.Fatalf("Replay accepted rehashed forged chain (%s)", tc.name)
			}
		})
	}

	t.Run("rehashed double execute appended", func(t *testing.T) {
		bad := append(append([]RecordView(nil), recs...), RecordView{
			Kind: recordKindExecute, At: recs[6].At + 1, Payload: append(json.RawMessage(nil), recs[6].Payload...),
		})
		bad = rechainRecords(t, bad)
		if _, err := Replay(bad); err == nil {
			t.Fatal("Replay accepted a rehashed second execute")
		}
	})

	if res, err := Replay(recs); err != nil || !res.Valid {
		t.Fatalf("original records no longer replay: (%+v,%v)", res, err)
	}
}

func flipHex(s string) string {
	b := []byte(s)
	if b[0] == '0' {
		b[0] = '1'
	} else {
		b[0] = '0'
	}
	return string(b)
}

type genesisCase struct {
	name   string
	mutate func(t *testing.T, in *GenesisIn)
	want   int
}

func TestGenesisValidation(t *testing.T) {
	app, _, _ := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	cases := []genesisCase{
		{"too few members", func(_ *testing.T, in *GenesisIn) {
			in.Members = in.Members[:2]
			in.Signatures = in.Signatures[:2]
		}, http.StatusBadRequest},
		{"too many members", func(_ *testing.T, in *GenesisIn) {
			in.Members = make([]Member, maxMembers+1)
			in.Signatures = nil
		}, http.StatusBadRequest},
		{"duplicate member id", func(_ *testing.T, in *GenesisIn) { in.Members[1].ID = in.Members[0].ID }, http.StatusBadRequest},
		{"duplicate member key", func(_ *testing.T, in *GenesisIn) { in.Members[1].PublicKey = in.Members[0].PublicKey }, http.StatusBadRequest},
		{"invalid member id", func(_ *testing.T, in *GenesisIn) { in.Members[2].ID = "bad id" }, http.StatusBadRequest},
		{"invalid member key", func(_ *testing.T, in *GenesisIn) { in.Members[0].PublicKey = "not-base64" }, http.StatusBadRequest},
		{"weight zero", func(_ *testing.T, in *GenesisIn) { in.Members[0].Weight = 0 }, http.StatusBadRequest},
		{"weight above max", func(_ *testing.T, in *GenesisIn) { in.Members[0].Weight = maxWeight + 1 }, http.StatusBadRequest},
		{"missing signatures", func(_ *testing.T, in *GenesisIn) { in.Signatures = in.Signatures[:2] }, http.StatusForbidden},
		{"duplicate signature signer", func(_ *testing.T, in *GenesisIn) { in.Signatures[2] = in.Signatures[0] }, http.StatusForbidden},
		{"unknown signer", func(_ *testing.T, in *GenesisIn) { in.Signatures[2].Signer = "mallory" }, http.StatusForbidden},
		{"tampered signature", func(t *testing.T, in *GenesisIn) {
			in.Signatures[0].Value = flipBase64(t, in.Signatures[0].Value)
		}, http.StatusForbidden},
		{"signed for another org", func(t *testing.T, in *GenesisIn) {
			other := genesisFor(t, "other-org", signers, defaultRules(), defaultParams())
			in.Signatures = other.Signatures
		}, http.StatusForbidden},
		{"signed over different rules", func(t *testing.T, in *GenesisIn) {
			in.Rules.ThresholdBps++
		}, http.StatusForbidden},
		{"signed over different weight", func(t *testing.T, in *GenesisIn) {
			in.Members[0].Weight = 2
		}, http.StatusForbidden},
	}
	addRule := func(name string, fn func(*Rules), want int) {
		cases = append(cases, genesisCase{name, func(_ *testing.T, in *GenesisIn) { fn(&in.Rules) }, want})
	}
	addRule("quorum zero", func(r *Rules) { r.QuorumBps = 0 }, http.StatusBadRequest)
	addRule("quorum above 10000", func(r *Rules) { r.QuorumBps = 10_001 }, http.StatusBadRequest)
	addRule("threshold zero", func(r *Rules) { r.ThresholdBps = 0 }, http.StatusBadRequest)
	addRule("threshold above 10000", func(r *Rules) { r.ThresholdBps = 10_001 }, http.StatusBadRequest)
	addRule("voting period zero", func(r *Rules) { r.VotingPeriodSecs = 0 }, http.StatusBadRequest)
	addRule("voting period too long", func(r *Rules) { r.VotingPeriodSecs = maxPeriodSecs + 1 }, http.StatusBadRequest)
	addRule("timelock zero", func(r *Rules) { r.TimelockSecs = 0 }, http.StatusBadRequest)
	addRule("timelock too long", func(r *Rules) { r.TimelockSecs = maxPeriodSecs + 1 }, http.StatusBadRequest)
	addRule("emergency threshold one", func(r *Rules) { r.EmergencyThreshold = 1 }, http.StatusBadRequest)
	addRule("emergency threshold above members", func(r *Rules) { r.EmergencyThreshold = 4 }, http.StatusBadRequest)
	addRule("emergency max zero", func(r *Rules) { r.EmergencyMaxSecs = 0 }, http.StatusBadRequest)
	addRule("emergency max too long", func(r *Rules) { r.EmergencyMaxSecs = maxEmergencySecs + 1 }, http.StatusBadRequest)

	addParam := func(name string, fn func(*Params)) {
		cases = append(cases, genesisCase{name, func(_ *testing.T, in *GenesisIn) { fn(&in.InitialParams) }, http.StatusBadRequest})
	}
	addParam("fee below zero", func(p *Params) { p.FeeBps = -1 })
	addParam("fee above max", func(p *Params) { p.FeeBps = 10_001 })
	addParam("routing window zero", func(p *Params) { p.RoutingWindowSecs = 0 })
	addParam("routing window too long", func(p *Params) { p.RoutingWindowSecs = 86_401 })
	addParam("verifier score negative", func(p *Params) { p.VerifierMinScoreBps = -1 })
	addParam("verifier score above max", func(p *Params) { p.VerifierMinScoreBps = 10_001 })

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := genesisFor(t, org, signers, defaultRules(), defaultParams())
			tc.mutate(t, &in)
			code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", org, "u-"+org, in, nil)
			expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, tc.want)
			code, body = call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
			expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusNotFound)
		})
	}

	dao := mustGenesis(t, app, org, signers)
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", org, "u-"+org,
		genesisFor(t, org, signers, defaultRules(), defaultParams()), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusConflict)

	betaSigners := threeSigners()
	beta := mustGenesis(t, app, "beta", betaSigners)
	if beta.Org != "beta" || beta.GenesisHash == dao.GenesisHash {
		t.Fatalf("beta DAO = %+v", beta)
	}
}

func TestGenesisBoundaryValuesAccepted(t *testing.T) {
	app, _, _ := mountGovernance(t)
	signers := threeSigners()

	minRules := Rules{QuorumBps: 1, ThresholdBps: 1, VotingPeriodSecs: 1, TimelockSecs: 1, EmergencyThreshold: 2, EmergencyMaxSecs: 1}
	minParams := Params{FeeBps: 0, RoutingWindowSecs: 1, VerifierMinScoreBps: 0}
	in := genesisWith(t, "min-org", signers, []int64{1, 1, maxWeight}, minRules, minParams)
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", "min-org", "u-min", in, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	minDAO := decodeBody[DAOView](t, body)
	if !reflect.DeepEqual(minDAO.Rules, minRules) || minDAO.Params != minParams || minDAO.Members[2].Weight != maxWeight {
		t.Fatalf("min DAO = %+v", minDAO)
	}

	maxRules := Rules{QuorumBps: 10_000, ThresholdBps: 10_000, VotingPeriodSecs: maxPeriodSecs, TimelockSecs: maxPeriodSecs, EmergencyThreshold: 3, EmergencyMaxSecs: maxEmergencySecs}
	maxParams := Params{FeeBps: 10_000, RoutingWindowSecs: 86_400, VerifierMinScoreBps: 10_000}
	in = genesisWith(t, "max-org", signers, []int64{maxWeight, maxWeight, maxWeight}, maxRules, maxParams)
	code, body = call(t, app, http.MethodPost, "/v1/governance/genesis", "max-org", "u-max", in, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	maxDAO := decodeBody[DAOView](t, body)
	if !reflect.DeepEqual(maxDAO.Rules, maxRules) || maxDAO.Params != maxParams {
		t.Fatalf("max DAO = %+v", maxDAO)
	}
}

func TestRequestsRequireValidatedOrgPrincipal(t *testing.T) {
	app, _, _ := mountGovernance(t)
	code, body := call(t, app, http.MethodGet, "/v1/governance/dao", "", "", nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusUnauthorized)

	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", "", "u-anon", nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusForbidden)

	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", "acme", "", nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusUnauthorized)

	code, body = call(t, app, http.MethodPost, "/v1/governance/genesis", "", "", map[string]any{}, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusUnauthorized)
}

func TestAdminFlagsDoNotGrantGovernanceAuthority(t *testing.T) {
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	admin := newTestSigner("admin")
	adminHeaders := map[string]string{
		"X-User-IsAdmin":    "true",
		"X-User-IsOrgAdmin": "true",
		"X-User-Owner":      "admin",
		"X-User-IsApp":      "false",
	}

	unsigned := genesisFor(t, org, signers, defaultRules(), defaultParams())
	unsigned.Signatures = nil
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", org, "u-"+org, unsigned, adminHeaders)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusForbidden)
	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, adminHeaders)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusNotFound)

	dao := mustGenesis(t, app, org, signers)

	adminProposal := proposalFor(t, org, dao.GenesisHash, admin, kindParam, ParamFeeBps, 250, 300, "nonce-admin-0001")
	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org, adminProposal, adminHeaders)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, body, http.StatusForbidden)

	p := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 300, "nonce-member-0001")
	adminVote := voteFor(t, org, p, admin, "for")
	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals/"+p.ID+"/votes", org, "u-"+org, adminVote, adminHeaders)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals/"+p.ID+"/votes", code, body, http.StatusForbidden)

	queuePath := "/v1/governance/proposals/" + p.ID + "/queue"
	code, body = call(t, app, http.MethodPost, queuePath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, queuePath, code, body, http.StatusConflict)

	execPath := "/v1/governance/proposals/" + p.ID + "/execute"
	code, body = call(t, app, http.MethodPost, execPath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, execPath, code, body, http.StatusConflict)

	emergency := emergencyFor(t, org, dao.GenesisHash, p.ID, testGenesisTime+600, admin, newTestSigner("root"))
	code, body = call(t, app, http.MethodPost, "/v1/governance/emergency", org, "u-"+org, emergency, adminHeaders)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency", code, body, http.StatusForbidden)

	mustVote(t, app, org, p, signers[0], "for")
	mustVote(t, app, org, p, signers[1], "for")
	mustVote(t, app, org, p, signers[2], "against")
	clk.unix = p.VotingEndsAt - 1
	code, body = call(t, app, http.MethodPost, queuePath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, queuePath, code, body, http.StatusConflict)

	clk.unix = p.VotingEndsAt
	code, body = call(t, app, http.MethodPost, queuePath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, queuePath, code, body, http.StatusOK)
	queued := decodeBody[ProposalView](t, body)

	clk.unix = queued.Eta - 1
	code, body = call(t, app, http.MethodPost, execPath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, execPath, code, body, http.StatusConflict)
	clk.unix = queued.Eta
	code, body = call(t, app, http.MethodPost, execPath, org, "u-"+org, struct{}{}, adminHeaders)
	expectStatus(t, http.MethodPost, execPath, code, body, http.StatusOK)

	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, adminHeaders)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusOK)
	after := decodeBody[DAOView](t, body)
	if after.Params.FeeBps != 300 || !reflect.DeepEqual(after.Rules, dao.Rules) || !reflect.DeepEqual(after.Members, dao.Members) {
		t.Fatalf("DAO after keeper execution = %+v", after)
	}
}

func TestUseMountsAndShutdown(t *testing.T) {
	t.Setenv("CLOUD_DATA_DIR", t.TempDir())
	app := zip.New(zip.Config{Logger: luxlog.New("test")})
	app.Use(cloud.Bridge())
	if err := Use(app, cloud.Deps{}); err != nil {
		t.Fatalf("Use: %v", err)
	}
	t.Cleanup(func() { _ = Shutdown(context.Background()) })

	code, body := call(t, app, http.MethodGet, "/v1/governance/dao", "mounted-org", "u-mounted", nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusNotFound)

	signers := threeSigners()
	code, body = call(t, app, http.MethodPost, "/v1/governance/genesis", "mounted-org", "u-mounted",
		genesisFor(t, "mounted-org", signers, defaultRules(), defaultParams()), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	dao := decodeBody[DAOView](t, body)
	if dao.Org != "mounted-org" {
		t.Fatalf("mounted genesis DAO = %+v", dao)
	}
	if err := Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestRecordCapsAndTimeMath(t *testing.T) {
	if _, err := addSeconds(0, 0); err == nil {
		t.Fatal("addSeconds(0,0) succeeded")
	}
	if _, err := addSeconds(0, -1); err == nil {
		t.Fatal("addSeconds(0,-1) succeeded")
	}
	if _, err := addSeconds(-1, 1); err == nil {
		t.Fatal("addSeconds(-1,1) succeeded")
	}
	if _, err := addSeconds(math.MaxInt64, 1); err == nil {
		t.Fatal("addSeconds overflow succeeded")
	}
	if got, err := addSeconds(10, 5); err != nil || got != 15 {
		t.Fatalf("addSeconds(10,5) = (%d,%v)", got, err)
	}

	st := &state{Org: "o", UpdatedAt: 100}
	if err := appendRecord(st, recordKindQueue, 99, queuePayload{Org: "o"}); err == nil {
		t.Fatal("appendRecord accepted a backwards timestamp")
	}
	full := &state{Org: "o", UpdatedAt: 1, Records: make([]record, maxRecords)}
	if err := appendRecord(full, recordKindQueue, 2, queuePayload{Org: "o"}); err == nil {
		t.Fatal("appendRecord accepted beyond maxRecords")
	}

	propState := &state{
		Org:         "o",
		GenesisHash: "d",
		Params:      defaultParams(),
		Proposals:   make([]*proposal, maxProposals),
	}
	_, err := applyProposal(propState, 1, proposalPayload{
		ProposalID: "p-1025",
		Intent: proposalIntent{
			Org: "o", DAO: "d", Kind: kindParam, Param: ParamFeeBps,
			PrevValue: 250, NewValue: 300, Proposer: "alice", Nonce: "nonce-cap-0001",
		},
	})
	if err == nil {
		t.Fatal("applyProposal accepted beyond maxProposals")
	}

	emergencyState := &state{
		Org:         "o",
		GenesisHash: "d",
		Rules:       defaultRules(),
		Members:     membersOf(threeSigners()...),
		Proposals:   []*proposal{{ID: "p-1", Status: proposalStatusOpen}},
	}
	for _, expiresAt := range []int64{10, 10 + maxEmergencySecs + 1} {
		err := applyEmergency(emergencyState, 10, emergencyPayload{
			Intent: emergencyIntent{
				Org: "o", DAO: "d", ProposalID: "p-1", Scope: scopePauseExecution, ExpiresAt: expiresAt,
			},
		})
		if err == nil {
			t.Fatalf("applyEmergency accepted expiresAt=%d at=10", expiresAt)
		}
	}
	wrongScope := emergencyPayload{
		Intent: emergencyIntent{
			Org: "o", DAO: "d", ProposalID: "p-1", Scope: "rewrite_rules", ExpiresAt: 20,
		},
	}
	if err := applyEmergency(emergencyState, 10, wrongScope); err == nil {
		t.Fatal("applyEmergency accepted a non-pause scope")
	}
}

func TestDeterministicHashesAcrossDatabases(t *testing.T) {
	org := "det-org"
	signers := threeSigners()
	get := func(dir, target string) DAOView {
		t.Helper()
		app, _, _ := mountGovernanceAt(t, dir)
		return mustGenesis(t, app, target, signers)
	}
	a := get(t.TempDir(), org)
	b := get(t.TempDir(), org)
	c := get(t.TempDir(), "det-other")
	if a.GenesisHash != b.GenesisHash || a.HeadHash != b.HeadHash {
		t.Fatalf("same genesis produced different hashes: %s/%s vs %s/%s", a.GenesisHash, a.HeadHash, b.GenesisHash, b.HeadHash)
	}
	if a.GenesisHash == c.GenesisHash {
		t.Fatalf("different org produced the same genesis hash %s", a.GenesisHash)
	}
}
