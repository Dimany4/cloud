package governance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
)

func voteWithIntent(t *testing.T, intent voteIntent, signer *testSigner) VoteIn {
	t.Helper()
	d, err := digestOf(domainVote, intent)
	if err != nil {
		t.Fatalf("digestOf vote: %v", err)
	}
	return VoteIn{Choice: intent.Choice, Voter: intent.Voter, Signature: signBytes(signer.priv, d)}
}

func TestProposalValidation(t *testing.T) {
	app, _, _ := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	alice := signers[0]
	mallory := newTestSigner("mallory")

	noDAO := proposalFor(t, org, strings.Repeat("a", 64), alice, kindParam, ParamFeeBps, 250, 300, "nonce-no-dao-01")
	code, body := call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org, noDAO, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, body, http.StatusNotFound)

	dao := mustGenesis(t, app, org, signers)
	base := func(nonce string) ProposalIn {
		return proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 300, nonce)
	}
	cases := []struct {
		name string
		req  ProposalIn
		want int
	}{
		{"treasury kind rejected", proposalFor(t, org, dao.GenesisHash, alice, "treasury", ParamFeeBps, 250, 300, "nonce-bad-kind-01"), http.StatusBadRequest},
		{"empty kind rejected", proposalFor(t, org, dao.GenesisHash, alice, "", ParamFeeBps, 250, 300, "nonce-bad-kind-02"), http.StatusBadRequest},
		{"unknown param rejected", proposalFor(t, org, dao.GenesisHash, alice, kindParam, "treasurySpend", 0, 100, "nonce-bad-param-1"), http.StatusBadRequest},
		{"fee below zero", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, -1, "nonce-fee-low-001"), http.StatusBadRequest},
		{"fee above max", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 10_001, "nonce-fee-high-01"), http.StatusBadRequest},
		{"routing window zero", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamRoutingWindowSecs, 300, 0, "nonce-route-low-1"), http.StatusBadRequest},
		{"routing window too long", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamRoutingWindowSecs, 300, 86_401, "nonce-route-high1"), http.StatusBadRequest},
		{"verifier score negative", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamVerifierMinScore, 7_000, -1, "nonce-verif-low-1"), http.StatusBadRequest},
		{"verifier score above max", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamVerifierMinScore, 7_000, 10_001, "nonce-verif-high1"), http.StatusBadRequest},
		{"no-op proposal", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 250, "nonce-noop-00001"), http.StatusBadRequest},
		{"stale prev value", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 251, 300, "nonce-stale-0001"), http.StatusConflict},
		{"non-member proposer", proposalFor(t, org, dao.GenesisHash, mallory, kindParam, ParamFeeBps, 250, 300, "nonce-nonmember1"), http.StatusForbidden},
		{"short nonce", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 300, "short"), http.StatusBadRequest},
		{"bad nonce characters", proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 300, "bad nonce!"), http.StatusBadRequest},
		{"tampered signature", func() ProposalIn {
			in := base("nonce-tamper-0001")
			in.Signature = flipBase64(t, in.Signature)
			return in
		}(), http.StatusForbidden},
		{"signature over a different value", func() ProposalIn {
			in := base("nonce-diff-00001")
			in.NewValue = 301
			return in
		}(), http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, body := call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org, tc.req, nil)
			expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, body, tc.want)
		})
	}

	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusOK)
	if got := decodeBody[DAOView](t, body); got.RecordCount != 1 {
		t.Fatalf("rejected proposals changed record count to %d", got.RecordCount)
	}
	code, body = call(t, app, http.MethodGet, "/v1/governance/proposals", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/proposals", code, body, http.StatusOK)
	if got := decodeBody[ProposalListView](t, body); len(got.Proposals) != 0 {
		t.Fatalf("rejected proposals were stored: %+v", got)
	}

	p1 := mustProposal(t, app, org, dao, alice, ParamFeeBps, 250, 300, "nonce-dupe-00001")
	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org,
		proposalFor(t, org, dao.GenesisHash, alice, kindParam, ParamFeeBps, 250, 400, "nonce-dupe-00001"), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, body, http.StatusConflict)

	p2 := mustProposal(t, app, org, dao, signers[1], ParamFeeBps, 250, 350, "nonce-dupe-00001")
	if p1.ID != "p-1" || p2.ID != "p-2" {
		t.Fatalf("proposal ids = %s, %s", p1.ID, p2.ID)
	}
	code, body = call(t, app, http.MethodGet, "/v1/governance/proposals", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/proposals", code, body, http.StatusOK)
	if got := decodeBody[ProposalListView](t, body); len(got.Proposals) != 2 {
		t.Fatalf("proposals after valid creations = %d, want 2", len(got.Proposals))
	}
}

func TestVoteValidationAndWeightedOutcomes(t *testing.T) {
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	mallory := newTestSigner("mallory")
	weights := []int64{4, 3, 3}
	rules := defaultRules()
	daoIn := genesisWith(t, org, signers, weights, rules, defaultParams())
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", org, "u-"+org, daoIn, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	dao := decodeBody[DAOView](t, body)

	p1 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 300, "nonce-weight-001")
	p2 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 350, "nonce-weight-002")
	p3 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 400, "nonce-weight-003")
	p4 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 450, "nonce-weight-004")

	postVote := func(p ProposalView, in VoteIn) (int, []byte) {
		t.Helper()
		return call(t, app, http.MethodPost, "/v1/governance/proposals/"+p.ID+"/votes", org, "u-"+org, in, nil)
	}

	clk.unix = testGenesisTime - 1
	code, body = postVote(p1, voteFor(t, org, p1, signers[0], "for"))
	expectStatus(t, http.MethodPost, "/votes early", code, body, http.StatusConflict)
	clk.unix = testGenesisTime
	earlyQueue := "/v1/governance/proposals/" + p1.ID + "/queue"
	code, body = postID(t, app, earlyQueue, org)
	expectStatus(t, http.MethodPost, "/queue before voting ends", code, body, http.StatusConflict)
	if got := mustGetProposal(t, app, org, p1.ID); got.Status != "open" || got.QueuedAt != 0 || got.Eta != 0 {
		t.Fatalf("early queue mutated p1: %+v", got)
	}

	code, body = postVote(p1, voteFor(t, org, p1, signers[0], "yes"))
	expectStatus(t, http.MethodPost, "/votes bad choice", code, body, http.StatusBadRequest)

	code, body = postVote(p1, voteFor(t, org, p1, mallory, "for"))
	expectStatus(t, http.MethodPost, "/votes non-member", code, body, http.StatusForbidden)

	badSig := voteFor(t, org, p1, signers[0], "for")
	badSig.Signature = flipBase64(t, badSig.Signature)
	code, body = postVote(p1, badSig)
	expectStatus(t, http.MethodPost, "/votes tampered", code, body, http.StatusForbidden)

	crossProposal := voteWithIntent(t, voteIntent{
		Org: org, DAO: dao.GenesisHash, ProposalID: p1.ID, ProposalDigest: p2.Digest,
		Voter: signers[0].id, Choice: "for",
	}, signers[0])
	code, body = postVote(p1, crossProposal)
	expectStatus(t, http.MethodPost, "/votes cross-proposal digest", code, body, http.StatusForbidden)

	unknown := voteWithIntent(t, voteIntent{
		Org: org, DAO: dao.GenesisHash, ProposalID: "p-99", ProposalDigest: strings.Repeat("b", 64),
		Voter: signers[0].id, Choice: "for",
	}, signers[0])
	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals/p-99/votes", org, "u-"+org, unknown, nil)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals/p-99/votes", code, body, http.StatusNotFound)

	// p1: for=4, abstain=3 => participation 7/10 clears quorum; for/(for+against)=1 clears threshold.
	mustVote(t, app, org, p1, signers[0], "for")
	dup := mustVote(t, app, org, p1, signers[1], "abstain")
	if dup.ForWeight != 4 || dup.AbstainWeight != 3 || dup.AgainstWeight != 0 || !dup.QuorumReached || !dup.ThresholdReached || !dup.Passed {
		t.Fatalf("p1 tally = %+v", dup)
	}
	code, body = postVote(p1, voteFor(t, org, p1, signers[0], "abstain"))
	expectStatus(t, http.MethodPost, "/votes duplicate", code, body, http.StatusConflict)
	if got := mustGetProposal(t, app, org, p1.ID); got.ForWeight != 4 || got.AbstainWeight != 3 {
		t.Fatalf("duplicate vote changed tally: %+v", got)
	}

	// p2: for=4, against=3, abstain=3 => quorum 7/10 true, threshold 4/7 ~= 0.571 < 0.6 false.
	mustVote(t, app, org, p2, signers[0], "for")
	mustVote(t, app, org, p2, signers[1], "against")
	p2done := mustVote(t, app, org, p2, signers[2], "abstain")
	if p2done.ForWeight != 4 || p2done.AgainstWeight != 3 || p2done.AbstainWeight != 3 || !p2done.QuorumReached || p2done.ThresholdReached || p2done.Passed {
		t.Fatalf("p2 tally = %+v", p2done)
	}

	// p3: one 40% holder votes for => quorum false, threshold true, rejected.
	p3done := mustVote(t, app, org, p3, signers[0], "for")
	if p3done.ForWeight != 4 || p3done.QuorumReached || !p3done.ThresholdReached || p3done.Passed {
		t.Fatalf("p3 tally = %+v", p3done)
	}

	// p4: every weight abstains => quorum true, threshold false (zero for/against).
	mustVote(t, app, org, p4, signers[0], "abstain")
	mustVote(t, app, org, p4, signers[1], "abstain")
	p4done := mustVote(t, app, org, p4, signers[2], "abstain")
	if p4done.AbstainWeight != 10 || !p4done.QuorumReached || p4done.ThresholdReached || p4done.Passed {
		t.Fatalf("p4 tally = %+v", p4done)
	}

	clk.unix = p1.VotingEndsAt
	code, body = postVote(p3, voteFor(t, org, p3, signers[2], "for"))
	expectStatus(t, http.MethodPost, "/votes late", code, body, http.StatusConflict)

	queueP1 := "/v1/governance/proposals/" + p1.ID + "/queue"
	code, body = postID(t, app, queueP1, org)
	expectStatus(t, http.MethodPost, queueP1, code, body, http.StatusOK)
	queued := decodeBody[ProposalView](t, body)
	if queued.Status != "queued" || !queued.Passed {
		t.Fatalf("queued p1 = %+v", queued)
	}
	code, body = postVote(p1, voteFor(t, org, p1, signers[2], "against"))
	expectStatus(t, http.MethodPost, "/votes after queue", code, body, http.StatusConflict)

	for _, p := range []ProposalView{p2, p3, p4} {
		path := "/v1/governance/proposals/" + p.ID + "/queue"
		code, body = postID(t, app, path, org)
		expectStatus(t, http.MethodPost, path, code, body, http.StatusConflict)
		if got := mustGetProposal(t, app, org, p.ID); got.Status != "open" {
			t.Fatalf("%s status after rejected queue = %q", p.ID, got.Status)
		}
	}

	recs := mustRecords(t, app, org)
	if len(recs.Records) != 15 {
		t.Fatalf("records = %d, want 15", len(recs.Records))
	}
	replayed, err := Replay(recs.Records)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if !replayed.Valid || replayed.Params.FeeBps != 250 || len(replayed.Proposals) != 4 {
		t.Fatalf("Replay result = %+v", replayed)
	}
	wantStatus := []string{"queued", "open", "open", "open"}
	for i, p := range replayed.Proposals {
		if p.ID != fmt.Sprintf("p-%d", i+1) || p.Status != wantStatus[i] {
			t.Fatalf("replayed proposal %d = %+v, want status %s", i, p, wantStatus[i])
		}
	}
	if replayed.Proposals[0].ForWeight != 4 || replayed.Proposals[0].AbstainWeight != 3 || !replayed.Proposals[0].Passed {
		t.Fatalf("replayed p1 = %+v", replayed.Proposals[0])
	}
}

func TestOutcomeBoundaryExactness(t *testing.T) {
	rules := Rules{QuorumBps: 6_000, ThresholdBps: 6_000}
	cases := []struct {
		name      string
		weights   []int64
		votes     []string
		quorum    bool
		threshold bool
		passed    bool
	}{
		{
			name:    "exact quorum and exact threshold pass",
			weights: []int64{6, 4}, votes: []string{"for", "against"},
			quorum: true, threshold: true, passed: true,
		},
		{
			name:    "quorum one below fails despite unanimous threshold",
			weights: []int64{4, 1, 5}, votes: []string{"for", "for", ""},
			quorum: false, threshold: true, passed: false,
		},
		{
			name:    "quorum exact clears but threshold below fails",
			weights: []int64{5, 4, 1}, votes: []string{"for", "against", "abstain"},
			quorum: true, threshold: false, passed: false,
		},
		{
			name:    "all abstain meets quorum not threshold",
			weights: []int64{5, 4, 1}, votes: []string{"abstain", "abstain", "abstain"},
			quorum: true, threshold: false, passed: false,
		},
		{
			name:    "no votes pass nothing",
			weights: []int64{5, 4, 1}, votes: []string{"", "", ""},
			quorum: false, threshold: false, passed: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members := make([]Member, len(tc.weights))
			for i, w := range tc.weights {
				members[i] = Member{ID: fmt.Sprintf("m%d", i), Weight: w}
			}
			pr := &proposal{}
			for i, choice := range tc.votes {
				if choice == "" {
					continue
				}
				pr.Votes = append(pr.Votes, vote{Voter: fmt.Sprintf("m%d", i), Choice: choice, Weight: tc.weights[i]})
			}
			o := outcomeOf(pr, rules, members)
			if o.QuorumReached != tc.quorum || o.ThresholdReached != tc.threshold || o.Passed != tc.passed {
				t.Fatalf("outcome = %+v, want quorum %v threshold %v passed %v", o, tc.quorum, tc.threshold, tc.passed)
			}
		})
	}
}

func TestQueueExecuteStalenessAndDoubleExecution(t *testing.T) {
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	dao := mustGenesis(t, app, org, signers)

	p1 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 300, "nonce-stale-00001")
	p2 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 400, "nonce-stale-00002")
	p3 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 500, "nonce-stale-00003")
	for _, p := range []ProposalView{p1, p2, p3} {
		mustVote(t, app, org, p, signers[0], "for")
		mustVote(t, app, org, p, signers[1], "for")
		mustVote(t, app, org, p, signers[2], "against")
	}

	code, body := postID(t, app, "/v1/governance/proposals/p-999/queue", org)
	expectStatus(t, http.MethodPost, "/queue unknown", code, body, http.StatusNotFound)
	code, body = postID(t, app, "/v1/governance/proposals/p-999/execute", org)
	expectStatus(t, http.MethodPost, "/execute unknown", code, body, http.StatusNotFound)
	code, body = postID(t, app, "/v1/governance/proposals/"+p3.ID+"/execute", org)
	expectStatus(t, http.MethodPost, "/execute open", code, body, http.StatusConflict)

	clk.unix = p1.VotingEndsAt
	q1 := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/"+p1.ID+"/queue", org))
	q2 := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/"+p2.ID+"/queue", org))
	if q1.Status != "queued" || q2.Status != "queued" || q1.Eta != clk.unix+defaultRules().TimelockSecs {
		t.Fatalf("queued p1/p2 = %+v / %+v", q1, q2)
	}

	clk.unix = q1.Eta - 1
	earlyExecute := "/v1/governance/proposals/" + p1.ID + "/execute"
	code, body = postID(t, app, earlyExecute, org)
	expectStatus(t, http.MethodPost, "/execute before timelock", code, body, http.StatusConflict)
	if got := mustGetProposal(t, app, org, p1.ID); got.Status != "queued" || got.ExecutedAt != 0 || got.Eta != q1.Eta {
		t.Fatalf("early execute mutated p1: %+v", got)
	}
	clk.unix = q1.Eta
	exec1 := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/"+p1.ID+"/execute", org))
	if exec1.Status != "executed" || exec1.ExecutedAt != clk.unix {
		t.Fatalf("executed p1 = %+v", exec1)
	}
	code, body = postID(t, app, "/v1/governance/proposals/"+p1.ID+"/execute", org)
	expectStatus(t, http.MethodPost, "/execute twice", code, body, http.StatusConflict)

	code, body = postID(t, app, "/v1/governance/proposals/"+p2.ID+"/execute", org)
	expectStatus(t, http.MethodPost, "/execute stale queued", code, body, http.StatusConflict)
	code, body = postID(t, app, "/v1/governance/proposals/"+p2.ID+"/queue", org)
	expectStatus(t, http.MethodPost, "/queue queued", code, body, http.StatusConflict)
	code, body = postID(t, app, "/v1/governance/proposals/"+p3.ID+"/queue", org)
	expectStatus(t, http.MethodPost, "/queue stale open", code, body, http.StatusConflict)

	if got := mustGetProposal(t, app, org, p2.ID); got.Status != "queued" {
		t.Fatalf("stale queued p2 status = %q", got.Status)
	}
	if got := mustGetProposal(t, app, org, p3.ID); got.Status != "open" || got.QueuedAt != 0 {
		t.Fatalf("stale open p3 = %+v", got)
	}
	code, body = call(t, app, http.MethodGet, "/v1/governance/params", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/params", code, body, http.StatusOK)
	if got := decodeBody[ParamsView](t, body); got.Params.FeeBps != 300 {
		t.Fatalf("fee after p1 execute = %d, want 300", got.Params.FeeBps)
	}

	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org,
		proposalFor(t, org, dao.GenesisHash, signers[0], kindParam, ParamFeeBps, 250, 350, "nonce-stale-old-1"), nil)
	expectStatus(t, http.MethodPost, "/proposals stale prev", code, body, http.StatusConflict)
	p4 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 300, 350, "nonce-stale-00004")
	if p4.ID != "p-4" || p4.PrevValue != 300 {
		t.Fatalf("p4 = %+v", p4)
	}

	recs := mustRecords(t, app, org)
	if len(recs.Records) != 17 {
		t.Fatalf("records = %d, want 17", len(recs.Records))
	}
	replayed, err := Replay(recs.Records)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed.Params.FeeBps != 300 || len(replayed.Proposals) != 4 {
		t.Fatalf("replay = %+v", replayed)
	}
	wantStatus := []string{"executed", "queued", "open", "open"}
	for i, p := range replayed.Proposals {
		if p.Status != wantStatus[i] {
			t.Fatalf("replay proposal %s status = %s, want %s", p.ID, p.Status, wantStatus[i])
		}
	}
}

func TestEmergencyPauseBoundsAndAbuse(t *testing.T) {
	app, _, clk := mountGovernance(t)
	org := "acme"
	signers := threeSigners()
	dao := mustGenesis(t, app, org, signers)
	queued := queuedProposal(t, app, clk, org, dao, signers, "nonce-emerg-001")
	baseRecords := len(mustRecords(t, app, org).Records)
	if baseRecords != 6 {
		t.Fatalf("baseline records = %d, want 6", baseRecords)
	}

	postEmergency := func(in EmergencyIn) (int, []byte) {
		t.Helper()
		return call(t, app, http.MethodPost, "/v1/governance/emergency", org, "u-"+org, in, nil)
	}

	at := clk.unix
	bad := []struct {
		name string
		in   EmergencyIn
		want int
	}{
		{"unknown proposal", emergencyFor(t, org, dao.GenesisHash, "p-99", at+600, signers[0], signers[1]), http.StatusNotFound},
		{"one signature below threshold", emergencyFor(t, org, dao.GenesisHash, queued.ID, at+600, signers[0]), http.StatusForbidden},
		{"duplicate signer", func() EmergencyIn {
			in := emergencyFor(t, org, dao.GenesisHash, queued.ID, at+600, signers[0], signers[1])
			in.Signatures[1] = in.Signatures[0]
			return in
		}(), http.StatusForbidden},
		{"non-member signer", emergencyFor(t, org, dao.GenesisHash, queued.ID, at+600, signers[0], newTestSigner("mallory")), http.StatusForbidden},
		{"tampered signature", func() EmergencyIn {
			in := emergencyFor(t, org, dao.GenesisHash, queued.ID, at+600, signers[0], signers[1])
			in.Signatures[0].Value = flipBase64(t, in.Signatures[0].Value)
			return in
		}(), http.StatusForbidden},
		{"signed for another org", emergencyFor(t, "other-org", dao.GenesisHash, queued.ID, at+600, signers[0], signers[1]), http.StatusForbidden},
		{"already expired", emergencyFor(t, org, dao.GenesisHash, queued.ID, at, signers[0], signers[1]), http.StatusBadRequest},
		{"expires in the past", emergencyFor(t, org, dao.GenesisHash, queued.ID, at-1, signers[0], signers[1]), http.StatusBadRequest},
		{"exceeds emergency max", emergencyFor(t, org, dao.GenesisHash, queued.ID, at+defaultRules().EmergencyMaxSecs+1, signers[0], signers[1]), http.StatusBadRequest},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			code, body := postEmergency(tc.in)
			expectStatus(t, http.MethodPost, "/v1/governance/emergency", code, body, tc.want)
		})
	}
	if got := len(mustRecords(t, app, org).Records); got != baseRecords {
		t.Fatalf("rejected emergencies appended records: %d, want %d", got, baseRecords)
	}

	eta := queued.Eta
	pauseExpiry := eta + 600
	clk.unix = eta - 600
	em := emergencyFor(t, org, dao.GenesisHash, queued.ID, pauseExpiry, signers[0], signers[1])
	code, body := postEmergency(em)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency", code, body, http.StatusCreated)
	emView := decodeBody[EmergencyView](t, body)
	if emView.ProposalID != queued.ID || emView.ExpiresAt != pauseExpiry || emView.CreatedAt != clk.unix ||
		len(emView.Signers) != 2 || emView.Signers[0] != signers[0].id || emView.Signers[1] != signers[1].id {
		t.Fatalf("emergency view = %+v", emView)
	}
	paused := mustGetProposal(t, app, org, queued.ID)
	if paused.Status != "queued" || paused.Eta != eta || paused.ActivePauseUntil != pauseExpiry || paused.NewValue != 300 {
		t.Fatalf("paused proposal = %+v", paused)
	}

	overlap := emergencyFor(t, org, dao.GenesisHash, queued.ID, eta+500, signers[0], signers[2])
	code, body = postEmergency(overlap)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency overlapping", code, body, http.StatusConflict)

	execPath := "/v1/governance/proposals/" + queued.ID + "/execute"
	for _, now := range []int64{eta, pauseExpiry - 1} {
		clk.unix = now
		code, body = postID(t, app, execPath, org)
		expectStatus(t, http.MethodPost, execPath, code, body, http.StatusConflict)
		if got := mustGetProposal(t, app, org, queued.ID); got.Status != "queued" || got.ActivePauseUntil != pauseExpiry {
			t.Fatalf("paused execute mutated proposal at %d: %+v", now, got)
		}
	}

	clk.unix = pauseExpiry
	if got := mustGetProposal(t, app, org, queued.ID); got.ActivePauseUntil != 0 {
		t.Fatalf("pause did not auto-expire: %+v", got)
	}
	executed := decodeBody[ProposalView](t, mustPostOK(t, app, execPath, org))
	if executed.Status != "executed" || executed.ExecutedAt != pauseExpiry || executed.Eta != eta {
		t.Fatalf("executed after pause = %+v", executed)
	}
	code, body = postEmergency(emergencyFor(t, org, dao.GenesisHash, queued.ID, clk.unix+600, signers[0], signers[1]))
	expectStatus(t, http.MethodPost, "/v1/governance/emergency executed", code, body, http.StatusConflict)

	// A second proposal demonstrates fresh certificates after expiry, a
	// three-signature certificate, and that a pause never extends a timelock.
	p2 := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 300, 350, "nonce-emerg-002")
	mustVote(t, app, org, p2, signers[0], "for")
	mustVote(t, app, org, p2, signers[1], "for")
	mustVote(t, app, org, p2, signers[2], "against")
	clk.unix = p2.VotingEndsAt
	queued2 := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/"+p2.ID+"/queue", org))
	oldCert := emergencyFor(t, org, dao.GenesisHash, p2.ID, clk.unix+600, signers[0], signers[1])
	code, body = postEmergency(oldCert)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency p2", code, body, http.StatusCreated)
	clk.unix += 600
	code, body = postEmergency(oldCert)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency reused cert", code, body, http.StatusBadRequest)
	fresh := emergencyFor(t, org, dao.GenesisHash, p2.ID, clk.unix+900, signers[0], signers[1], signers[2])
	code, body = postEmergency(fresh)
	expectStatus(t, http.MethodPost, "/v1/governance/emergency fresh", code, body, http.StatusCreated)
	freshView := decodeBody[EmergencyView](t, body)
	if len(freshView.Signers) != 3 || freshView.ExpiresAt != clk.unix+900 {
		t.Fatalf("fresh emergency = %+v", freshView)
	}
	if got := mustGetProposal(t, app, org, p2.ID); got.Eta != queued2.Eta || got.ActivePauseUntil != freshView.ExpiresAt {
		t.Fatalf("fresh pause changed timelock: %+v (queued eta %d)", got, queued2.Eta)
	}
	clk.unix = queued2.Eta
	executed2 := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/"+p2.ID+"/execute", org))
	if executed2.Status != "executed" || executed2.ExecutedAt != queued2.Eta {
		t.Fatalf("executed p2 = %+v", executed2)
	}

	recs := mustRecords(t, app, org)
	if len(recs.Records) != 16 {
		t.Fatalf("records = %d, want 16", len(recs.Records))
	}
	wantKinds := []string{
		recordKindGenesis, recordKindProposal, recordKindVote, recordKindVote, recordKindVote, recordKindQueue,
		recordKindEmergency, recordKindExecute,
		recordKindProposal, recordKindVote, recordKindVote, recordKindVote, recordKindQueue,
		recordKindEmergency, recordKindEmergency, recordKindExecute,
	}
	for i, k := range wantKinds {
		if recs.Records[i].Kind != k {
			t.Fatalf("record %d kind = %s, want %s", i+1, recs.Records[i].Kind, k)
		}
	}
	replayed, err := Replay(recs.Records)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed.Params.FeeBps != 350 || len(replayed.Proposals) != 2 {
		t.Fatalf("replay = %+v", replayed)
	}
	for _, p := range replayed.Proposals {
		if p.Status != "executed" || p.ActivePauseUntil != 0 {
			t.Fatalf("replayed executed proposal = %+v", p)
		}
	}
}

func TestCrossOrgIsolation(t *testing.T) {
	app, _, clk := mountGovernance(t)
	orgA, orgB := "acme", "beta"
	signersA := threeSigners()
	signersB := []*testSigner{newTestSigner("dave"), newTestSigner("erin"), newTestSigner("frank")}

	daoA := mustGenesis(t, app, orgA, signersA)
	paramsB := Params{FeeBps: 100, RoutingWindowSecs: 120, VerifierMinScoreBps: 5_000}
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", orgB, "u-"+orgB,
		genesisWith(t, orgB, signersB, []int64{1, 1, 1}, defaultRules(), paramsB), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	daoB := decodeBody[DAOView](t, body)
	if daoA.GenesisHash == daoB.GenesisHash {
		t.Fatal("two orgs share a genesis hash")
	}

	code, body = call(t, app, http.MethodGet, "/v1/governance/dao", "gamma", "u-gamma", nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/dao", code, body, http.StatusNotFound)

	pA := mustProposal(t, app, orgA, daoA, signersA[0], ParamFeeBps, 250, 300, "nonce-org-a-0001")
	pB := mustProposal(t, app, orgB, daoB, signersB[0], ParamFeeBps, 100, 150, "nonce-org-b-0001")
	if pA.ID != "p-1" || pB.ID != "p-1" {
		t.Fatalf("proposal ids = %s, %s", pA.ID, pB.ID)
	}
	gotA := mustGetProposal(t, app, orgA, "p-1")
	gotB := mustGetProposal(t, app, orgB, "p-1")
	if gotA.DAOGenesisHash != daoA.GenesisHash || gotA.PrevValue != 250 || gotA.NewValue != 300 {
		t.Fatalf("org A proposal = %+v", gotA)
	}
	if gotB.DAOGenesisHash != daoB.GenesisHash || gotB.PrevValue != 100 || gotB.NewValue != 150 {
		t.Fatalf("org B proposal = %+v", gotB)
	}

	crossVote := voteFor(t, orgA, pA, signersA[0], "for")
	code, body = call(t, app, http.MethodPost, "/v1/governance/proposals/p-1/votes", orgB, "u-"+orgB, crossVote, nil)
	expectStatus(t, http.MethodPost, "/votes cross-org", code, body, http.StatusForbidden)

	mustVote(t, app, orgA, pA, signersA[0], "for")
	mustVote(t, app, orgA, pA, signersA[1], "for")
	mustVote(t, app, orgA, pA, signersA[2], "against")
	clk.unix = pA.VotingEndsAt
	mustPostOK(t, app, "/v1/governance/proposals/p-1/queue", orgA)
	clk.unix += defaultRules().TimelockSecs
	execA := decodeBody[ProposalView](t, mustPostOK(t, app, "/v1/governance/proposals/p-1/execute", orgA))
	if execA.Status != "executed" {
		t.Fatalf("org A p-1 = %+v", execA)
	}

	code, body = call(t, app, http.MethodGet, "/v1/governance/params", orgB, "u-"+orgB, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/params", code, body, http.StatusOK)
	if got := decodeBody[ParamsView](t, body); got.Params != paramsB {
		t.Fatalf("org B params changed: %+v", got)
	}
	if got := mustGetProposal(t, app, orgB, "p-1"); got.Status != "open" || got.QueuedAt != 0 || got.ExecutedAt != 0 {
		t.Fatalf("org B proposal changed: %+v", got)
	}

	recsA := mustRecords(t, app, orgA)
	recsB := mustRecords(t, app, orgB)
	if len(recsA.Records) != 7 || len(recsB.Records) != 2 {
		t.Fatalf("record counts A=%d B=%d", len(recsA.Records), len(recsB.Records))
	}
	repA, err := Replay(recsA.Records)
	if err != nil {
		t.Fatalf("Replay A: %v", err)
	}
	repB, err := Replay(recsB.Records)
	if err != nil {
		t.Fatalf("Replay B: %v", err)
	}
	if repA.Org != orgA || repA.Params.FeeBps != 300 || repB.Org != orgB || repB.Params != paramsB {
		t.Fatalf("replay A=%+v B=%+v", repA, repB)
	}
	if repA.GenesisHash != daoA.GenesisHash || repB.GenesisHash != daoB.GenesisHash {
		t.Fatalf("replay genesis hashes A=%s B=%s", repA.GenesisHash, repB.GenesisHash)
	}
}

func TestStoreContractAndConcurrency(t *testing.T) {
	if _, err := openGovernanceStore(""); err == nil {
		t.Fatal("openGovernanceStore accepted an empty dir")
	}
	st, err := openGovernanceStore(t.TempDir())
	if err != nil {
		t.Fatalf("openGovernanceStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()

	if _, err := st.Get(ctx, "missing"); !errors.Is(err, errNoDAO) {
		t.Fatalf("Get missing err = %v, want errNoDAO", err)
	}
	if err := st.Update(ctx, "missing", func(*state) error { return nil }); !errors.Is(err, errNoDAO) {
		t.Fatalf("Update missing err = %v, want errNoDAO", err)
	}
	bad := &state{Org: "other"}
	if err := st.Create(ctx, "o", bad); err == nil {
		t.Fatal("Create accepted a state for another org")
	}

	initial := &state{
		Org: "o", GenesisHash: "g", Rules: defaultRules(),
		Members: membersOf(threeSigners()...), Params: defaultParams(),
		CreatedAt: 1, UpdatedAt: 1,
	}
	if err := st.Create(ctx, "o", initial); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := st.Create(ctx, "o", initial); !errors.Is(err, errAlreadyExists) {
		t.Fatalf("duplicate Create err = %v, want errAlreadyExists", err)
	}
	if err := st.Update(ctx, "o", func(s *state) error {
		return appendRecord(s, recordKindQueue, 10, queuePayload{Org: "o", DAO: "g", ProposalID: "p-1"})
	}); err != nil {
		t.Fatalf("Update append: %v", err)
	}
	err = st.Update(ctx, "o", func(s *state) error {
		return conflict("refused mutation")
	})
	var de *domainError
	if !errors.As(err, &de) || de.status != http.StatusConflict {
		t.Fatalf("Update refusal err = %v, want 409 domainError", err)
	}
	afterRefusal, err := st.Get(ctx, "o")
	if err != nil {
		t.Fatalf("Get after refusal: %v", err)
	}
	if len(afterRefusal.Records) != 1 || afterRefusal.UpdatedAt != 10 {
		t.Fatalf("refused update mutated state: %+v", afterRefusal)
	}

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- st.Update(ctx, "o", func(s *state) error {
				return appendRecord(s, recordKindQueue, 20, queuePayload{Org: "o", DAO: "g", ProposalID: fmt.Sprintf("p-%d", i+1)})
			})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Update: %v", err)
		}
	}
	final, err := st.Get(ctx, "o")
	if err != nil {
		t.Fatalf("Get final: %v", err)
	}
	if len(final.Records) != 1+workers || final.UpdatedAt != 20 {
		t.Fatalf("final state records=%d updated=%d", len(final.Records), final.UpdatedAt)
	}
	prev := zeroHash
	for i, r := range final.Records {
		if r.Seq != int64(i+1) || r.PrevHash != prev {
			t.Fatalf("chain broken at %d: %+v (prev %s)", i, r, prev)
		}
		prev = r.Hash
	}
	var version int64
	if err := st.db.QueryRowContext(ctx, `SELECT version FROM governance_state WHERE org=$1`, "o").Scan(&version); err != nil {
		t.Fatalf("read version: %v", err)
	}
	if version != 1+1+workers {
		t.Fatalf("version = %d, want %d", version, 1+1+workers)
	}

	other := &state{Org: "o2", GenesisHash: "g2", CreatedAt: 2, UpdatedAt: 2}
	if err := st.Create(ctx, "o2", other); err != nil {
		t.Fatalf("Create o2: %v", err)
	}
	o2, err := st.Get(ctx, "o2")
	if err != nil || o2.Org != "o2" || len(o2.Records) != 0 {
		t.Fatalf("Get o2 = (%+v,%v)", o2, err)
	}
}
