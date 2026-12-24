package governance

import (
	"crypto/ed25519"
	"testing"
)

type benchFixture struct {
	records    []RecordView
	pub        ed25519.PublicKey
	voteDigest [32]byte
	voteSig    string
}

// newBenchFixture builds one genuine executed chain through the same apply and
// append functions the surface uses. No synthetic rows: every benchmark input
// has already passed the production validation path.
func newBenchFixture(b *testing.B) benchFixture {
	b.Helper()
	signers := threeSigners()
	org := "bench-org"
	members := membersOf(signers...)
	body := genesisBody{
		Org: org, Rules: defaultRules(), Members: members, InitialParams: defaultParams(),
	}
	digest, err := genesisDigest(body)
	if err != nil {
		b.Fatalf("genesisDigest: %v", err)
	}
	sigs := make([]Signature, len(signers))
	for i, s := range signers {
		sigs[i] = Signature{Signer: s.id, Value: signBytes(s.priv, digest)}
	}
	genPayload := genesisPayload{Body: body, Signatures: sigs}
	at := testGenesisTime
	st := &state{}
	if err := applyGenesis(st, at, genPayload); err != nil {
		b.Fatalf("applyGenesis: %v", err)
	}
	if err := appendRecord(st, recordKindGenesis, at, genPayload); err != nil {
		b.Fatalf("appendRecord genesis: %v", err)
	}

	const proposalID = "p-1"
	intent := proposalIntent{
		Org: org, DAO: st.GenesisHash, Kind: kindParam, Param: ParamFeeBps,
		PrevValue: 250, NewValue: 300, Proposer: signers[0].id, Nonce: "nonce-bench-001",
	}
	proposerDigest, err := digestOf(domainProposal, intent)
	if err != nil {
		b.Fatalf("digestOf proposal: %v", err)
	}
	binding, err := proposalDigest(proposalID, intent)
	if err != nil {
		b.Fatalf("proposalDigest: %v", err)
	}
	proposalPayload := proposalPayload{
		ProposalID: proposalID, Intent: intent, Digest: binding,
		Signature: signBytes(signers[0].priv, proposerDigest),
	}
	if _, err := applyProposal(st, at, proposalPayload); err != nil {
		b.Fatalf("applyProposal: %v", err)
	}
	if err := appendRecord(st, recordKindProposal, at, proposalPayload); err != nil {
		b.Fatalf("appendRecord proposal: %v", err)
	}

	votes := []struct {
		signer *testSigner
		choice string
	}{
		{signers[0], "for"},
		{signers[1], "for"},
		{signers[2], "against"},
	}
	var fixture benchFixture
	for _, v := range votes {
		vi := voteIntent{
			Org: org, DAO: st.GenesisHash, ProposalID: proposalID, ProposalDigest: binding,
			Voter: v.signer.id, Choice: v.choice,
		}
		vd, err := digestOf(domainVote, vi)
		if err != nil {
			b.Fatalf("digestOf vote: %v", err)
		}
		sig := signBytes(v.signer.priv, vd)
		vp := votePayload{Intent: vi, Signature: sig}
		if err := applyVote(st, at, vp); err != nil {
			b.Fatalf("applyVote: %v", err)
		}
		if err := appendRecord(st, recordKindVote, at, vp); err != nil {
			b.Fatalf("appendRecord vote: %v", err)
		}
		if v.signer == signers[0] {
			fixture.voteDigest = vd
			fixture.voteSig = sig
		}
	}
	pub, err := decodePublicKey(signers[0].pub)
	if err != nil {
		b.Fatalf("decodePublicKey: %v", err)
	}
	fixture.pub = pub

	at = st.Proposals[0].VotingEndsAt
	queue := queuePayload{Org: org, DAO: st.GenesisHash, ProposalID: proposalID}
	if err := applyQueue(st, at, queue); err != nil {
		b.Fatalf("applyQueue: %v", err)
	}
	if err := appendRecord(st, recordKindQueue, at, queue); err != nil {
		b.Fatalf("appendRecord queue: %v", err)
	}
	at = st.Proposals[0].Eta
	execute := executePayload{Org: org, DAO: st.GenesisHash, ProposalID: proposalID}
	if err := applyExecute(st, at, execute); err != nil {
		b.Fatalf("applyExecute: %v", err)
	}
	if err := appendRecord(st, recordKindExecute, at, execute); err != nil {
		b.Fatalf("appendRecord execute: %v", err)
	}

	views := recordViewsOf(st)
	if len(views.Records) != 7 {
		b.Fatalf("benchmark chain records = %d, want 7", len(views.Records))
	}
	if res, err := Replay(views.Records); err != nil || !res.Valid {
		b.Fatalf("benchmark chain does not replay: (%+v,%v)", res, err)
	}
	fixture.records = views.Records
	return fixture
}

func BenchmarkReplayChain(b *testing.B) {
	fx := newBenchFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := Replay(fx.records)
		if err != nil || !res.Valid || res.Params.FeeBps != 300 {
			b.Fatalf("Replay = (%+v,%v)", res, err)
		}
	}
}

func BenchmarkVerifyMemberSignature(b *testing.B) {
	fx := newBenchFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := verifyDigest(fx.pub, fx.voteDigest, fx.voteSig); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendRecord(b *testing.B) {
	payload := queuePayload{Org: "bench-org", DAO: "dao-hash", ProposalID: "p-1"}
	st := &state{Org: "bench-org"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st.Records = st.Records[:0]
		st.UpdatedAt = 0
		if err := appendRecord(st, recordKindQueue, testGenesisTime, payload); err != nil {
			b.Fatal(err)
		}
	}
}
