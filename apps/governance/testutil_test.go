package governance

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hanzo.ai/cloud/sdk"
	_ "hanzo.ai/cloud/sdk/kit/master"
	luxlog "lux.network/log"
	"zap-proto.io/zip"
)

type testClock struct{ unix int64 }

func (c *testClock) Now() int64 { return c.unix }

type testSigner struct {
	id   string
	priv ed25519.PrivateKey
	pub  string
}

func newTestSigner(id string) *testSigner {
	seed := sha256.Sum256([]byte("hanzo-governance-test:" + id))
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub := priv.Public().(ed25519.PublicKey)
	return &testSigner{
		id:   id,
		priv: priv,
		pub:  base64.StdEncoding.EncodeToString(pub),
	}
}

func threeSigners() []*testSigner {
	return []*testSigner{newTestSigner("alice"), newTestSigner("bob"), newTestSigner("carol")}
}

func membersOf(signers ...*testSigner) []Member {
	out := make([]Member, len(signers))
	for i, s := range signers {
		out[i] = Member{ID: s.id, PublicKey: s.pub, Weight: 1}
	}
	return out
}

func defaultRules() Rules {
	return Rules{
		QuorumBps:          6000,
		ThresholdBps:       6000,
		VotingPeriodSecs:   3600,
		TimelockSecs:       7200,
		EmergencyThreshold: 2,
		EmergencyMaxSecs:   1800,
	}
}

func defaultParams() Params {
	return Params{FeeBps: 250, RoutingWindowSecs: 300, VerifierMinScoreBps: 7000}
}

const testGenesisTime = int64(1_800_000_000)

func mountGovernance(t *testing.T) (*zip.App, *service, *testClock) {
	t.Helper()
	return mountGovernanceAt(t, t.TempDir())
}

func mountGovernanceAt(t *testing.T, dir string) (*zip.App, *service, *testClock) {
	t.Helper()
	st, err := openGovernanceStore(dir)
	if err != nil {
		t.Fatalf("openGovernanceStore: %v", err)
	}
	clk := &testClock{unix: testGenesisTime}
	s := &service{store: st, log: luxlog.New("test"), now: func() int64 { return clk.unix }}
	app := zip.New(zip.Config{Logger: luxlog.New("test")})
	app.Use(cloud.Bridge())
	routes(app, s)
	t.Cleanup(func() { _ = st.Close() })
	return app, s, clk
}

func signBytes(priv ed25519.PrivateKey, digest [32]byte) string {
	return base64.StdEncoding.EncodeToString(ed25519.Sign(priv, digest[:]))
}

func genesisWith(t *testing.T, org string, signers []*testSigner, weights []int64, rules Rules, params Params) GenesisIn {
	t.Helper()
	if len(weights) != len(signers) {
		t.Fatalf("weights length %d != signers %d", len(weights), len(signers))
	}
	members := membersOf(signers...)
	for i := range members {
		members[i].Weight = weights[i]
	}
	return signGenesis(t, org, members, signers, rules, params)
}

func signGenesis(t *testing.T, org string, members []Member, signers []*testSigner, rules Rules, params Params) GenesisIn {
	t.Helper()
	body := genesisBody{Org: org, Rules: rules, Members: members, InitialParams: params}
	d, err := genesisDigest(body)
	if err != nil {
		t.Fatalf("genesisDigest: %v", err)
	}
	sigs := make([]Signature, len(signers))
	for i, s := range signers {
		sigs[i] = Signature{Signer: s.id, Value: signBytes(s.priv, d)}
	}
	return GenesisIn{Rules: rules, Members: members, InitialParams: params, Signatures: sigs}
}

func genesisFor(t *testing.T, org string, signers []*testSigner, rules Rules, params Params) GenesisIn {
	t.Helper()
	return signGenesis(t, org, membersOf(signers...), signers, rules, params)
}

func proposalFor(t *testing.T, org, dao string, signer *testSigner, kind, param string, prev, newValue int64, nonce string) ProposalIn {
	t.Helper()
	intent := proposalIntent{
		Org: org, DAO: dao, Kind: kind, Param: param,
		PrevValue: prev, NewValue: newValue, Proposer: signer.id, Nonce: nonce,
	}
	d, err := digestOf(domainProposal, intent)
	if err != nil {
		t.Fatalf("digestOf proposal: %v", err)
	}
	return ProposalIn{
		Kind: kind, Param: param, PrevValue: prev, NewValue: newValue,
		Nonce: nonce, Proposer: signer.id, Signature: signBytes(signer.priv, d),
	}
}

func voteFor(t *testing.T, org string, p ProposalView, signer *testSigner, choice string) VoteIn {
	t.Helper()
	intent := voteIntent{
		Org: org, DAO: p.DAOGenesisHash, ProposalID: p.ID,
		ProposalDigest: p.Digest, Voter: signer.id, Choice: choice,
	}
	d, err := digestOf(domainVote, intent)
	if err != nil {
		t.Fatalf("digestOf vote: %v", err)
	}
	return VoteIn{Choice: choice, Voter: signer.id, Signature: signBytes(signer.priv, d)}
}

func emergencyForIntent(t *testing.T, intent emergencyIntent, signers ...*testSigner) EmergencyIn {
	t.Helper()
	d, err := digestOf(domainEmergency, intent)
	if err != nil {
		t.Fatalf("digestOf emergency: %v", err)
	}
	sigs := make([]Signature, len(signers))
	for i, s := range signers {
		sigs[i] = Signature{Signer: s.id, Value: signBytes(s.priv, d)}
	}
	return EmergencyIn{ProposalID: intent.ProposalID, ExpiresAt: intent.ExpiresAt, Signatures: sigs}
}

func emergencyFor(t *testing.T, org, dao, proposalID string, expiresAt int64, signers ...*testSigner) EmergencyIn {
	t.Helper()
	return emergencyForIntent(t, emergencyIntent{
		Org: org, DAO: dao, ProposalID: proposalID, Scope: scopePauseExecution, ExpiresAt: expiresAt,
	}, signers...)
}

func call(t *testing.T, app *zip.App, method, path, org, user string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if org != "" {
		req.Header.Set("X-Org-Id", org)
	}
	if user != "" {
		req.Header.Set("X-User-Id", user)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, zip.TestConfig{Timeout: 30 * time.Second, FailOnTimeout: true})
	if err != nil {
		t.Fatalf("Test %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, path, err)
	}
	return resp.StatusCode, b
}

func expectStatus(t *testing.T, method, path string, got int, body []byte, want ...int) {
	t.Helper()
	for _, w := range want {
		if got == w {
			return
		}
	}
	t.Fatalf("%s %s status = %d, want %v; body: %s", method, path, got, want, string(body))
}

func decodeBody[T any](t *testing.T, body []byte) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("decode response: %v; body: %s", err, string(body))
	}
	return v
}

func mustGenesis(t *testing.T, app *zip.App, org string, signers []*testSigner) DAOView {
	t.Helper()
	code, body := call(t, app, http.MethodPost, "/v1/governance/genesis", org, "u-"+org,
		genesisFor(t, org, signers, defaultRules(), defaultParams()), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/genesis", code, body, http.StatusCreated)
	return decodeBody[DAOView](t, body)
}

func mustProposal(t *testing.T, app *zip.App, org string, dao DAOView, signer *testSigner, param string, prev, newValue int64, nonce string) ProposalView {
	t.Helper()
	code, body := call(t, app, http.MethodPost, "/v1/governance/proposals", org, "u-"+org,
		proposalFor(t, org, dao.GenesisHash, signer, kindParam, param, prev, newValue, nonce), nil)
	expectStatus(t, http.MethodPost, "/v1/governance/proposals", code, body, http.StatusCreated)
	return decodeBody[ProposalView](t, body)
}

func mustVote(t *testing.T, app *zip.App, org string, p ProposalView, signer *testSigner, choice string) ProposalView {
	t.Helper()
	path := "/v1/governance/proposals/" + p.ID + "/votes"
	code, body := call(t, app, http.MethodPost, path, org, "u-"+org, voteFor(t, org, p, signer, choice), nil)
	expectStatus(t, http.MethodPost, path, code, body, http.StatusCreated)
	return decodeBody[ProposalView](t, body)
}

func mustGetProposal(t *testing.T, app *zip.App, org, id string) ProposalView {
	t.Helper()
	path := "/v1/governance/proposals/" + id
	code, body := call(t, app, http.MethodGet, path, org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, path, code, body, http.StatusOK)
	return decodeBody[ProposalView](t, body)
}

func mustRecords(t *testing.T, app *zip.App, org string) RecordsView {
	t.Helper()
	code, body := call(t, app, http.MethodGet, "/v1/governance/records", org, "u-"+org, nil, nil)
	expectStatus(t, http.MethodGet, "/v1/governance/records", code, body, http.StatusOK)
	return decodeBody[RecordsView](t, body)
}

func postID(t *testing.T, app *zip.App, path, org string) (int, []byte) {
	t.Helper()
	return call(t, app, http.MethodPost, path, org, "u-"+org, struct{}{}, nil)
}

func mustPostOK(t *testing.T, app *zip.App, path, org string) []byte {
	t.Helper()
	code, body := postID(t, app, path, org)
	expectStatus(t, http.MethodPost, path, code, body, http.StatusOK)
	return body
}

// passedProposal drives a fresh proposal through genesis, votes, end of voting
// and queueing, returning the queued proposal and the clock.
func queuedProposal(t *testing.T, app *zip.App, clk *testClock, org string, dao DAOView, signers []*testSigner, nonce string) ProposalView {
	t.Helper()
	p := mustProposal(t, app, org, dao, signers[0], ParamFeeBps, 250, 300, nonce)
	mustVote(t, app, org, p, signers[0], "for")
	mustVote(t, app, org, p, signers[1], "for")
	mustVote(t, app, org, p, signers[2], "against")
	clk.unix = p.VotingEndsAt
	path := "/v1/governance/proposals/" + p.ID + "/queue"
	code, body := postID(t, app, path, org)
	expectStatus(t, http.MethodPost, path, code, body, http.StatusOK)
	return decodeBody[ProposalView](t, body)
}
