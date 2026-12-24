package governance

import (
	"fmt"
)

// Canonical signed intents and record payloads. Field order is fixed and no map
// is involved, so json.Marshal is deterministic for these types.
type genesisBody struct {
	Org           string   `json:"org"`
	Rules         Rules    `json:"rules"`
	Members       []Member `json:"members"`
	InitialParams Params   `json:"initialParams"`
}

type genesisPayload struct {
	Body       genesisBody `json:"body"`
	Signatures []Signature `json:"signatures"`
}

type proposalIntent struct {
	Org       string `json:"org"`
	DAO       string `json:"dao"`
	Kind      string `json:"kind"`
	Param     string `json:"param"`
	PrevValue int64  `json:"prevValue"`
	NewValue  int64  `json:"newValue"`
	Proposer  string `json:"proposer"`
	Nonce     string `json:"nonce"`
}

type proposalBinding struct {
	ProposalID string         `json:"proposalId"`
	Intent     proposalIntent `json:"intent"`
}

type proposalPayload struct {
	ProposalID string         `json:"proposalId"`
	Intent     proposalIntent `json:"intent"`
	Digest     string         `json:"digest"`
	Signature  string         `json:"signature"`
}

type voteIntent struct {
	Org            string `json:"org"`
	DAO            string `json:"dao"`
	ProposalID     string `json:"proposalId"`
	ProposalDigest string `json:"proposalDigest"`
	Voter          string `json:"voter"`
	Choice         string `json:"choice"`
}

type votePayload struct {
	Intent    voteIntent `json:"intent"`
	Signature string     `json:"signature"`
}

type queuePayload struct {
	Org        string `json:"org"`
	DAO        string `json:"dao"`
	ProposalID string `json:"proposalId"`
}

type executePayload struct {
	Org        string `json:"org"`
	DAO        string `json:"dao"`
	ProposalID string `json:"proposalId"`
}

type emergencyIntent struct {
	Org        string `json:"org"`
	DAO        string `json:"dao"`
	ProposalID string `json:"proposalId"`
	Scope      string `json:"scope"`
	ExpiresAt  int64  `json:"expiresAt"`
}

type emergencyPayload struct {
	Intent     emergencyIntent `json:"intent"`
	Signatures []Signature     `json:"signatures"`
}

func genesisDigest(b genesisBody) ([32]byte, error) {
	return digestOf(domainGenesis, b)
}

func proposalDigest(id string, intent proposalIntent) (string, error) {
	d, err := digestOf(domainProposalBinding, proposalBinding{ProposalID: id, Intent: intent})
	if err != nil {
		return "", err
	}
	return hexOf(d), nil
}

func validTime(at int64) error {
	if at < 0 {
		return badRequest("timestamp must be non-negative")
	}
	return nil
}

// applyGenesis validates and installs a founding document into an empty state.
func applyGenesis(st *state, at int64, p genesisPayload) error {
	if err := validTime(at); err != nil {
		return err
	}
	if st.GenesisHash != "" {
		return conflict("genesis is already recorded")
	}
	b := p.Body
	if b.Org == "" || len(b.Org) > maxOrgLen {
		return badRequest("genesis org must be 1..%d bytes", maxOrgLen)
	}
	if st.Org != "" && st.Org != b.Org {
		return conflict("genesis org does not match the request org")
	}
	if err := validateMembers(b.Members); err != nil {
		return err
	}
	if err := validateRules(b.Rules, len(b.Members)); err != nil {
		return err
	}
	if err := validateParams(b.InitialParams); err != nil {
		return err
	}
	digest, err := genesisDigest(b)
	if err != nil {
		return err
	}
	if err := verifyAllSignatures(b.Members, digest, p.Signatures); err != nil {
		return err
	}
	members := make([]Member, len(b.Members))
	copy(members, b.Members)
	st.Org = b.Org
	st.GenesisHash = hexOf(digest)
	st.Rules = b.Rules
	st.Members = members
	st.Params = b.InitialParams
	st.CreatedAt = at
	st.UpdatedAt = at
	return nil
}

// applyProposal validates a signed proposal intent and appends the proposal.
func applyProposal(st *state, at int64, p proposalPayload) (*proposal, error) {
	if err := validTime(at); err != nil {
		return nil, err
	}
	if st.GenesisHash == "" {
		return nil, conflict("no DAO exists for this org; genesis is required")
	}
	in := p.Intent
	if in.Org != st.Org || in.DAO != st.GenesisHash {
		return nil, forbid("proposal intent is bound to a different org or DAO")
	}
	if in.Kind != kindParam {
		return nil, badRequest("unsupported proposal kind %q: only %q changes are allowed", in.Kind, kindParam)
	}
	if err := validateParamValue(in.Param, in.NewValue); err != nil {
		return nil, err
	}
	current, ok := paramValue(st.Params, in.Param)
	if !ok {
		return nil, badRequest("parameter %q is not in the noncritical allowlist", in.Param)
	}
	if in.PrevValue != current {
		return nil, conflict("proposal prevValue %d does not match current %s value %d", in.PrevValue, in.Param, current)
	}
	if in.NewValue == in.PrevValue {
		return nil, badRequest("proposal must change the parameter value")
	}
	if !memberIDRE.MatchString(in.Proposer) {
		return nil, badRequest("proposer is not a valid member id")
	}
	if !nonceRE.MatchString(in.Nonce) {
		return nil, badRequest("nonce must match ^[A-Za-z0-9][A-Za-z0-9._:-]{7,63}$")
	}
	if !proposalIDRE.MatchString(p.ProposalID) {
		return nil, badRequest("invalid proposal id")
	}
	expectedID := fmt.Sprintf("p-%d", len(st.Proposals)+1)
	if p.ProposalID != expectedID {
		return nil, conflict("proposal id must be %s", expectedID)
	}
	if len(st.Proposals) >= maxProposals {
		return nil, conflict("proposal limit (%d) reached", maxProposals)
	}
	if nonceUsed(st, in.Proposer, in.Nonce) {
		return nil, conflict("proposer nonce has already been used")
	}
	digest, err := digestOf(domainProposal, in)
	if err != nil {
		return nil, err
	}
	if err := verifyMemberSignature(st.Members, in.Proposer, digest, p.Signature); err != nil {
		return nil, err
	}
	bindingDigest, err := proposalDigest(p.ProposalID, in)
	if err != nil {
		return nil, err
	}
	if p.Digest != bindingDigest {
		return nil, badRequest("proposal digest mismatch")
	}
	votingEndsAt, err := addSeconds(at, st.Rules.VotingPeriodSecs)
	if err != nil {
		return nil, conflict("cannot compute voting deadline")
	}
	np := &proposal{
		ID:           p.ProposalID,
		Kind:         in.Kind,
		Param:        in.Param,
		PrevValue:    in.PrevValue,
		NewValue:     in.NewValue,
		DAO:          in.DAO,
		Digest:       bindingDigest,
		Proposer:     in.Proposer,
		Nonce:        in.Nonce,
		CreatedAt:    at,
		VotingEndsAt: votingEndsAt,
		Status:       proposalStatusOpen,
	}
	st.Proposals = append(st.Proposals, np)
	return np, nil
}

// applyVote validates a signed member vote and records it once.
func applyVote(st *state, at int64, p votePayload) error {
	if err := validTime(at); err != nil {
		return err
	}
	if st.GenesisHash == "" {
		return conflict("no DAO exists for this org")
	}
	in := p.Intent
	if in.Org != st.Org || in.DAO != st.GenesisHash {
		return forbid("vote intent is bound to a different org or DAO")
	}
	if !proposalIDRE.MatchString(in.ProposalID) {
		return badRequest("invalid proposal id")
	}
	if in.Choice != "for" && in.Choice != "against" && in.Choice != "abstain" {
		return badRequest("choice must be for, against or abstain")
	}
	pr, ok := findProposal(st, in.ProposalID)
	if !ok {
		return missing("proposal %q not found", in.ProposalID)
	}
	if pr.Status != proposalStatusOpen {
		return conflict("proposal %s is not open for voting", pr.ID)
	}
	if at < pr.CreatedAt {
		return conflict("voting has not started")
	}
	if at >= pr.VotingEndsAt {
		return conflict("voting period for %s has ended", pr.ID)
	}
	if in.ProposalDigest != pr.Digest {
		return conflict("vote is bound to a different proposal digest")
	}
	if hasVoted(pr, in.Voter) {
		return conflict("member %q has already voted on %s", in.Voter, pr.ID)
	}
	digest, err := digestOf(domainVote, in)
	if err != nil {
		return err
	}
	if err := verifyMemberSignature(st.Members, in.Voter, digest, p.Signature); err != nil {
		return err
	}
	m, _ := findMember(st.Members, in.Voter)
	pr.Votes = append(pr.Votes, vote{Voter: in.Voter, Choice: in.Choice, Weight: m.Weight, CastAt: at})
	return nil
}

// applyQueue locks in a passed proposal and starts its timelock.
func applyQueue(st *state, at int64, p queuePayload) error {
	if err := validTime(at); err != nil {
		return err
	}
	if st.GenesisHash == "" {
		return conflict("no DAO exists for this org")
	}
	if p.Org != st.Org || p.DAO != st.GenesisHash {
		return forbid("queue intent is bound to a different org or DAO")
	}
	if !proposalIDRE.MatchString(p.ProposalID) {
		return badRequest("invalid proposal id")
	}
	pr, ok := findProposal(st, p.ProposalID)
	if !ok {
		return missing("proposal %q not found", p.ProposalID)
	}
	if pr.Status != proposalStatusOpen {
		return conflict("proposal %s is not open (status %s)", pr.ID, pr.Status)
	}
	if at < pr.VotingEndsAt {
		return conflict("voting period for %s has not ended", pr.ID)
	}
	o := outcomeOf(pr, st.Rules, st.Members)
	if !o.QuorumReached {
		return conflict("proposal %s did not reach quorum", pr.ID)
	}
	if !o.ThresholdReached {
		return conflict("proposal %s did not reach the approval threshold", pr.ID)
	}
	current, ok := paramValue(st.Params, pr.Param)
	if !ok {
		return conflict("proposal parameter %q is no longer allowlisted", pr.Param)
	}
	if current != pr.PrevValue {
		return conflict("proposal %s is stale: %s is %d, not prevValue %d", pr.ID, pr.Param, current, pr.PrevValue)
	}
	if err := validateParamValue(pr.Param, pr.NewValue); err != nil {
		return err
	}
	eta, err := addSeconds(at, st.Rules.TimelockSecs)
	if err != nil {
		return conflict("cannot compute execution time")
	}
	pr.Status = proposalStatusQueued
	pr.QueuedAt = at
	pr.Eta = eta
	return nil
}

// applyExecute executes a queued proposal after its timelock when still valid.
func applyExecute(st *state, at int64, p executePayload) error {
	if err := validTime(at); err != nil {
		return err
	}
	if st.GenesisHash == "" {
		return conflict("no DAO exists for this org")
	}
	if p.Org != st.Org || p.DAO != st.GenesisHash {
		return forbid("execute intent is bound to a different org or DAO")
	}
	if !proposalIDRE.MatchString(p.ProposalID) {
		return badRequest("invalid proposal id")
	}
	pr, ok := findProposal(st, p.ProposalID)
	if !ok {
		return missing("proposal %q not found", p.ProposalID)
	}
	if pr.Status == proposalStatusExecuted {
		return conflict("proposal %s has already executed", pr.ID)
	}
	if pr.Status != proposalStatusQueued {
		return conflict("proposal %s is not queued (status %s)", pr.ID, pr.Status)
	}
	if at < pr.Eta {
		return conflict("timelock for %s has not elapsed", pr.ID)
	}
	o := outcomeOf(pr, st.Rules, st.Members)
	if !o.Passed {
		return conflict("proposal %s no longer passes quorum and threshold", pr.ID)
	}
	current, ok := paramValue(st.Params, pr.Param)
	if !ok {
		return conflict("proposal parameter %q is no longer allowlisted", pr.Param)
	}
	if current != pr.PrevValue {
		return conflict("proposal %s is stale: %s is %d, not prevValue %d", pr.ID, pr.Param, current, pr.PrevValue)
	}
	if err := validateParamValue(pr.Param, pr.NewValue); err != nil {
		return err
	}
	if until := activePauseUntil(st, pr.ID, at); until > 0 {
		return conflict("execution of %s is paused until %d", pr.ID, until)
	}
	if !setParam(&st.Params, pr.Param, pr.NewValue) {
		return conflict("parameter %q is no longer allowlisted", pr.Param)
	}
	pr.Status = proposalStatusExecuted
	pr.ExecutedAt = at
	return nil
}

// applyEmergency validates a threshold-signed bounded pause certificate.
func applyEmergency(st *state, at int64, p emergencyPayload) error {
	if err := validTime(at); err != nil {
		return err
	}
	if st.GenesisHash == "" {
		return conflict("no DAO exists for this org")
	}
	in := p.Intent
	if in.Org != st.Org || in.DAO != st.GenesisHash {
		return forbid("emergency intent is bound to a different org or DAO")
	}
	if in.Scope != scopePauseExecution {
		return badRequest("emergency scope must be %q", scopePauseExecution)
	}
	if !proposalIDRE.MatchString(in.ProposalID) {
		return badRequest("invalid proposal id")
	}
	pr, ok := findProposal(st, in.ProposalID)
	if !ok {
		return missing("proposal %q not found", in.ProposalID)
	}
	if pr.Status == proposalStatusExecuted {
		return conflict("executed proposal %s cannot be paused", pr.ID)
	}
	if in.ExpiresAt <= at {
		return badRequest("emergency expiry must be after the current time")
	}
	if in.ExpiresAt-at > st.Rules.EmergencyMaxSecs {
		return badRequest("emergency pause exceeds EmergencyMaxSecs (%d)", st.Rules.EmergencyMaxSecs)
	}
	for _, ps := range st.Pauses {
		if ps.ProposalID == pr.ID && ps.ExpiresAt > at {
			return conflict("proposal %s already has an active emergency pause until %d", pr.ID, ps.ExpiresAt)
		}
	}
	digest, err := digestOf(domainEmergency, in)
	if err != nil {
		return err
	}
	signers, err := verifyThresholdSignatures(st.Members, digest, p.Signatures, st.Rules.EmergencyThreshold)
	if err != nil {
		return err
	}
	st.Pauses = append(st.Pauses, pause{
		ProposalID: pr.ID,
		ExpiresAt:  in.ExpiresAt,
		CreatedAt:  at,
		Signers:    signers,
	})
	return nil
}
