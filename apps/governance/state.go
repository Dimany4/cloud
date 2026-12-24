package governance

import (
	"encoding/json"
	"sort"
)

// state is the durable per-org governance document. The whole document is
// stored under the org primary key and mutated through one transaction with an
// optimistic version check, so cross-org reads and writes are impossible and
// concurrent mutations serialize cleanly.
type state struct {
	Org         string      `json:"org"`
	GenesisHash string      `json:"genesisHash"`
	Rules       Rules       `json:"rules"`
	Members     []Member    `json:"members"`
	Params      Params      `json:"params"`
	CreatedAt   int64       `json:"createdAt"`
	UpdatedAt   int64       `json:"updatedAt"`
	Proposals   []*proposal `json:"proposals,omitempty"`
	Pauses      []pause     `json:"pauses,omitempty"`
	Records     []record    `json:"records,omitempty"`
}

type proposal struct {
	ID           string `json:"id"`
	Kind         string `json:"kind"`
	Param        string `json:"param"`
	PrevValue    int64  `json:"prevValue"`
	NewValue     int64  `json:"newValue"`
	DAO          string `json:"dao"`
	Digest       string `json:"digest"`
	Proposer     string `json:"proposer"`
	Nonce        string `json:"nonce"`
	CreatedAt    int64  `json:"createdAt"`
	VotingEndsAt int64  `json:"votingEndsAt"`
	QueuedAt     int64  `json:"queuedAt,omitempty"`
	Eta          int64  `json:"eta,omitempty"`
	ExecutedAt   int64  `json:"executedAt,omitempty"`
	Status       string `json:"status"`
	Votes        []vote `json:"votes,omitempty"`
}

type vote struct {
	Voter  string `json:"voter"`
	Choice string `json:"choice"`
	Weight int64  `json:"weight"`
	CastAt int64  `json:"castAt"`
}

type pause struct {
	ProposalID string   `json:"proposalId"`
	ExpiresAt  int64    `json:"expiresAt"`
	CreatedAt  int64    `json:"createdAt"`
	Signers    []string `json:"signers"`
}

// record stores Payload as JSON text so the exact canonical bytes survive an
// outer state encode/decode cycle unchanged.
type record struct {
	Seq      int64  `json:"seq"`
	Kind     string `json:"kind"`
	At       int64  `json:"at"`
	PrevHash string `json:"prevHash"`
	Hash     string `json:"hash"`
	Payload  string `json:"payload"`
}

type outcome struct {
	For              int64
	Against          int64
	Abstain          int64
	QuorumReached    bool
	ThresholdReached bool
	Passed           bool
}

func outcomeOf(p *proposal, rules Rules, members []Member) outcome {
	var o outcome
	for _, v := range p.Votes {
		switch v.Choice {
		case "for":
			o.For += v.Weight
		case "against":
			o.Against += v.Weight
		case "abstain":
			o.Abstain += v.Weight
		}
	}
	total := totalWeight(members)
	if total > 0 {
		o.QuorumReached = (o.For+o.Abstain)*10_000 >= total*rules.QuorumBps
	}
	if o.For+o.Against > 0 {
		o.ThresholdReached = o.For*10_000 >= (o.For+o.Against)*rules.ThresholdBps
	}
	o.Passed = o.QuorumReached && o.ThresholdReached
	return o
}

func findProposal(st *state, id string) (*proposal, bool) {
	for _, p := range st.Proposals {
		if p.ID == id {
			return p, true
		}
	}
	return nil, false
}

func activePauseUntil(st *state, proposalID string, now int64) int64 {
	var until int64
	for _, ps := range st.Pauses {
		if ps.ProposalID == proposalID && ps.ExpiresAt > now && ps.ExpiresAt > until {
			until = ps.ExpiresAt
		}
	}
	return until
}

func hasVoted(p *proposal, voter string) bool {
	for _, v := range p.Votes {
		if v.Voter == voter {
			return true
		}
	}
	return false
}

func nonceUsed(st *state, proposer, nonce string) bool {
	for _, p := range st.Proposals {
		if p.Proposer == proposer && p.Nonce == nonce {
			return true
		}
	}
	return false
}

func headHash(st *state) string {
	if len(st.Records) == 0 {
		return zeroHash
	}
	return st.Records[len(st.Records)-1].Hash
}

func daoViewOf(st *state) DAOView {
	members := make([]Member, len(st.Members))
	copy(members, st.Members)
	return DAOView{
		Org:         st.Org,
		GenesisHash: st.GenesisHash,
		Rules:       st.Rules,
		Members:     members,
		Params:      st.Params,
		CreatedAt:   st.CreatedAt,
		UpdatedAt:   st.UpdatedAt,
		RecordCount: len(st.Records),
		HeadHash:    headHash(st),
	}
}

func paramsViewOf(st *state) ParamsView {
	return ParamsView{
		GenesisHash: st.GenesisHash,
		Params:      st.Params,
		UpdatedAt:   st.UpdatedAt,
		HeadHash:    headHash(st),
	}
}

func proposalViewAt(st *state, p *proposal, now int64) ProposalView {
	o := outcomeOf(p, st.Rules, st.Members)
	return ProposalView{
		ID:               p.ID,
		Kind:             p.Kind,
		Param:            p.Param,
		PrevValue:        p.PrevValue,
		NewValue:         p.NewValue,
		DAOGenesisHash:   p.DAO,
		Digest:           p.Digest,
		Proposer:         p.Proposer,
		Nonce:            p.Nonce,
		CreatedAt:        p.CreatedAt,
		VotingEndsAt:     p.VotingEndsAt,
		Status:           p.Status,
		ForWeight:        o.For,
		AgainstWeight:    o.Against,
		AbstainWeight:    o.Abstain,
		QuorumReached:    o.QuorumReached,
		ThresholdReached: o.ThresholdReached,
		Passed:           o.Passed,
		QueuedAt:         p.QueuedAt,
		Eta:              p.Eta,
		ExecutedAt:       p.ExecutedAt,
		ActivePauseUntil: activePauseUntil(st, p.ID, now),
	}
}

func proposalViewsAt(st *state, now int64) []ProposalView {
	out := make([]ProposalView, 0, len(st.Proposals))
	for _, p := range st.Proposals {
		out = append(out, proposalViewAt(st, p, now))
	}
	return out
}

func emergencyViewOf(ps pause) EmergencyView {
	signers := make([]string, len(ps.Signers))
	copy(signers, ps.Signers)
	return EmergencyView{
		ProposalID: ps.ProposalID,
		ExpiresAt:  ps.ExpiresAt,
		CreatedAt:  ps.CreatedAt,
		Signers:    signers,
	}
}

func recordViewsOf(st *state) RecordsView {
	recs := make([]RecordView, 0, len(st.Records))
	for _, r := range st.Records {
		payload := make([]byte, len(r.Payload))
		copy(payload, r.Payload)
		recs = append(recs, RecordView{
			Seq:      r.Seq,
			Kind:     r.Kind,
			At:       r.At,
			PrevHash: r.PrevHash,
			Hash:     r.Hash,
			Payload:  json.RawMessage(payload),
		})
	}
	return RecordsView{
		GenesisHash: st.GenesisHash,
		HeadHash:    headHash(st),
		Records:     recs,
	}
}

// sortedProposalIDs is used by replay diagnostics and tests.
func sortedProposalIDs(st *state) []string {
	ids := make([]string, 0, len(st.Proposals))
	for _, p := range st.Proposals {
		ids = append(ids, p.ID)
	}
	sort.Strings(ids)
	return ids
}
