package governance

import "encoding/json"

// Rules are the immutable DAO voting and timing rules fixed at genesis.
type Rules struct {
	// QuorumBps is the minimum share of total voting weight that must cast for
	// or abstain, in basis points (1..10000). Against votes do not count toward
	// quorum, matching OpenZeppelin Governor's for+abstain quorum rule.
	QuorumBps int64 `json:"quorumBps"`
	// ThresholdBps is the minimum share of for/(for+against) weight that must
	// vote for, in basis points (1..10000). Abstain votes do not count in the
	// threshold denominator.
	ThresholdBps int64 `json:"thresholdBps"`
	// VotingPeriodSecs is the length of the voting window in seconds
	// (1..2592000). Votes are accepted in [createdAt, votingEndsAt).
	VotingPeriodSecs int64 `json:"votingPeriodSecs"`
	// TimelockSecs is the mandatory delay between queueing a passed proposal
	// and executing it in seconds (1..2592000).
	TimelockSecs int64 `json:"timelockSecs"`
	// EmergencyThreshold is the number of distinct DAO members that must sign
	// an emergency pause certificate (at least 2 and at most the member count).
	EmergencyThreshold int `json:"emergencyThreshold"`
	// EmergencyMaxSecs bounds the lifetime of one emergency pause in seconds
	// (1..604800). An emergency certificate can never extend a timelock or
	// change a parameter.
	EmergencyMaxSecs int64 `json:"emergencyMaxSecs"`
}

// Member is one founding DAO member and its immutable voting weight.
type Member struct {
	// ID is the member identifier matching ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$.
	// It is unique within the DAO and is what signatures name.
	ID string `json:"id"`
	// PublicKey is the base64-standard Ed25519 public key (exactly 32 bytes)
	// used to verify every proposal, vote and emergency signature by this member.
	PublicKey string `json:"publicKey"`
	// Weight is this member's immutable voting weight (1..1000000). Weights are
	// fixed at genesis and cannot be delegated, borrowed or changed.
	Weight int64 `json:"weight"`
}

// Signature is one domain-separated Ed25519 signature attributed to a member.
type Signature struct {
	// Signer is the member ID whose public key must verify Value.
	Signer string `json:"signer"`
	// Value is the base64-standard Ed25519 signature (exactly 64 bytes).
	Value string `json:"signature"`
}

// Params is the allowlisted set of noncritical network parameters a DAO may
// change. It never includes treasury custody, rule or membership fields.
type Params struct {
	// FeeBps is the protocol fee parameter in basis points (0..10000).
	FeeBps int64 `json:"feeBps"`
	// RoutingWindowSecs is the routing window parameter in seconds (1..86400).
	RoutingWindowSecs int64 `json:"routingWindowSecs"`
	// VerifierMinScoreBps is the verifier minimum score in basis points
	// (0..10000).
	VerifierMinScoreBps int64 `json:"verifierMinScoreBps"`
}

// GenesisIn is the one-time founding request for the caller org's DAO. It must
// carry a valid signature from every founding member over the canonical
// genesis digest, which binds the org, rules, members, weights and initial
// parameters. The member set, weights and rules are immutable afterwards.
type GenesisIn struct {
	// Rules are the immutable voting and timing rules for the DAO.
	Rules Rules `json:"rules"`
	// Members are the founding members (3..64) with unique IDs, unique Ed25519
	// public keys and weights in 1..1000000. Each member must sign genesis.
	Members []Member `json:"members"`
	// InitialParams are the starting values for the three allowlisted
	// noncritical parameters, each within its documented bounds.
	InitialParams Params `json:"initialParams"`
	// Signatures must contain exactly one valid signature per founding member,
	// with no duplicates, unknown signers or missing members.
	Signatures []Signature `json:"signatures"`
}

// DAOView is the current durable DAO state for the caller org.
type DAOView struct {
	// Org is the validated caller organization (never taken from a request field).
	Org string `json:"org"`
	// GenesisHash is the SHA-256 hex digest of the canonical founding document
	// and the root of the DAO's identity for signatures and records.
	GenesisHash string `json:"genesisHash"`
	// Rules are the immutable rules fixed at genesis.
	Rules Rules `json:"rules"`
	// Members are the immutable founding members and weights.
	Members []Member `json:"members"`
	// Params are the current allowlisted parameter values.
	Params Params `json:"params"`
	// CreatedAt is the Unix second at which genesis was recorded.
	CreatedAt int64 `json:"createdAt"`
	// UpdatedAt is the Unix second of the latest record in the chain.
	UpdatedAt int64 `json:"updatedAt"`
	// RecordCount is the number of hash-chained governance records.
	RecordCount int `json:"recordCount"`
	// HeadHash is the hash of the latest record, or the zero hash before any
	// record exists.
	HeadHash string `json:"headHash"`
}

// ParamsView answers the current allowlisted parameters and chain head.
type ParamsView struct {
	// GenesisHash identifies the DAO these parameters belong to.
	GenesisHash string `json:"genesisHash"`
	// Params are the current allowlisted noncritical parameter values.
	Params Params `json:"params"`
	// UpdatedAt is the Unix second of the latest governance record.
	UpdatedAt int64 `json:"updatedAt"`
	// HeadHash is the hash of the latest governance record.
	HeadHash string `json:"headHash"`
}

// ProposalIn asks the DAO to change one allowlisted parameter. The proposer
// must be a genesis member and must sign the canonical proposal intent,
// including PrevValue so a stale proposal cannot later execute after the
// parameter changed.
type ProposalIn struct {
	// Kind must be "param". Treasury, membership, rule and other kinds are not
	// supported in v1 and are rejected fail-closed.
	Kind string `json:"kind"`
	// Param is one of feeBps, routingWindowSecs or verifierMinScoreBps.
	Param string `json:"param"`
	// PrevValue is the parameter value the proposer observed and signed. It
	// must equal the current value at creation; execution also rechecks it.
	PrevValue int64 `json:"prevValue"`
	// NewValue is the proposed value within the parameter's fixed bounds and
	// must differ from PrevValue.
	NewValue int64 `json:"newValue"`
	// Nonce is a proposer-chosen unique value matching
	// ^[A-Za-z0-9][A-Za-z0-9._:-]{7,63}$; it prevents replaying one signed
	// intent into multiple proposals.
	Nonce string `json:"nonce"`
	// Proposer is the signing member's ID.
	Proposer string `json:"proposer"`
	// Signature is the proposer's base64 Ed25519 signature over the canonical
	// proposal intent digest.
	Signature string `json:"signature"`
}

// ProposalIDIn addresses one proposal by its path parameter.
type ProposalIDIn struct {
	// ID is the proposal id (for example p-1) from the PATH.
	ID string `json:"id"`
}

// VoteIn casts one immutable member vote on an open proposal. A member may
// vote once per proposal; duplicate votes are rejected rather than replaced.
type VoteIn struct {
	// ID is the proposal id from the PATH. zip binds the path last, so the URL
	// addresses the proposal whatever a body might claim.
	ID string `json:"id"`
	// Choice is "for", "against" or "abstain".
	Choice string `json:"choice"`
	// Voter is the signing member's ID.
	Voter string `json:"voter"`
	// Signature is the voter's base64 Ed25519 signature over the canonical vote
	// intent digest, binding org, DAO, proposal id, proposal digest, voter and
	// choice.
	Signature string `json:"signature"`
}

// EmergencyIn requests a bounded pause of execution for one proposal. It
// requires signatures from at least the DAO's EmergencyThreshold distinct
// members over the canonical emergency intent. A pause never changes rules,
// membership or parameters and never extends a timelock.
type EmergencyIn struct {
	// ProposalID is the non-executed proposal whose execution should pause.
	ProposalID string `json:"proposalId"`
	// ExpiresAt is the Unix second at which the pause automatically expires.
	// It must be after the current time and at most EmergencyMaxSecs ahead.
	ExpiresAt int64 `json:"expiresAt"`
	// Signatures are distinct member signatures over the emergency intent. At
	// least EmergencyThreshold valid signatures are required; any malformed,
	// duplicate or non-member signature rejects the whole request.
	Signatures []Signature `json:"signatures"`
}

// EmergencyView is the recorded bounded emergency pause.
type EmergencyView struct {
	// ProposalID is the paused proposal.
	ProposalID string `json:"proposalId"`
	// ExpiresAt is when the pause expires automatically.
	ExpiresAt int64 `json:"expiresAt"`
	// CreatedAt is when the pause certificate was recorded.
	CreatedAt int64 `json:"createdAt"`
	// Signers are the distinct member IDs that signed the certificate.
	Signers []string `json:"signers"`
}

// ProposalView is the current proposal state, live tally and lifecycle fields.
type ProposalView struct {
	// ID is the sequential proposal id (p-1, p-2, ...).
	ID string `json:"id"`
	// Kind is the proposal kind, always "param" in v1.
	Kind string `json:"kind"`
	// Param is the allowlisted parameter name.
	Param string `json:"param"`
	// PrevValue is the parameter value bound at proposal creation.
	PrevValue int64 `json:"prevValue"`
	// NewValue is the proposed parameter value.
	NewValue int64 `json:"newValue"`
	// DAOGenesisHash binds the proposal to its DAO genesis document.
	DAOGenesisHash string `json:"daoGenesisHash"`
	// Digest is the SHA-256 binding digest of the proposal, signed by votes.
	Digest string `json:"digest"`
	// Proposer is the member ID that signed the proposal.
	Proposer string `json:"proposer"`
	// Nonce is the proposer's unique signed nonce.
	Nonce string `json:"nonce"`
	// CreatedAt is the Unix second the proposal was recorded.
	CreatedAt int64 `json:"createdAt"`
	// VotingEndsAt is the exclusive end of the voting window.
	VotingEndsAt int64 `json:"votingEndsAt"`
	// Status is "open", "queued" or "executed".
	Status string `json:"status"`
	// ForWeight is the total weight of recorded for votes.
	ForWeight int64 `json:"forWeight"`
	// AgainstWeight is the total weight of recorded against votes.
	AgainstWeight int64 `json:"againstWeight"`
	// AbstainWeight is the total weight of recorded abstain votes.
	AbstainWeight int64 `json:"abstainWeight"`
	// QuorumReached reports whether (for+abstain) meets QuorumBps.
	QuorumReached bool `json:"quorumReached"`
	// ThresholdReached reports whether for meets ThresholdBps of for+against.
	ThresholdReached bool `json:"thresholdReached"`
	// Passed reports quorumReached AND thresholdReached at the current tally.
	Passed bool `json:"passed"`
	// QueuedAt is when the proposal was queued, or 0 before queueing.
	QueuedAt int64 `json:"queuedAt"`
	// Eta is the earliest execution time after queueing, or 0 before queueing.
	Eta int64 `json:"eta"`
	// ExecutedAt is when the parameter change executed, or 0 until execution.
	ExecutedAt int64 `json:"executedAt"`
	// ActivePauseUntil is the latest active emergency pause expiry for this
	// proposal, or 0 when no pause is active at the time of the response.
	ActivePauseUntil int64 `json:"activePauseUntil"`
}

// ProposalListView is the org's proposals in id order.
type ProposalListView struct {
	// Proposals are all proposals of the caller org's DAO.
	Proposals []ProposalView `json:"proposals"`
}

// RecordView is one hash-chained governance record. Payload is the canonical
// JSON event body whose evidence (signatures, intents, timestamps and rules)
// Replay verifies.
type RecordView struct {
	// Seq is the one-based record sequence number.
	Seq int64 `json:"seq"`
	// Kind is genesis, proposal, vote, queue, execute or emergency.
	Kind string `json:"kind"`
	// At is the Unix second recorded for the event; times are non-decreasing.
	At int64 `json:"at"`
	// PrevHash is the previous record hash, or 64 zero hex characters for
	// record 1.
	PrevHash string `json:"prevHash"`
	// Hash is the SHA-256 hex digest of the canonical record envelope.
	Hash string `json:"hash"`
	// Payload is the canonical JSON event body.
	Payload json.RawMessage `json:"payload"`
}

// RecordsView is the caller org's full append-only record chain.
type RecordsView struct {
	// GenesisHash identifies the DAO that produced these records.
	GenesisHash string `json:"genesisHash"`
	// HeadHash is the hash of the last record, or the zero hash when empty.
	HeadHash string `json:"headHash"`
	// Records are ordered by increasing Seq starting at 1.
	Records []RecordView `json:"records"`
}
