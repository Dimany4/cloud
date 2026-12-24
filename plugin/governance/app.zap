# Generated from typed ops. Do not edit.
# Every struct and method below is derived from one op's In and Out, and
# every offset from the layout the op-call plane encodes against.

package governance

struct DAOView {
    Org         text        @0
    GenesisHash text        @8
    Rules       bytes       @16
    Members     list<bytes> @24
    Params      bytes       @32
    CreatedAt   i64         @40
    UpdatedAt   i64         @48
    RecordCount i64         @56
    HeadHash    text        @64
}

struct EmergencyIn {
    ProposalID text        @0
    ExpiresAt  i64         @8
    Signatures list<bytes> @16
}

struct EmergencyView {
    ProposalID text       @0
    ExpiresAt  i64        @8
    CreatedAt  i64        @16
    Signers    list<text> @24
}

struct GenesisIn {
    Rules         bytes       @0
    Members       list<bytes> @8
    InitialParams bytes       @16
    Signatures    list<bytes> @24
}

struct ParamsView {
    GenesisHash text  @0
    Params      bytes @8
    UpdatedAt   i64   @16
    HeadHash    text  @24
}

struct ProposalIDIn {
    ID text @0
}

struct ProposalIn {
    Kind      text @0
    Param     text @8
    PrevValue i64  @16
    NewValue  i64  @24
    Nonce     text @32
    Proposer  text @40
    Signature text @48
}

struct ProposalListView {
    Proposals list<bytes> @0
}

struct ProposalView {
    ID               text @0
    Kind             text @8
    Param            text @16
    PrevValue        i64  @24
    NewValue         i64  @32
    DAOGenesisHash   text @40
    Digest           text @48
    Proposer         text @56
    Nonce            text @64
    CreatedAt        i64  @72
    VotingEndsAt     i64  @80
    Status           text @88
    ForWeight        i64  @96
    AgainstWeight    i64  @104
    AbstainWeight    i64  @112
    QuorumReached    bool @120
    ThresholdReached bool @121
    Passed           bool @122
    QueuedAt         i64  @128
    Eta              i64  @136
    ExecutedAt       i64  @144
    ActivePauseUntil i64  @152
}

struct RecordsView {
    GenesisHash text        @0
    HeadHash    text        @8
    Records     list<bytes> @16
}

struct VoteIn {
    ID        text @0
    Choice    text @8
    Voter     text @16
    Signature text @24
}

interface governance {
    # Returns the caller org's DAO rules, immutable member set, current
    # parameters and record-chain head. The org is taken only from the validated
    # principal, never from a request field.
    get_governance_dao() returns (rep: DAOView)
    # Returns the current allowlisted noncritical parameter values and
    # the record-chain head for the caller org's DAO.
    get_governance_params() returns (rep: ParamsView)
    # Returns every proposal in the caller org's DAO in id order,
    # each with its live tally and lifecycle state.
    get_governance_proposals() returns (rep: ProposalListView)
    # Returns one proposal with its live tally and lifecycle state.
    # The proposal id comes from the path and is always resolved inside the caller
    # org's own DAO.
    get_governance_proposals_by_id(req: ProposalIDIn) returns (rep: ProposalView)
    # Returns the caller org's append-only hash-chained records from
    # genesis to head. Every record carries the signed evidence needed by Replay;
    # the chain contains no other org's data.
    get_governance_records() returns (rep: RecordsView)
    # Records a bounded pause of execution for one non-executed
    # proposal, signed by at least EmergencyThreshold distinct DAO members over
    # the canonical emergency intent. The expiry must be in the future and within
    # EmergencyMaxSecs; overlapping active pauses are rejected. A pause never
    # changes rules, membership or parameters, never extends the timelock and
    # expires automatically, after which a fresh certificate is required.
    post_governance_emergency(req: EmergencyIn) returns (rep: EmergencyView)
    # Records the caller org's one-time DAO founding document. It
    # requires valid Ed25519 signatures from every founding member over the
    # canonical genesis digest binding org, rules, members, weights and initial
    # parameters. Membership, weights and rules are immutable afterwards; an
    # existing DAO can never be replaced, and org-admin flags grant no authority.
    post_governance_genesis(req: GenesisIn) returns (rep: DAOView)
    # Opens a proposal to change one allowlisted noncritical
    # parameter. The proposer must be a genesis member and sign the canonical
    # intent, including the observed PrevValue and a unique nonce. Unknown kinds,
    # unlisted parameters, out-of-bounds values, stale prevValue, duplicate nonces
    # and non-member signatures are rejected.
    post_governance_proposals(req: ProposalIn) returns (rep: ProposalView)
    # Applies a queued proposal's parameter change after its
    # timelock has elapsed, rechecking outcome, bounds, staleness and any active
    # emergency pause. It is a permissionless keeper call for a validated org
    # principal and rejects double execution. It never touches treasury custody.
    post_governance_proposals_by_id_execute(req: ProposalIDIn) returns (rep: ProposalView)
    # Starts the mandatory timelock for a proposal whose voting
    # window has ended and whose recorded votes pass quorum and threshold. It is a
    # permissionless keeper call for a validated org principal: it cannot change
    # votes, rules or the outcome, and rejects early, defeated or stale proposals.
    post_governance_proposals_by_id_queue(req: ProposalIDIn) returns (rep: ProposalView)
    # Records one immutable signed vote from a DAO member on an open
    # proposal. Votes are accepted only in [createdAt, votingEndsAt); each member
    # may vote once; the signature binds org, DAO, proposal id, proposal digest,
    # voter and choice, so votes cannot be replayed across proposals or DAOs.
    post_governance_proposals_by_id_votes(req: VoteIn) returns (rep: ProposalView)
}

# ---------------------------------------------------------------------
# 11 op(s) here. What follows is what this schema does not carry.
#
# opaque (11) — crosses, arrives without its name:
#   DAOView.Members  governance.Member (list element)
#   DAOView.Params  governance.Params
#   DAOView.Rules  governance.Rules
#   EmergencyIn.Signatures  governance.Signature (list element)
#   GenesisIn.InitialParams  governance.Params
#   GenesisIn.Members  governance.Member (list element)
#   GenesisIn.Rules  governance.Rules
#   GenesisIn.Signatures  governance.Signature (list element)
#   ParamsView.Params  governance.Params
#   ProposalListView.Proposals  governance.ProposalView (list element)
#   RecordsView.Records  governance.RecordView (list element)
