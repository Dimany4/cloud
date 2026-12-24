# HIP-1352 Governance Profile v1 - Specification

Status: reference implementation for `hanzoai/cloud#19` (HIP-1352).
Protocol version string: `hanzo.cloud/governance/v1`.
Implementation: `apps/governance` (mounted at `/v1/governance` and shipped as
`plugin/governance`). This document describes the exact v1 profile; it is not a
claim of production authorization.

## 1. Purpose and non-goals

v1 lets an organization that has already been authenticated by the Cloud
request tier govern **one thing**: three allowlisted noncritical integer
parameters, through signed proposals, weighted member votes, quorum, threshold,
a mandatory timelock and bounded emergency pauses, with an append-only
hash-chained record of every accepted action.

The following are explicitly **not** in v1:

- no treasury custody or treasury writes anywhere in the package;
- no token, coin, gas, bond, reward, slashing or economic-incentive mechanism;
- no hardware attestation, TEE, ZK proof or proof of execution;
- no membership, weight, rule, delegation or timelock parameters that can be
  changed after genesis; there is no delegation and no weight transfer;
- no admin, owner, org-admin or platform-admin override of DAO decisions;
- no network consensus, no on-chain anchoring, no external timestamping;
- no production authorization: external audit and explicit governance approval
  are separate prerequisites before this can carry real authority or funds.

The app reuses the canonical Cloud request tier, `zip` router, `sdk/locus`
store, `sdk/dialect` migrations and the existing plugin/fleet manifest layout
instead of creating a separate authorization stack.

## 2. Principals and storage

- **Organization isolation:** every request derives the org from the validated
  org principal (`principal.OrgFrom(ctx)`). The org is never read from a request
  body or path. An unauthenticated request is refused with 401; a validated
  identity without an org is refused with 403.
- **Admin flags:** `X-User-IsAdmin`, `X-User-IsOrgAdmin` and `X-User-Owner` (or
  any other admin marker) confer no DAO authority. DAO authority comes only
  from Ed25519 signatures made by keys recorded in genesis membership.
- **Persistence:** one row per org in `governance_state (org PRIMARY KEY,
  version, state, updated_at)` in the canonical `hanzo.ai/sqlite` driver via
  `locus.Use` and `dialect.Of().Migrate`. Every read and write is scoped by
  `WHERE org=$1`. Writes load the row, apply one pure state transition, and
  update with an optimistic `version=$5` check; a lost race retries up to 8
  times and then returns 503. A rejected transition rolls back with no row
  change and no appended record.
- **Clock:** the service supplies the Unix-second timestamp for each command.
  Timestamps in records are non-decreasing. See section 8 for the operator trust
  boundary.

## 3. Domain separation and canonical encoding

All digests are SHA-256 over `domain || "\n" || canonical-payload-JSON`, where
the payload is a Go struct with fixed field order and no maps, encoded by
`encoding/json`. Hex digests are 64 lowercase hex characters. Base64 is
standard padded base64 and must be canonical (the re-encode must equal the
input). Ed25519 public keys are exactly 32 bytes; signatures exactly 64 bytes.

Domain strings:

| purpose | domain |
|---|---|
| genesis body | `hanzo.cloud/governance/v1/genesis` |
| proposal intent | `hanzo.cloud/governance/v1/proposal` |
| proposal binding (`proposalId` + intent) | `hanzo.cloud/governance/v1/proposal-binding` |
| vote intent | `hanzo.cloud/governance/v1/vote` |
| emergency intent | `hanzo.cloud/governance/v1/emergency` |
| record envelope | `hanzo.cloud/governance/v1/record` |

A signature made for one purpose or version never verifies for another. Every
proposal, vote and emergency intent binds the org and the DAO genesis hash.

Payload types (field names are exact JSON keys):

- `Signature { signer, signature }`
- `Member { id, publicKey, weight }`
- `Rules { quorumBps, thresholdBps, votingPeriodSecs, timelockSecs, emergencyThreshold, emergencyMaxSecs }`
- `Params { feeBps, routingWindowSecs, verifierMinScoreBps }`
- `genesisBody { org, rules, members, initialParams }`
- `genesisPayload { body, signatures }`
- `proposalIntent { org, dao, kind, param, prevValue, newValue, proposer, nonce }`
- `proposalBinding { proposalId, intent }`
- `proposalPayload { proposalId, intent, digest, signature }`
- `voteIntent { org, dao, proposalId, proposalDigest, voter, choice }`
- `votePayload { intent, signature }`
- `queuePayload { org, dao, proposalId }`
- `executePayload { org, dao, proposalId }`
- `emergencyIntent { org, dao, proposalId, scope, expiresAt }`
- `emergencyPayload { intent, signatures }`

Record envelopes are `{seq, kind, at, prevHash, payload}` with
`prevHash = 64*"0"` for `seq=1` and the previous record's `hash` otherwise.
`hash = SHA-256(domainRecord || "\n" || canonical(envelope))`. The stored
payload is the canonical JSON encoding of the corresponding payload type.
`Replay` rejects unknown fields, trailing data, JSON `null`, non-canonical
spellings, wrong field types, unknown kinds, non-contiguous `seq`, backward time,
broken `prevHash`, and mismatched `hash` before applying a transition.

## 4. Genesis (founding document)

`POST /v1/governance/genesis` -> 201 `DAOView`. There is at most one DAO per org;
a second genesis, including an attempt to replace membership or rules, is
rejected with 409. `GenesisIn` contains `rules`, `members`, `initialParams`,
`signatures`; the org is the caller's validated org.

Rules bounds (fixed at genesis, immutable in v1):

| field | bounds |
|---|---|
| `quorumBps` | `1..10000` |
| `thresholdBps` | `1..10000` |
| `votingPeriodSecs` | `1..2592000` (30 days) |
| `timelockSecs` | `1..2592000` (30 days) |
| `emergencyThreshold` | `2..len(members)` |
| `emergencyMaxSecs` | `1..604800` (7 days) |

Members: `3..64` entries; `id` matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$` and is
unique; `publicKey` is a canonical base64 Ed25519 key, unique across members;
`weight` is an integer in `1..1000000`. Weights are immutable and cannot be
delegated, transferred or borrowed.

Initial parameters (the only allowlisted parameters):

| parameter | bounds | meaning |
|---|---|---|
| `feeBps` | `0..10000` | protocol fee parameter in basis points |
| `routingWindowSecs` | `1..86400` | routing window in seconds |
| `verifierMinScoreBps` | `0..10000` | verifier minimum score in basis points |

Genesis signatures must contain **exactly one** valid signature from every
founding member over `genesisDigest(genesisBody)`. Duplicate, unknown, missing or
malformed signatures reject the whole request. The genesis digest hex is the
DAO's `genesisHash` and is bound into every later intent.

## 5. Proposals

`POST /v1/governance/proposals` -> 201 `ProposalView`.

- Requires an existing DAO (404 otherwise).
- `kind` must be exactly `"param"`. Any other kind, including `"treasury"`,
  is rejected with 400.
- `param` must be one of the three allowlisted names and `newValue` must be
  within that parameter's bounds and differ from `prevValue`.
- `prevValue` must equal the current on-chain value at creation (409 otherwise).
  It remains part of the signed intent and is rechecked at queue and execute.
- `proposer` must be a genesis member (403 otherwise) and signs
  `proposalIntent`; a bad signature or a signature over a different value is
  rejected with 403.
- `nonce` matches `^[A-Za-z0-9][A-Za-z0-9._:-]{7,63}$` and is unique per
  proposer across all proposals (409 on reuse).
- Proposal IDs are sequential `p-1`, `p-2`, ...; at most 1024 proposals per DAO.
- `proposalId` binding digest is `SHA-256(domainProposalBinding || "\n" ||
  canonical({proposalId, intent}))`; it is stored as `digest` and every vote
  signs it, preventing a vote from being replayed onto another proposal.
- `votingEndsAt = createdAt + votingPeriodSecs` with overflow rejection.

A newly accepted proposal has status `"open"`. Rejected proposals append no
record and do not consume an ID.

## 6. Voting, tally and threshold

`POST /v1/governance/proposals/:id/votes` -> 201 `ProposalView`.

`VoteIn` has `choice`, `voter`, `signature`; the path `:id` is the proposal.
A vote is accepted only when all of these hold:

- the proposal exists (404) and has status `"open"` (409);
- `createdAt <= at < votingEndsAt` (409 outside the window; early and late
  votes are rejected);
- `choice` is exactly `for`, `against` or `abstain` (400);
- the vote intent binds the current DAO `genesisHash` and the proposal's stored
  binding digest (403/409 otherwise);
- the voter is a genesis member who has not already voted on this proposal
  (403/409); duplicate votes are rejected, never replaced;
- the Ed25519 signature over `voteIntent` is valid (403 otherwise).

Tally arithmetic (integer, exact, no rounding):

- `totalWeight = sum(member.weight)`.
- `quorumReached = (for + abstain) * 10000 >= totalWeight * quorumBps`.
  Against votes do not count toward quorum.
- `thresholdReached = (for + against > 0) && for * 10000 >= (for + against) * thresholdBps`.
  Abstain votes do not count in the threshold denominator.
- `passed = quorumReached && thresholdReached`.

Votes are immutable once recorded; a member's stored `weight` is looked up from
the immutable genesis member set at vote time.

## 7. Queue, timelock, execution and staleness

`POST /v1/governance/proposals/:id/queue` -> 200 `ProposalView`.

Permissionless keeper call for any validated org principal (no member signature
is required). It can only advance a proposal that is already authorized by the
recorded votes. It requires: existing proposal (404), status `"open"` (409),
`at >= votingEndsAt` (409), both quorum and threshold reached (409), the
parameter still allowlisted and its current value equal to the proposal's
`prevValue` (409 stale), and a bounds-valid `newValue`. On success the status
becomes `"queued"`, `queuedAt = at`, and
`eta = queuedAt + timelockSecs` (overflow rejection). It does not modify votes,
rules, weights or parameters.

`POST /v1/governance/proposals/:id/execute` -> 200 `ProposalView`.

Permissionless keeper call for any validated org principal. It requires:
existing proposal (404), not already executed (409), status `"queued"` (409),
`at >= eta` (409 before the timelock elapses), the recorded outcome still passes
(409), the parameter still allowlisted and current value still equal to
`prevValue` (409 stale), bounds-valid `newValue`, and no active emergency pause
(409). On success the parameter is set to `newValue`, status becomes
`"executed"`, `executedAt = at`. Double execution is rejected with 409. If any
other proposal executed a change to the same parameter first, a queued proposal
with the old `prevValue` is stale and cannot execute; its status remains
`"queued"` and it can never be re-queued (409).

## 8. Emergency pause safeguards

`POST /v1/governance/emergency` -> 201 `EmergencyView`.

An emergency certificate is the **only** emergency action available in v1:

- scope is always `pause_execution` (no other scope exists);
- `proposalId` must name an existing, non-executed proposal (404/409);
- `expiresAt` must satisfy `now < expiresAt <= now + EmergencyMaxSecs`
  (400 otherwise); a certificate cannot be valid for the past, present or more
  than `EmergencyMaxSecs` ahead;
- at least `EmergencyThreshold` (which genesis bounds to `>= 2` and
  `<= memberCount`) distinct valid genesis-member signatures over
  `emergencyIntent {org, dao, proposalId, scope, expiresAt}` are required; an
  insufficient list, duplicate signer, non-member, tampered signature, or
  signature for another org/DAO rejects the entire certificate (403);
- a proposal with an active pause (`expiresAt > now`) cannot receive an
  overlapping active pause (409);
- an executed proposal cannot be paused (409); an open proposal may be paused
  and will still have to satisfy its normal timelock after voting.

An active pause blocks `execute` with 409 until `expiresAt`; execution at or
after `expiresAt` is allowed without any new certificate because
`activePauseUntil > now` is false at expiry. A pause **never** changes rules,
membership, parameters, votes or `eta`, and never extends a timelock. A
certificate whose `expiresAt <= now` is rejected, so an old certificate cannot
be reused after expiry; a fresh certificate with a future expiry and enough
valid signatures is required. A pause does not undo or censor a proposal; it
only delays execution for a bounded time.

## 9. Records, export and replay

`GET /v1/governance/records` -> `RecordsView {genesisHash, headHash, records}`.
Each `RecordView` is `{seq, kind, at, prevHash, hash, payload}`. Kinds are
`genesis`, `proposal`, `vote`, `queue`, `execute`, `emergency`; each accepted
mutation appends exactly one record. Record limits: max 65,536 per DAO. Strictly
increasing `seq`; non-decreasing `at`; hash chain as in section 3.

`Replay(records []RecordView) (ReplayResult, error)` is an exported pure function
(no store, no network, no host types). It verifies the chain and every event in
order: sequence, time, prevHash, canonical payload, record hash, all member
signatures and domain separations, complete genesis signatures, vote windows,
membership, unique votes, quorum/threshold arithmetic, queue/timelock/staleness,
emergency threshold/lifetime/overlap, and execution state transitions. On
success it returns `{valid, org, genesisHash, headHash, records, params,
proposals}` with the reconstructed state at the last record's timestamp. Any
violation returns an error and `Valid=false`; a chain with no records or whose
first record is not genesis is rejected.

Replay detects tampering with **signed evidence and chain integrity**: changing a
vote, proposal, genesis, emergency signer, parameter value, timestamp that makes
a transition invalid, sequence, prevHash or payload without the corresponding
member keys makes the chain fail. It cannot detect an operator that drops
records before genesis or rewrites the whole unsigned envelope chain with
backdated timestamps into a different internally consistent history (see
section 12).

## 10. HTTP surface and errors

All routes are under `/v1/governance` and take the org from the validated
principal. Errors are JSON problem responses produced by `zip` and never include
internal store text. Status mapping:

| condition | status |
|---|---|
| missing/invalid request body, unsupported kind, unlisted/out-of-bounds/no-op param, malformed nonce, invalid choice, expired/overlong emergency | 400 |
| unauthenticated request | 401 |
| validated identity without org, bad/non-member/duplicate signature, admin flags without member key, cross-org/DAO signed intent | 401 or 403 as produced by the principal/signature checks |
| missing DAO/proposal | 404 |
| duplicate genesis, stale value, duplicate nonce, closed/duplicate vote, queue/execute rule violation, active/overlapping pause, already executed, record/proposal cap | 409 |
| internal store failure after retries | 500 or 503 busy |

Exact statuses for each attack are asserted by the tests in
`apps/governance/*_test.go`.

## 11. Fork and migration procedure

Because there is no admin override and no custody inside this package, a fork
does not require Hanzo's permission:

1. **Export evidence.** `GET /v1/governance/records` (or an exported
   `RecordsView`) contains all signed intents and the hash chain from genesis to
   head.
2. **Verify offline.** Run `Replay(records)` in an independent build of this
   package or reimplement section 3-9 from this specification. A valid result
   proves internal consistency and member signatures under the recorded
   timestamps; it does not prove external timestamping or availability.
3. **Anchor the head.** Publish `genesisHash` and `headHash` in an independent
   medium (repository commit, transparency log, on-chain hash, signed
   maintainer statement) if you need protection against an operator rewriting
   history. v1 does not do this automatically.
4. **Found a new DAO.** On a separate deployment/org, submit a new genesis
   document with the desired members, weights, rules and initial parameters.
   Existing records remain evidence of the prior DAO; the new DAO has a new
   `genesisHash` and cannot accept the old DAO's signatures or proposal IDs.
   This is an explicit migration, not an automatic upgrade.
5. **Migrate parameters.** Apply the verified final `params` from the old chain
   as the new DAO's `initialParams` in its genesis document, or as an initial
   proposal. There is no privileged import endpoint; the new genesis signatures
   are the authority.
6. **Operate independently.** The replay verifier is pure Go standard library
   code plus the records JSON; no Hanzo-operated service is called. The HTTP
   app can be run as the canonical `plugin/governance` or embedded in the
   Cloud host; records can be stored and served by any compatible deployment.

## 12. Trust boundary and what remains unproven

**Trusted / assumed in v1:**

- Ed25519 and SHA-256 are secure, and member private keys are held by their
  members and not stolen;
- the service's wall clock is approximately correct and the operator does not
  backdate records to manufacture a history that was never validly signed;
- the SQLite/locus store is not rolled back or forked by an administrator with
  database access; an operator can censor requests or refuse to serve;
- the canonical Cloud request-tier authentication and org mapping are trusted
  for org identity; DAO authority still requires member signatures even if that
  tier is compromised;
- a quorum of genesis members is honest enough not to pass a proposal they do
  not intend; voters are not bribed or coerced; no privacy of votes or
  proposals is provided (all records are readable by the org's principal).

**Explicitly unproven / out of scope for this run:**

- no independent security audit of this code, timelock/quorum/replay logic,
  storage or emergency bounds has been performed; production authorization is
  **not granted** by tests or by this document;
- no live treasury, custody, payment or economic settlement was exercised, and
  none exists in this package;
- no external timestamping or anchoring prevents an operator from rewriting the
  unsigned envelope chain with backdated timestamps that still satisfy the
  replay rules; external anchoring plus independent audit is required before
  relying on this for real authority or funds;
- no network consensus or multi-replica test under real concurrency/failover is
  measured; the SQLite optimistic-version store is tested locally only;
- no hardware attestation, TEE, ZK proof or proof of execution is provided; this
  is not a claim about the correctness of any AI computation;
- no privacy/confidentiality, receipt availability, liveness guarantee, key
  recovery or post-quantum signature guarantee is provided;
- no Member/weight/rule mutation, delegation or flash-loan vector exists in v1
  because the protocol has no such endpoints and genesis is immutable; adding
  any of those would require a new versioned profile and a fresh audit.

## 13. Versioning and compatibility

- v1 is identified by the `hanzo.cloud/governance/v1` domain strings and record
  `kind` values. Any change to digest input, canonical encoding, bounds, state
  transition rules or record kinds requires a new version (`/v2` or a new domain
  suffix) and must not silently reinterpret v1 records.
- v1 records can always be verified offline by a build containing this package's
  `Replay`; changing `Replay` to accept previously rejected v1 records would be
  a security regression.
- HTTP changes are additive only in a compatible profile; existing routes and
  response fields remain stable within v1.
