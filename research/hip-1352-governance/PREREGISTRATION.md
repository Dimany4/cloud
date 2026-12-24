# Pre-registration - HIP-1352 governance and forkability (`hanzoai/cloud#19`)

- **Issue:** [hanzoai/cloud#19](https://github.com/hanzoai/cloud/issues/19) (HIP-1352, p1, open protocol governance, treasury and forkability)
- **Registered:** 2026-12-24, before the record run of the harness
- **Branch:** `bounty-19-open-governance`
- **Implementation:** `apps/governance` (canonical plugin-backed app, `/v1/governance`), `plugin/governance`, `manifest/apps.go`, `manifest/sql.go`, `cmd/cloud/full/embedded_fleet.go`
- **Harness:** `scripts/governance_prereg.py` (Python standard library plus the local Go toolchain)
- **Raw data (written by the harness):** `research/hip-1352-governance/raw_results.json`
- **Scorecard (written by the harness):** `research/hip-1352-governance/scorecard.md`

This document fixes the hypotheses, test scope, metric definitions, decision rule and
declared limits **before** the record run. No threshold or test expectation below was
changed after seeing the measurements.

## Question

Can Hanzo Cloud provide a multi-party governance surface for a small set of
noncritical protocol parameters - with proposals, weighted member voting, quorum,
a mandatory timelock, bounded emergency pauses and replayable records - without a
permanent Hanzo-admin override, without treasury custody or treasury writes, and
without duplicating Hanzo IAM/Casbin authorization?

The acceptance text in `hanzoai/cloud#19` is:

> a multi-party test DAO changes a noncritical parameter through a timelocked vote;
> invalid proposals, quorum attacks and emergency-action abuse are rejected by test
> contracts and replayable governance records.

## Scope of this run (declared before the run)

This run measures the Go implementation and its replay/HTTP test contract on a
CPU-only Windows host with `CGO_ENABLED=0`. It produces:

1. the complete pass/fail list and elapsed times of every `apps/governance` test
   and subtest as emitted by `go test -json`;
2. five repeated single-threaded (`-cpu=1`) microbenchmark samples for
   `BenchmarkReplayChain`, `BenchmarkVerifyMemberSignature` and `BenchmarkAppendRecord`;
3. environment, commit and clean-tree (`dirty=False`) facts;
4. derived performance and illustrative local-compute cost numbers.

It does **not** measure a live deployment, multi-process consensus, real treasury
custody, an external security audit, gas costs, or user-facing latency under
load. Those cells are declared `NOT_MEASURED` / out of scope below. There is no
token price, no on-chain protocol and no treasury movement in v1, so there is no
dollar-per-million-tokens claim to make.

## Hypotheses

- **H1 (multi-party timelocked change):** a DAO with at least three distinct
  Ed25519 member keys, fixed weights, quorum, threshold, voting period and
  timelock can change one allowlisted noncritical parameter only after the voting
  window closes, the recorded votes pass quorum and threshold, the proposal is
  queued, and the timelock has elapsed. The same chain replays to the same state.
- **H2 (invalid proposals rejected):** unsupported proposal kinds (including
  treasury), unlisted parameters, out-of-bounds values, no-op values, stale
  `prevValue`, duplicate proposer nonces, non-member proposers, bad signatures,
  signatures over different values, and proposals before genesis are rejected
  with a 4xx status and append no governance record.
- **H3 (quorum, weight and lifecycle attacks rejected):** weights and membership
  are immutable after genesis; one member can vote at most once per proposal;
  votes outside `[createdAt, votingEndsAt)`, on another proposal's digest, for an
  unknown proposal, or from another org are rejected; exact quorum and threshold
  boundaries behave arithmetically; `abstain` counts toward quorum but not toward
  the threshold; queueing before the voting end, without quorum/threshold, on a
  stale `prevValue`, or twice is rejected; execution before `eta`, without queue,
  twice, after another proposal made it stale, or while paused is rejected;
  queue/execute keeper calls are permissionless only for validated org principals
  and cannot alter votes, rules or outcomes.
- **H4 (emergency-action abuse rejected):** the only emergency scope is
  `pause_execution`; certificates need at least `EmergencyThreshold` (>=2)
  distinct valid member signatures; expiry must be in the future and at most
  `EmergencyMaxSecs` ahead; insufficient, duplicate, non-member, tampered,
  cross-org, expired, overlong, overlapping and executed-target certificates are
  rejected; an active pause blocks execution without changing rules, membership,
  parameters or `eta`; the pause expires automatically; a reused old certificate
  is rejected; a higher-threshold fresh certificate is accepted.
- **H5 (authority, isolation, replay and tamper evidence):** only signatures from
  genesis members convey DAO authority; validated org-principal boundary is
  enforced (401 without identity, 403 without org); admin headers grant no
  authority; genesis cannot be replaced; orgs are isolated; records are
  canonical-JSON, domain-separated, SHA-256 hash-chained and deterministic across
  databases; rehashed, reordered, truncated, payload-mutated or signature-forged
  chains fail closed in `Replay`; concurrent store updates preserve one valid
  chain.
- **H6 (declared production limits, expected negative/unmeasured):** this is
  **not production authorization**. The records are not anchored externally;
  the service operator chooses timestamps and availability, so an operator can
  censor calls or rewrite the unsigned envelope chain with backdated timestamps
  into a different internally consistent history. There is no treasury custody or
  treasury write path. There is no independent audit yet. These are not failures
  of H1-H5; they cap the verdict at implementation-ready-with-limits, not
  production-authorized.

## Pre-registered test inventory

The harness runs the committed tests, not a separate synthetic model:

- `TestMultiPartyTimelockedParamChange`
- `TestGovernanceStateSurvivesReopen`
- `TestReplayRejectsTamperedChains`
- `TestProposalValidation`
- `TestVoteValidationAndWeightedOutcomes`
- `TestOutcomeBoundaryExactness`
- `TestQueueExecuteStalenessAndDoubleExecution`
- `TestEmergencyPauseBoundsAndAbuse`
- `TestCrossOrgIsolation`
- `TestStoreContractAndConcurrency`
- `TestGenesisValidation`
- `TestGenesisBoundaryValuesAccepted`
- `TestRequestsRequireValidatedOrgPrincipal`
- `TestAdminFlagsDoNotGrantGovernanceAuthority`
- `TestUseMountsAndShutdown`
- `TestRecordCapsAndTimeMath`
- `TestDeterministicHashesAcrossDatabases`

The test source is the contract: every refused HTTP request is checked against an
expected status, and the tests also assert that rejected requests did not change
the DAO record count or proposal state, and that genuine chains replay validly.

## Metric definitions

- **top-level tests:** `go test -json` test events whose name contains no `/`.
- **subtests:** test events whose name contains `/` and whose action is `pass`,
  `fail` or `skip`.
- **failed / skipped:** any test or subtest with that terminal action.
- **replay latency:** `ns/op` reported by `BenchmarkReplayChain` for verifying a
  7-record genesis + proposal + 3 votes + queue + execute chain (including
  Ed25519 verification, canonical decoding, hash chain checks and state
  reconstruction).
- **member signature verification:** `ns/op` reported by
  `BenchmarkVerifyMemberSignature` for one Ed25519 verify over a canonical digest.
- **record append:** `ns/op` reported by `BenchmarkAppendRecord` for one
  SHA-256 hash-chained canonical record append.
- **benchmark summary:** per benchmark, report the 5 samples and the median,
  minimum, maximum and mean `ns/op`; `ops/s = 1e9 / median_ns_per_op`.
- **illustrative local compute cost:** for 1,000 replay operations,
  `cpu_seconds = median_ns * 1000 / 1e9` and
  `usd = cpu_seconds / 3600 * 0.04`, where `$0.04/vCPU-hour` is an explicitly
  stated host-rate assumption, not a market price. This is compute only; it
  excludes storage, network, operator labor, audit and any settlement.
- **record size / chain size:** not claimed unless directly reported by a
  benchmark; B/op from `BenchmarkAppendRecord` is reported as allocation per
  append, not as persistent row size.

## Environment controls

- `CGO_ENABLED=0`, `GOWORK=off`.
- Tests run with `go test -count=1 -json ./apps/governance`.
- Benchmarks run with `go test -run '^$' -bench '^Benchmark(ReplayChain|VerifyMemberSignature|AppendRecord)$' -benchmem -benchtime=1s -cpu=1 -count=5 ./apps/governance`.
- The harness reads `git rev-parse HEAD` and `git status --porcelain` before
  writing; the record run must have `dirty=false`. Outputs are written outside
  the repository first (or the harness refuses if the tree is dirty) and then
  copied into the research directory for a docs-only commit, so the recorded
  commit is the clean implementation + harness commit.

## Pre-registered decision rule

The study is **POSITIVE_IMPLEMENTATION_ONLY** only if all of the following hold:

1. `go test` exits 0 and every top-level test and subtest passes, with
   `failed == 0` and `skipped == 0`;
2. every expected rejection in the test contract passes (status codes and
   no-mutation assertions in the test source), including invalid proposals,
   weighted/quorum/timelock attacks and emergency abuse;
3. `Replay` accepts the genuine chain from the multi-party flow, all recorded
   tamper/forgery cases are rejected, and replay/persistence/determinism/isolation
   tests pass;
4. the three benchmarks complete with 5 samples each and the environment/commit
   are recorded with `dirty=false`;
5. no new external dependency is added to `go.mod`/`go.sum`, and the license
   check over the plugin/fleet reports 0 denied modules.

Otherwise the result is **REJECTED / FAILED** and the scorecard must say which
gate failed.

The verdict **cannot** be `PRODUCTION_AUTHORIZED` in this run. Production
authorization is a separate act requiring explicit governance approval,
independent audit of timelock/quorum/delegation/replay/treasury/emergency
constraints and exact current-main CI/test receipts. Even with all gates above
passing, the verdict is `POSITIVE_IMPLEMENTATION_ONLY` with the H6 limits
unproven.

## Honesty rules

- Cryptographic proofs, hardware attestations and economic incentives are not
  conflated: this implementation has no hardware attestation, no economic bond,
  no token and no ZK proof. It has Ed25519 member signatures, canonical hashing
  and deterministic replay.
- No live treasury write or custody is performed by this package; no treasury
  claim is made.
- The AI assistant that prepared this implementation and harness does not
  redefine voting rules, authorize treasury spending, or declare its own
  experiments valid; this pre-registration and the generated raw artifacts are
  evidence for maintainers and independent reviewers to accept or reject.
- A failed or negative gate is reported as such; numbers are not tuned to fit a
  preferred conclusion.
