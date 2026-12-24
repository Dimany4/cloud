# HIP-1352 Open Protocol Governance and Forkability - Reference Implementation & Research Artifact (`hanzoai/cloud#19`)

**Issue:** [hanzoai/cloud#19](https://github.com/hanzoai/cloud/issues/19) (HIP-1352, p1, open protocol governance, treasury and forkability)  
**Implementation:** [`apps/governance`](../../apps/governance) (canonical plugin-backed `zip` app at `/v1/governance`) + [`plugin/governance`](../../plugin/governance) (standalone plugin binary)  
**Research files:** [`PREREGISTRATION.md`](./PREREGISTRATION.md), [`SPEC.md`](./SPEC.md), [`raw_results.json`](./raw_results.json), [`scorecard.md`](./scorecard.md), harness [`scripts/governance_prereg.py`](../../scripts/governance_prereg.py)  
**License:** Apache-2.0 OR MIT (repository dual license); zero new external Go dependencies (`go.mod` / `go.sum` unchanged vs `2776234d`)

---

## 1. Summary

This artifact delivers a canonical Cloud governance surface for a bounded set of
noncritical protocol parameters. It is wired into the existing host/plugin
layout, manifest, SQL grants, full fleet, composed OpenAPI and
client catalog rather than creating a disconnected standalone app or a duplicate
IAM/Casbin stack.

The v1 profile gives an organization:

1. **One-time signed genesis** with immutable members (3..64), weights, voting
   rules, timelock rules and emergency thresholds. Membership, weights and rules
   cannot be changed or delegated afterward; there is no admin override.
2. **Allowlisted parameter proposals** only (`feeBps`, `routingWindowSecs`,
   `verifierMinScoreBps`). Treasury, membership, rule and other kinds are
   rejected fail-closed. The proposer signs the intent including `prevValue`
   and a unique nonce.
3. **Weighted member voting** with for/against/abstain choices, one immutable
   vote per member per proposal, integer-exact quorum (`(for+abstain)` share of
   total weight) and threshold (`for/(for+against)` share) arithmetic.
4. **Mandatory timelock**: a passed proposal must be queued after voting ends
   and cannot execute before `eta`; stale or double execution is rejected.
5. **Bounded emergency pause**: the only emergency scope is `pause_execution`,
   requiring at least `EmergencyThreshold` (>=2) distinct valid member
   signatures, a future expiry no more than `EmergencyMaxSecs` ahead, no
   overlapping active pause and a non-executed proposal. It never changes rules,
   members, parameters or `eta`, expires automatically, and old certificates
   cannot be reused after expiry.
6. **Replayable records**: every accepted mutation appends one canonical JSON,
   SHA-256 hash-chained record carrying its signed evidence. Exported
   `Replay(records)` is a pure function that verifies sequence, time, chain
   hashes, payload canonicality, domain-separated member signatures, genesis
   completeness, vote windows, membership, uniqueness, quorum/threshold,
   timelock/staleness and emergency bounds.
7. **Org isolation and authority boundary**: the org comes only from the
   validated request principal; admin headers grant nothing; validated org
   principals may call queue/execute as permissionless keepers but cannot change
   outcomes, rules or votes; DAOs in different orgs are isolated.

The package holds **no treasury custody and performs no treasury writes**. It
does not implement token rewards, bonds, on-chain settlement, hardware
attestation, ZK proofs or whole-AI-response proofs.

## 2. Acceptance mapping

| Acceptance requirement in `hanzoai/cloud#19` | Implementation / evidence |
|---|---|
| multi-party test DAO changes a noncritical parameter through a timelocked vote | `TestMultiPartyTimelockedParamChange`, `TestVoteValidationAndWeightedOutcomes`, `TestQueueExecuteStalenessAndDoubleExecution`; `SPEC.md` sections 4-7 |
| invalid proposals rejected | `TestProposalValidation` (16 named subtests): treasury/bad kind, empty kind, unknown param, out-of-bounds values, no-op, stale `prevValue`, non-member, malformed/duplicate nonce, tampered/different-value signature, duplicate nonce; `TestGenesisValidation` (33 subtests) |
| quorum attacks rejected | `TestVoteValidationAndWeightedOutcomes` (weighted 4/3/3 cases: abstain quorum-only, 4/7 below threshold, 40% below quorum, all-abstain; early/late/duplicate/cross-proposal/non-member/bad signature); `TestOutcomeBoundaryExactness` (5 exact-boundary cases) |
| emergency-action abuse rejected | `TestEmergencyPauseBoundsAndAbuse` (9 named rejection subtests: unknown proposal, below threshold, duplicate signer, non-member, tampered, cross-org, already expired, past expiry, overlong expiry; plus active pause blocking, overlap rejection, executed-target rejection, auto-expiry, old-cert reuse and fresh 3-signer certificate) |
| replayable governance records | `Replay` exported in `apps/governance/records.go`; `TestReplayRejectsTamperedChains` (17 forged/truncated/reordered/rehashed/payload-mutated cases), `TestGovernanceStateSurvivesReopen`, `TestDeterministicHashesAcrossDatabases`, `TestCrossOrgIsolation` |
| reuse protocols / plugin layout, no isolated stack | canonical `apps/governance` package + `plugin/governance`; registered in `manifest/apps.go`, `manifest/sql.go`, `cmd/cloud/full/embedded_fleet.go`; composed into `openapi.yaml`, `private.yaml`, `openapi/floor.json`, `client/catalog.json`, `client/mcp.json`; reuses `zip`, `sdk/locus`, `sdk/dialect`, `hanzo.ai/sqlite` |
| no mandatory Hanzo-controlled dependency / forkability | `Replay` is pure Go standard-library code over records JSON; `SPEC.md` section 11 documents export, offline verify, external anchoring and founding a new DAO; operator trust boundary and rewrite limit are documented |
| no conflation of proofs / attestation / economic incentives | no cryptographic proof of computation, no hardware attestation, no token/bond/slashing is claimed; see `SPEC.md` section 12 and `scorecard.md` |
| both implementation and research artifact | implementation in `apps/governance`; pre-registration, versioned `SPEC.md`, reproducible stdlib harness, `raw_results.json`, `scorecard.md`, this README |

## 3. Measured results (clean commit `9b8362f5`, `dirty=false`)

The record run is generated by `scripts/governance_prereg.py` from the clean
commit above; raw values are in [`raw_results.json`](./raw_results.json) and the
rendered summary is in [`scorecard.md`](./scorecard.md).

| Gate | Measured | Result |
|---|---|---|
| `go test -count=1 -json ./apps/governance` | 17 / 17 top-level tests, 80 / 80 subtests, 0 failed, 0 skipped | PASS |
| table-driven named subtests | ProposalValidation 16/16, OutcomeBoundaryExactness 5/5, EmergencyPauseBoundsAndAbuse 9/9, ReplayRejectsTamperedChains 17/17, GenesisValidation 33/33 | PASS |
| `go vet ./apps/governance ./plugin/governance` | clean | PASS |
| `go test ./openapi` | composed fleet equals committed golden | PASS |
| Linux build of wired packages (`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`) | `./cmd/cloud/full ./cmd/cloud/host ./plugin/governance ./apps/governance` exit 0 | PASS |
| `go run ./cmd/license ./cmd/cloud ./plugin/...` | 737 modules checked, 0 denied, 0 to review | PASS |
| `go.mod` / `go.sum` vs `2776234d` | no change | PASS |
| clean tree at measurement | `dirty=false` | PASS |

Benchmarks (`go test -run '^$' -bench ... -benchmem -benchtime=1s -cpu=1 -count=5 ./apps/governance`,
Windows CPU host, Go 1.27.1, `CGO_ENABLED=0`):

| Benchmark | Median ns/op | Median ops/s | Median B/op | Median allocs/op |
|---|---:|---:|---:|---:|
| `BenchmarkReplayChain` (7-record genuine chain incl. Ed25519 checks) | 700,419 | 1,427.72 | 27,638 | 229 |
| `BenchmarkVerifyMemberSignature` (one Ed25519 verify) | 78,191 | 12,789.20 | 272 | 3 |
| `BenchmarkAppendRecord` (one hash-chained canonical append) | 3,761 | 265,886.73 | 688 | 9 |

Five-dimension reading (details and caveats in `scorecard.md`):

- **Cost:** no treasury custody, treasury writes, gas or token reward exist by
  design; local verifier compute for 1,000 replays is 0.700 CPU-seconds, or
  $0.0000078 at an explicitly assumed $0.04/vCPU-hour host rate (compute only; no
  settlement, storage, labor or audit cost).
- **Performance:** measured local CPU replay, signature-verification and
  append rates above; the end-to-end multi-party timelocked change test runs in
  ~0.04 s on this host.
- **Trust:** 97/97 top-level + subtest checks pass, including 16 proposal abuse
  cases, 9 emergency abuse cases, 17 forged-chain cases, weighted quorum/threshold
  attacks and no-mutation assertions after rejected requests.
- **Decentralization:** no admin override; admin headers grant no authority
  (`TestAdminFlagsDoNotGrantGovernanceAuthority`); validated org principal is
  required (`TestRequestsRequireValidatedOrgPrincipal`); `Replay` calls no
  Hanzo-operated service or network.
- **Sovereignty:** records export as canonical JSON and replay offline;
  persistence across reopen, deterministic hashes across databases and
  cross-org isolation are tested; `SPEC.md` section 11 defines fork and
  migration procedures without Hanzo permission.

## 4. Decision and declared limits

**Verdict: `POSITIVE_IMPLEMENTATION_ONLY`.** The pre-registered implementation
gates pass on a clean commit. **Production authorization is NOT_GRANTED.**

Limits and unproven properties (fixed before the run in `PREREGISTRATION.md`):

- **Not production authorization.** Maintainer triage requires explicit
  governance approval, independent audit of timelock/quorum/delegation/replay/
  treasury/emergency constraints, no live treasury writes and exact current-main
  CI/test receipts before merge. This artifact supplies implementation, tests,
  pre-registration and receipts; it does not substitute for independent audit or
  governance approval.
- **Operator trust boundary.** Member-signed actions cannot be forged without
  member keys, but the service operator chooses timestamps and availability: it
  can censor calls or rewrite the whole unsigned envelope chain with backdated
  timestamps into a different internally consistent history. External anchoring
  of `genesisHash`/`headHash` and independent audit are required before relying
  on this for real authority or funds.
- **No treasury scope in v1.** Treasury disbursement governance, treasury
  custody, token incentives and emergency treasury constraints are not
  implemented or measured. The issue names treasury as an overall theme; this
  version deliberately starts with noncritical network parameters and records
  the non-goal explicitly.
- **Local-only store measurement.** The SQLite optimistic-version store is
  tested in one process; no multi-replica failover, network consensus, on-chain
  verification or gas benchmark is claimed.
- **No privacy/confidentiality or key recovery.** Records and votes are visible
  to the org principal; there is no private voting, receipt availability
  guarantee or member key recovery.
- **AI assistance.** This implementation, tests, specification and harness were
  prepared by an AI assistant. The assistant does not redefine voting rules,
  authorize treasury spending, or declare its own experiments valid; maintainers
  and independent reviewers decide acceptance.

## 5. Licensing and provenance review

- Repository code is dual-licensed `Apache-2.0 OR MIT` (`LICENSE`,
  `LICENSE-APACHE`, `LICENSE-MIT`); this package adds no differently licensed
  code.
- Zero new external modules: `go.mod` and `go.sum` are unchanged versus base
  `2776234d`; the implementation uses the existing Cloud SDK, `zip`, `locus`,
  `hanzo.ai/sqlite` and Go standard library only.
- No external datasets, model weights, traces, vendor SDK code or third-party
  source snippets were copied. Test keys are generated locally in tests; no
  secrets or real member keys are committed.
- `go run ./cmd/license ./cmd/cloud ./plugin/...` reports 0 denied modules, 0 to
  review (737 modules checked).
- `go run zap-proto.io/zip/cmd/zipdoc -check ./apps/governance` passes; the
  standalone plugin builds with `CGO_ENABLED=0`.

## 6. Reproduction

```bash
# From the repository root on a clean commit:
CGO_ENABLED=0 GOWORK=off go test -count=1 -v ./apps/governance
CGO_ENABLED=0 GOWORK=off go vet ./apps/governance ./plugin/governance
CGO_ENABLED=0 GOWORK=off go test -count=1 ./openapi
CGO_ENABLED=0 GOWORK=off go test -run '^$' \
  -bench '^Benchmark(ReplayChain|VerifyMemberSignature|AppendRecord)$' \
  -benchmem -benchtime=1s -cpu=1 -count=5 ./apps/governance
CGO_ENABLED=0 GOWORK=off go run ./cmd/license ./cmd/cloud ./plugin/...
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOWORK=off go build \
  ./cmd/cloud/full ./cmd/cloud/host ./plugin/governance ./apps/governance

# Full pre-registered harness (writes raw_results.json and scorecard.md):
CGO_ENABLED=0 GOWORK=off python scripts/governance_prereg.py --out-dir <temp-dir>
```

Local receipts on Windows also note one pre-existing platform-only failure in
`go test ./manifest`: `TestPinned_SetsCloudPluginEnvAndPersistentCacheDir` expects
`/var/lib/cloud/plugins` while Windows path joins produce `\var\lib\cloud\plugins`;
it is unrelated to governance, and the Linux CI lane is the authority. The local
Windows compile of `./cmd/cloud` also hits pre-existing Unix-only `syscall` code
in `apps/knowledge` and `apps/translate`; the Linux cross-build of the wired
packages above verifies the governance wiring without those Windows failures.
