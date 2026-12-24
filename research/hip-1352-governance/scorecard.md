# HIP-1352 governance scorecard - `hanzoai/cloud#19`

Pre-registration: `research/hip-1352-governance/PREREGISTRATION.md`; specification: `SPEC.md`; harness: `scripts/governance_prereg.py`; raw data: `raw_results.json`.

## Decision

**POSITIVE_IMPLEMENTATION_ONLY**

The pre-registered implementation gates pass on a clean tree. This is a test-contract and benchmark receipt for the v1 governance profile, not production authorization.

**Production authorization: NOT_GRANTED.** Requirement from maintainer triage: explicit governance approval, independent audit of timelock/quorum/delegation/replay/treasury/emergency constraints, no live treasury writes, and exact current-main CI and reproducible test receipts before merge. v1 has no treasury custody or treasury writes; the other prerequisites are outside this harness.

## Measured environment and clean-tree receipt

| field | value |
|---|---|
| measured_at_utc | `2026-12-24T11:58:55+00:00` |
| commit | `9b8362f5` (`9b8362f50ad0f67c4575621a39ea64a936f46386`) |
| dirty | `False` |
| base_ref | `2776234d` |
| go.mod/go.sum changed vs base | `[]` |
| platform | `Windows-10-10.0.19045-SP0` |
| machine / processor | `AMD64` / `Intel64 Family 6 Model 94 Stepping 3, GenuineIntel` |
| go version | `go version go1.27.1 windows/amd64` |
| go env | `{'GOOS': 'windows', 'GOARCH': 'amd64', 'CGO_ENABLED': '0', 'GOWORK': 'off'}` |
| python | `3.12.8` |
| harness elapsed_ms | `140842.1` |
| harness sha256 | `ee0a72c768aaf2665bcfd2b7919137a94c762fc5157e90a9c1764c59fbcea75d` |

## Pre-registered gates

| gate | measured | status |
|---|---|---|
| tests: top-level passed / total | 17 / 17 | PASS |
| tests: subtests passed / total | 80 / 80 | PASS |
| tests: failed / skipped / not terminal | 0 / 0 / 0 | PASS |
| go test exit code | 0 | PASS |
| benchmarks: 5 samples each | ReplayChain=5, VerifyMemberSignature=5, AppendRecord=5 | PASS |
| license check | `license: 737 modules checked, 11459 source files scanned for the AGPL, 0 denied, 0 to review` (exit 0) | PASS |
| go.mod/go.sum unchanged vs base | `[]` | PASS |
| clean tree (`dirty=false`) | `False` | PASS |

## Contract test receipt

All top-level tests (the contract inventory fixed in the pre-registration):

| top-level test | status | elapsed_s |
|---|---|---:|
| `TestAdminFlagsDoNotGrantGovernanceAuthority` | pass | 0.0600 |
| `TestCrossOrgIsolation` | pass | 0.0400 |
| `TestDeterministicHashesAcrossDatabases` | pass | 0.1000 |
| `TestEmergencyPauseBoundsAndAbuse` | pass | 0.0800 |
| `TestGenesisBoundaryValuesAccepted` | pass | 0.0300 |
| `TestGenesisValidation` | pass | 0.0700 |
| `TestGovernanceStateSurvivesReopen` | pass | 0.0900 |
| `TestMultiPartyTimelockedParamChange` | pass | 0.0400 |
| `TestOutcomeBoundaryExactness` | pass | 0 |
| `TestProposalValidation` | pass | 0.1300 |
| `TestQueueExecuteStalenessAndDoubleExecution` | pass | 0.0700 |
| `TestRecordCapsAndTimeMath` | pass | 0 |
| `TestReplayRejectsTamperedChains` | pass | 0.0500 |
| `TestRequestsRequireValidatedOrgPrincipal` | pass | 0.0200 |
| `TestStoreContractAndConcurrency` | pass | 0.0600 |
| `TestUseMountsAndShutdown` | pass | 0.0400 |
| `TestVoteValidationAndWeightedOutcomes` | pass | 0.0600 |

Table-driven subtest groups (each subtest is a named case in the committed test source; positive and negative cases are both counted here):

| test function | subtests | passed | failed | skipped |
|---|---:|---:|---:|---:|
| `TestProposalValidation` | 16 | 16 | 0 | 0 |
| `TestOutcomeBoundaryExactness` | 5 | 5 | 0 | 0 |
| `TestEmergencyPauseBoundsAndAbuse` | 9 | 9 | 0 | 0 |
| `TestReplayRejectsTamperedChains` | 17 | 17 | 0 | 0 |
| `TestGenesisValidation` | 33 | 33 | 0 | 0 |

## Benchmark results (measured, `-cpu=1`, `-count=5`)

| benchmark | samples | median ns/op | min ns/op | max ns/op | ops/s (from median) | median B/op | median allocs/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| `BenchmarkReplayChain` | 5 | 700419.00 | 698220.00 | 908357.00 | 1427.72 | 27638.0 | 229 |
| `BenchmarkVerifyMemberSignature` | 5 | 78191.00 | 77797.00 | 80206.00 | 12789.20 | 272.0 | 3 |
| `BenchmarkAppendRecord` | 5 | 3761.00 | 3522.00 | 4430.00 | 265886.73 | 688.0 | 9 |

Raw sample lines are preserved in `raw_results.json` under `benchmarks.benchmarks.<name>.raw_samples`.

## Five-dimension scorecard

| dimension | metric | measured / declared value | status |
|---|---|---|---|
| **Cost** | treasury custody / treasury writes / on-chain gas / token reward | none exist in v1; no funds move | NOT_APPLICABLE_BY_DESIGN |
| **Cost** | local verifier compute for 1,000 replays (illustrative host rate $0.04/vCPU-hr) | 0.700419 CPU-s = $7.782e-06 | MEASURED (derived from median replay; assumption stated) |
| **Performance** | `ReplayChain` (7-record chain incl. Ed25519 checks) | 700419.00 ns/op median, 1427.72 ops/s | MEASURED (CPU, local host) |
| **Performance** | `VerifyMemberSignature` | 78191.00 ns/op median, 12789.20 ops/s | MEASURED (CPU, local host) |
| **Performance** | `AppendRecord` | 3761.00 ns/op median, 265886.73 ops/s | MEASURED (CPU, local host) |
| **Performance** | end-to-end multi-party timelocked change test | 0.0400 s | MEASURED (test wall time) |
| **Trust** | test contract pass rate (top-level + subtests) | 97 / 97 passed; 0 failed; 0 skipped | MEASURED |
| **Trust** | proposal/vote/quorum/timelock/emergency abuse rejections | asserted case-by-case in committed tests; all named cases pass | MEASURED BY TEST CONTRACT |
| **Trust** | tampered/rehashed/reordered/forged record chains rejected by `Replay` | all `TestReplayRejectsTamperedChains` subtests pass; genuine chains replay valid | MEASURED BY TEST CONTRACT |
| **Decentralization** | admin headers grant no DAO authority; validated org principal required | `TestAdminFlagsDoNotGrantGovernanceAuthority`, `TestRequestsRequireValidatedOrgPrincipal` pass | MEASURED BY TEST CONTRACT |
| **Decentralization** | offline replay depends on no Hanzo-operated service | `Replay` is pure Go with exported record views; no network or store call | DESIGN FACT (code-reviewed) |
| **Sovereignty** | export / reopen / deterministic replay / org isolation | `TestGovernanceStateSurvivesReopen`, `TestDeterministicHashesAcrossDatabases`, `TestCrossOrgIsolation` pass | MEASURED BY TEST CONTRACT |
| **Sovereignty** | fork without admin override; versioned profile; Apache-2.0/MIT repo | documented in `SPEC.md` section 11; no new external dependencies | DOCUMENTED / MEASURED |

## What remains unproven / limits (declared before the run)

- **Not production authorization.** Independent security review of timelock/quorum/replay/storage/emergency logic and explicit governance approval are required before production authority or real funds.
- **No external anchoring.** The service operator chooses timestamps and availability and can censor calls or rewrite the unsigned envelope chain with backdated timestamps into a different internally consistent history. Publish `genesisHash`/`headHash` externally and obtain an independent audit if that threat matters.
- **No treasury custody or treasury writes** are implemented; treasury disbursement governance and emergency treasury constraints remain outside v1 and are unmeasured.
- **No network consensus, multi-replica failover, on-chain verification, gas cost, privacy, key recovery, delegation, flash-loan or post-quantum claim** is made. The local store concurrency test is single-process SQLite only.
- **No hardware attestation, economic bond, ZK proof or whole-AI-output proof** is involved; this is a governance and record-replay contract, and cryptographic proofs, hardware attestations and economic incentives are not conflated.
- **The five dimensions are not a token-cost claim.** There is no token sale or settlement; the only cost number is an explicitly labeled compute estimate derived from the median replay benchmark.
- **AI assistance.** This implementation and harness were prepared by an AI assistant. It does not redefine voting rules, authorize treasury spending, or declare its own experiments valid; maintainers and independent reviewers decide acceptance.

## Reproduce

```bash
# from the repository root, on a clean tree
CGO_ENABLED=0 GOWORK=off python scripts/governance_prereg.py --out-dir <temp-dir>
# generated files: <temp-dir>/raw_results.json and <temp-dir>/scorecard.md
CGO_ENABLED=0 GOWORK=off go test -count=1 -v ./apps/governance
CGO_ENABLED=0 GOWORK=off go test -run '^$' -bench '^Benchmark(ReplayChain|VerifyMemberSignature|AppendRecord)$' -benchmem -benchtime=1s -cpu=1 -count=5 ./apps/governance
CGO_ENABLED=0 GOWORK=off go run ./cmd/license ./cmd/cloud ./plugin/...
```
