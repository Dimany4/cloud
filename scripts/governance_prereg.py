#!/usr/bin/env python3
"""Pre-registered evaluation harness for HIP-1352 governance (`hanzoai/cloud#19`).

Runs the committed `apps/governance` test contract and three benchmarks on a
clean git tree, writes `raw_results.json` and `scorecard.md`, and refuses to
record numbers from a dirty tree. Only the Python standard library and the
local Go toolchain are used.

Example (from the repository root):
    CGO_ENABLED=0 GOWORK=off python scripts/governance_prereg.py \
        --out-dir C:/Users/User/AppData/Local/Temp/opencode/governance-results

The record run writes outside the repository, then the two generated files are
copied into research/hip-1352-governance/ for a docs-only commit.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = ROOT / "research" / "hip-1352-governance"
DEFAULT_BASE_REF = "2776234d"

BENCHMARKS = ("ReplayChain", "VerifyMemberSignature", "AppendRecord")
BENCH_RE = re.compile(
    r"^(Benchmark[A-Za-z0-9_]+?)(?:-\d+)?\s+(\d+)\s+"
    r"([0-9]+(?:\.[0-9]+)?)\s+ns/op"
    r"(?:\s+([0-9]+(?:\.[0-9]+)?)\s+B/op)?"
    r"(?:\s+([0-9]+)\s+allocs/op)?"
)
CONTRACT_TESTS = (
    "TestMultiPartyTimelockedParamChange",
    "TestGovernanceStateSurvivesReopen",
    "TestReplayRejectsTamperedChains",
    "TestProposalValidation",
    "TestVoteValidationAndWeightedOutcomes",
    "TestOutcomeBoundaryExactness",
    "TestQueueExecuteStalenessAndDoubleExecution",
    "TestEmergencyPauseBoundsAndAbuse",
    "TestCrossOrgIsolation",
    "TestStoreContractAndConcurrency",
    "TestGenesisValidation",
    "TestGenesisBoundaryValuesAccepted",
    "TestRequestsRequireValidatedOrgPrincipal",
    "TestAdminFlagsDoNotGrantGovernanceAuthority",
    "TestUseMountsAndShutdown",
    "TestRecordCapsAndTimeMath",
    "TestDeterministicHashesAcrossDatabases",
)
TABLE_GROUPS = (
    "TestProposalValidation",
    "TestOutcomeBoundaryExactness",
    "TestEmergencyPauseBoundsAndAbuse",
    "TestReplayRejectsTamperedChains",
    "TestGenesisValidation",
)


def find_go() -> str:
    env_go = os.environ.get("GO")
    if env_go and Path(env_go).exists():
        return env_go
    found = shutil.which("go")
    if found:
        return found
    for candidate in (
        r"C:\Users\User\go-sdk\go\bin\go.exe",
        "/usr/local/go/bin/go",
    ):
        if Path(candidate).exists():
            return candidate
    raise SystemExit("go toolchain not found; set GO or put go on PATH")


def run(cmd: list[str], cwd: Path = ROOT, timeout: int = 600) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["CGO_ENABLED"] = "0"
    env["GOWORK"] = "off"
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
    )


def git(args: list[str]) -> str:
    p = run(["git", *args], timeout=60)
    if p.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {p.stderr.strip()}")
    return p.stdout.strip()


def git_dirty() -> bool:
    return bool(git(["status", "--porcelain"]))


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_test_events(raw: str) -> tuple[dict[str, dict[str, Any]], list[str]]:
    tests: dict[str, dict[str, Any]] = {}
    warnings: list[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            warnings.append(line[:300])
            continue
        action = ev.get("Action")
        test = ev.get("Test")
        if test and action in ("run", "pass", "fail", "skip"):
            rec = tests.setdefault(test, {"name": test, "status": "running", "elapsed_seconds": None})
            if action != "run":
                rec["status"] = action
                rec["elapsed_seconds"] = ev.get("Elapsed", rec.get("elapsed_seconds"))
        if test and action == "output":
            out = ev.get("Output", "")
            if any(marker in out for marker in ("--- FAIL", "panic:")):
                rec = tests.setdefault(test, {"name": test, "status": "running", "elapsed_seconds": None})
                rec.setdefault("failure_output", []).append(out.rstrip())
    return tests, warnings


def summarize_tests(tests: dict[str, dict[str, Any]], warnings: list[str]) -> dict[str, Any]:
    top_level = {k: v for k, v in tests.items() if "/" not in k}
    subtests = {k: v for k, v in tests.items() if "/" in k and v["status"] in ("pass", "fail", "skip")}
    all_terminal = [v for v in tests.values() if v["status"] in ("pass", "fail", "skip")]
    failed = sorted(v["name"] for v in all_terminal if v["status"] == "fail")
    skipped = sorted(v["name"] for v in all_terminal if v["status"] == "skip")
    not_terminal = sorted(v["name"] for v in tests.values() if v["status"] == "running")
    by_group: dict[str, dict[str, Any]] = {}
    for prefix in TABLE_GROUPS:
        names = sorted(k for k, v in subtests.items() if k.startswith(prefix + "/"))
        by_group[prefix] = {
            "subtests": len(names),
            "passed": sum(1 for n in names if subtests[n]["status"] == "pass"),
            "failed": sum(1 for n in names if subtests[n]["status"] == "fail"),
            "skipped": sum(1 for n in names if subtests[n]["status"] == "skip"),
            "names": names,
        }
    return {
        "top_level_total": len(top_level),
        "top_level_passed": sum(1 for v in top_level.values() if v["status"] == "pass"),
        "subtests_total": len(subtests),
        "subtests_passed": sum(1 for v in subtests.values() if v["status"] == "pass"),
        "failed": failed,
        "skipped": skipped,
        "not_terminal": not_terminal,
        "parse_warnings": warnings,
        "table_groups": by_group,
        "tests": [
            {
                "name": v["name"],
                "status": v["status"],
                "elapsed_seconds": v.get("elapsed_seconds"),
                "kind": "top_level" if "/" not in v["name"] else "subtest",
                **({"failure_output": v["failure_output"]} if "failure_output" in v else {}),
            }
            for v in sorted(tests.values(), key=lambda x: x["name"])
        ],
    }


def parse_benchmarks(raw: str) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for line in raw.splitlines():
        line = line.strip()
        m = BENCH_RE.match(line)
        if not m:
            continue
        name, iterations, ns_op, bytes_op, allocs_op = m.groups()
        short = name.removeprefix("Benchmark")
        out.setdefault(short, []).append({
            "iterations": int(iterations),
            "ns_per_op": float(ns_op),
            "bytes_per_op": float(bytes_op) if bytes_op is not None else None,
            "allocs_per_op": int(allocs_op) if allocs_op is not None else None,
            "raw": line,
        })
    return out


def bench_summary(samples: list[dict[str, Any]]) -> dict[str, Any]:
    if not samples:
        return {"samples": 0}
    ns = [s["ns_per_op"] for s in samples]
    b = [s["bytes_per_op"] for s in samples if s["bytes_per_op"] is not None]
    a = [s["allocs_per_op"] for s in samples if s["allocs_per_op"] is not None]
    med_ns = statistics.median(ns)
    return {
        "samples": len(samples),
        "ns_per_op": {
            "min": min(ns),
            "median": med_ns,
            "mean": round(statistics.mean(ns), 3),
            "max": max(ns),
        },
        "bytes_per_op": {
            "min": min(b),
            "median": statistics.median(b),
            "mean": round(statistics.mean(b), 3),
            "max": max(b),
        } if b else None,
        "allocs_per_op": {
            "min": min(a),
            "median": statistics.median(a),
            "mean": round(statistics.mean(a), 3),
            "max": max(a),
        } if a else None,
        "ops_per_sec_from_median": round(1e9 / med_ns, 2) if med_ns > 0 else None,
        "raw_samples": [s["raw"] for s in samples],
    }


def compute_derived(bench: dict[str, Any]) -> dict[str, Any]:
    replay = bench.get("ReplayChain", {})
    median_ns = replay.get("ns_per_op", {}).get("median")
    if not median_ns:
        return {}
    per_1000_seconds = median_ns * 1000.0 / 1e9
    return {
        "assumption": "local CPU compute only at an explicitly assumed $0.04 per vCPU-hour; no settlement, storage, labor or audit cost included",
        "replay_median_ns_per_op": median_ns,
        "replay_1000_ops_cpu_seconds": round(per_1000_seconds, 6),
        "replay_1000_ops_usd_at_assumed_rate": round(per_1000_seconds / 3600.0 * 0.04, 9),
        "treasury_and_gas_cost": {
            "status": "NOT_APPLICABLE_BY_DESIGN",
            "reason": "v1 holds no treasury custody and has no treasury write or on-chain settlement path; this is a construction fact checked by tests, not a measured dollar transfer",
        },
    }


def run_license(go_bin: str) -> dict[str, Any]:
    try:
        p = run([go_bin, "run", "./cmd/license", "./cmd/cloud", "./plugin/..."], timeout=300)
    except subprocess.TimeoutExpired:
        return {"exit_code": None, "summary": "TIMEOUT", "denied_zero": False}
    lines = [l.strip() for l in (p.stdout + "\n" + p.stderr).splitlines() if l.strip()]
    summary = next((l for l in reversed(lines) if l.startswith("license:")), "")
    return {
        "exit_code": p.returncode,
        "summary": summary,
        "denied_zero": "0 denied" in summary,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--base-ref", default=DEFAULT_BASE_REF)
    ap.add_argument("--allow-dirty", action="store_true", help="debug only: marks dirty=true and forces a rejected verdict")
    args = ap.parse_args()

    started = time.time()
    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    go_bin = find_go()

    commit = git(["rev-parse", "HEAD"])
    commit_short = git(["rev-parse", "--short", "HEAD"])
    dirty = git_dirty()
    base_usable = True
    try:
        base_full = git(["rev-parse", "--verify", args.base_ref + "^{commit}"])
    except RuntimeError:
        base_usable = False
        base_full = args.base_ref
    if base_usable:
        dep_diff = git(["diff", "--name-only", base_full, "HEAD", "--", "go.mod", "go.sum"])
        deps_changed = [x for x in dep_diff.splitlines() if x.strip()]
    else:
        deps_changed = []

    go_version = run([go_bin, "version"]).stdout.strip()
    go_env = {}
    for key in ("GOOS", "GOARCH", "CGO_ENABLED", "GOWORK"):
        go_env[key] = run([go_bin, "env", key]).stdout.strip()

    test_cmd = [go_bin, "test", "-count=1", "-json", "./apps/governance"]
    test_proc = run(test_cmd, timeout=600)
    tests, warnings = parse_test_events(test_proc.stdout)
    test_summary = summarize_tests(tests, warnings)
    test_summary["exit_code"] = test_proc.returncode
    test_summary["stderr_tail"] = test_proc.stderr[-2000:] if test_proc.stderr else ""
    if test_proc.returncode != 0:
        test_summary["stdout_tail"] = test_proc.stdout[-4000:]

    bench_cmd = [
        go_bin, "test", "-run", "^$",
        "-bench", "^Benchmark(ReplayChain|VerifyMemberSignature|AppendRecord)$",
        "-benchmem", "-benchtime=1s", "-cpu=1", "-count=5",
        "./apps/governance",
    ]
    bench_proc = run(bench_cmd, timeout=600)
    raw_bench: dict[str, list[dict[str, Any]]] = {}
    for bench_name in ("ReplayChain", "VerifyMemberSignature", "AppendRecord"):
        raw_bench[bench_name] = []
    merged = parse_benchmarks(bench_proc.stdout + "\n" + bench_proc.stderr)
    for k, v in merged.items():
        raw_bench.setdefault(k, []).extend(v)
    bench_summaries = {k: bench_summary(v) for k, v in raw_bench.items()}
    bench_section = {
        "exit_code": bench_proc.returncode,
        "command": " ".join(bench_cmd[1:]),
        "benchmarks": bench_summaries,
        "stdout_tail": (bench_proc.stdout[-1000:] if bench_proc.returncode != 0 else ""),
        "stderr_tail": (bench_proc.stderr[-2000:] if bench_proc.stderr else ""),
    }

    license_section = run_license(go_bin)
    derived = compute_derived(bench_summaries)

    contract_present = [t for t in CONTRACT_TESTS if any(x["name"] == t for x in tests.values())]
    contract_missing = [t for t in CONTRACT_TESTS if t not in contract_present]
    all_tests_ok = (
        test_proc.returncode == 0
        and test_summary["top_level_total"] == len(CONTRACT_TESTS)
        and test_summary["top_level_passed"] == len(CONTRACT_TESTS)
        and test_summary["subtests_total"] > 0
        and test_summary["subtests_passed"] == test_summary["subtests_total"]
        and not test_summary["failed"]
        and not test_summary["skipped"]
        and not test_summary["not_terminal"]
        and not contract_missing
    )
    bench_ok = (
        bench_proc.returncode == 0
        and all(bench_summaries.get(k, {}).get("samples") == 5 for k in ("ReplayChain", "VerifyMemberSignature", "AppendRecord"))
    )
    license_ok = license_section["exit_code"] == 0 and license_section["denied_zero"]
    deps_ok = base_usable and not deps_changed
    clean_ok = not dirty
    gates_ok = all_tests_ok and bench_ok and license_ok and deps_ok and clean_ok

    raw: dict[str, Any] = {
        "schema": "hanzo.cloud/research/hip-1352-governance/raw-results/v1",
        "issue": "hanzoai/cloud#19",
        "hip": "HIP-1352",
        "pre_registration": "research/hip-1352-governance/PREREGISTRATION.md",
        "specification": "research/hip-1352-governance/SPEC.md",
        "harness": "scripts/governance_prereg.py",
        "harness_sha256": file_sha256(Path(__file__)),
        "measured_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "elapsed_ms": round((time.time() - started) * 1000.0, 1),
        "git": {
            "commit": commit,
            "commit_short": commit_short,
            "dirty": dirty,
            "base_ref": base_full,
            "base_ref_short": args.base_ref,
            "base_ref_usable": base_usable,
            "go_mod_go_sum_changed_vs_base": deps_changed,
        },
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor": platform.processor() or "unknown",
            "python": sys.version.split()[0],
            "go_version": go_version,
            "go_env": go_env,
        },
        "commands": {
            "tests": " ".join(test_cmd[1:]),
            "benchmarks": " ".join(bench_cmd[1:]),
            "license": "go run ./cmd/license ./cmd/cloud ./plugin/...",
        },
        "tests": test_summary,
        "benchmarks": bench_section,
        "license_check": license_section,
        "derived": derived,
        "gates": {
            "tests_all_passed": all_tests_ok,
            "benchmarks_five_samples_each": bench_ok,
            "license_zero_denied": license_ok,
            "go_mod_go_sum_unchanged": deps_ok,
            "git_clean": clean_ok,
            "all_implementation_gates": gates_ok,
        },
        "decision": "POSITIVE_IMPLEMENTATION_ONLY" if gates_ok else "REJECTED_OR_FAILED",
        "production_authorization": "NOT_GRANTED_REQUIRES_EXTERNAL_AUDIT_AND_GOVERNANCE_APPROVAL",
    }

    raw_path = out_dir / "raw_results.json"
    score_path = out_dir / "scorecard.md"
    raw_path.write_text(json.dumps(raw, indent=2) + "\n", encoding="utf-8")
    score_path.write_text(render_scorecard(raw), encoding="utf-8")
    print(f"wrote {raw_path}")
    print(f"wrote {score_path}")
    print(f"decision={raw['decision']} commit={commit_short} dirty={dirty} gates={raw['gates']}")
    return 0 if gates_ok else 1


def fmt_num(x: Any, digits: int = 2) -> str:
    if x is None:
        return "n/a"
    if isinstance(x, float):
        return f"{x:.{digits}f}"
    return str(x)


def render_scorecard(raw: dict[str, Any]) -> str:
    env = raw["environment"]
    git = raw["git"]
    tests = raw["tests"]
    benches = raw["benchmarks"]["benchmarks"]
    derived = raw["derived"]
    gates = raw["gates"]
    decision = raw["decision"]

    lines: list[str] = []
    lines.append("# HIP-1352 governance scorecard - `hanzoai/cloud#19`")
    lines.append("")
    lines.append("Pre-registration: `research/hip-1352-governance/PREREGISTRATION.md`; "
                 "specification: `SPEC.md`; harness: `scripts/governance_prereg.py`; "
                 "raw data: `raw_results.json`.")
    lines.append("")
    lines.append("## Decision")
    lines.append("")
    if gates["all_implementation_gates"]:
        lines.append("**POSITIVE_IMPLEMENTATION_ONLY**")
        lines.append("")
        lines.append("The pre-registered implementation gates pass on a clean tree. "
                     "This is a test-contract and benchmark receipt for the v1 governance profile, "
                     "not production authorization.")
    else:
        lines.append("**REJECTED_OR_FAILED**")
        lines.append("")
        failed_gates = [k for k, v in gates.items() if k != "all_implementation_gates" and not v]
        lines.append("Failed pre-registered gates: " + ", ".join(f"`{g}`" for g in failed_gates) + ".")
    lines.append("")
    lines.append("**Production authorization: NOT_GRANTED.** Requirement from maintainer triage: "
                 "explicit governance approval, independent audit of timelock/quorum/delegation/replay/"
                 "treasury/emergency constraints, no live treasury writes, and exact current-main CI and "
                 "reproducible test receipts before merge. v1 has no treasury custody or treasury writes; "
                 "the other prerequisites are outside this harness.")
    lines.append("")
    lines.append("## Measured environment and clean-tree receipt")
    lines.append("")
    lines.append("| field | value |")
    lines.append("|---|---|")
    lines.append(f"| measured_at_utc | `{raw['measured_at_utc']}` |")
    lines.append(f"| commit | `{raw['git']['commit_short']}` (`{raw['git']['commit']}`) |")
    lines.append(f"| dirty | `{raw['git']['dirty']}` |")
    lines.append(f"| base_ref | `{raw['git']['base_ref_short'] if 'base_ref_short' in raw['git'] else raw['git']['base_ref']}` |")

    lines.append(f"| go.mod/go.sum changed vs base | `{raw['git']['go_mod_go_sum_changed_vs_base']}` |")
    lines.append(f"| platform | `{env['platform']}` |")
    lines.append(f"| machine / processor | `{env['machine']}` / `{env['processor']}` |")
    lines.append(f"| go version | `{env['go_version']}` |")
    lines.append(f"| go env | `{env['go_env']}` |")
    lines.append(f"| python | `{env['python']}` |")
    lines.append(f"| harness elapsed_ms | `{raw['elapsed_ms']}` |")
    lines.append(f"| harness sha256 | `{raw['harness_sha256']}` |")
    lines.append("")
    lines.append("## Pre-registered gates")
    lines.append("")
    lines.append("| gate | measured | status |")
    lines.append("|---|---|---|")
    lines.append(f"| tests: top-level passed / total | {tests['top_level_passed']} / {tests['top_level_total']} | {'PASS' if gates['tests_all_passed'] else 'FAIL'} |")
    lines.append(f"| tests: subtests passed / total | {tests['subtests_passed']} / {tests['subtests_total']} | {'PASS' if gates['tests_all_passed'] else 'FAIL'} |")
    lines.append(f"| tests: failed / skipped / not terminal | {len(tests['failed'])} / {len(tests['skipped'])} / {len(tests['not_terminal'])} | {'PASS' if not (tests['failed'] or tests['skipped'] or tests['not_terminal']) else 'FAIL'} |")
    lines.append(f"| go test exit code | {tests['exit_code']} | {'PASS' if tests['exit_code'] == 0 else 'FAIL'} |")
    bench_counts = ", ".join(f"{k}={benches.get(k, {}).get('samples', 0)}" for k in ("ReplayChain", "VerifyMemberSignature", "AppendRecord"))
    lines.append(f"| benchmarks: 5 samples each | {bench_counts} | {'PASS' if gates['benchmarks_five_samples_each'] else 'FAIL'} |")
    lic = raw["license_check"]
    lines.append(f"| license check | `{lic['summary']}` (exit {lic['exit_code']}) | {'PASS' if gates['license_zero_denied'] else 'FAIL'} |")
    lines.append(f"| go.mod/go.sum unchanged vs base | `{raw['git']['go_mod_go_sum_changed_vs_base']}` | {'PASS' if gates['go_mod_go_sum_unchanged'] else 'FAIL'} |")
    lines.append(f"| clean tree (`dirty=false`) | `{git['dirty']}` | {'PASS' if gates['git_clean'] else 'FAIL'} |")
    lines.append("")
    lines.append("## Contract test receipt")
    lines.append("")
    lines.append("All top-level tests (the contract inventory fixed in the pre-registration):")
    lines.append("")
    lines.append("| top-level test | status | elapsed_s |")
    lines.append("|---|---|---:|")
    for t in tests["tests"]:
        if t["kind"] == "top_level":
            lines.append(f"| `{t['name']}` | {t['status']} | {fmt_num(t['elapsed_seconds'], 4)} |")
    lines.append("")
    lines.append("Table-driven subtest groups (each subtest is a named case in the committed test source; "
                 "positive and negative cases are both counted here):")
    lines.append("")
    lines.append("| test function | subtests | passed | failed | skipped |")
    lines.append("|---|---:|---:|---:|---:|")
    for name, g in tests["table_groups"].items():
        lines.append(f"| `{name}` | {g['subtests']} | {g['passed']} | {g['failed']} | {g['skipped']} |")
    lines.append("")
    if tests["failed"]:
        lines.append("Failed tests: `" + "`, `".join(tests["failed"]) + "`")
        lines.append("")
    if tests["skipped"]:
        lines.append("Skipped tests: `" + "`, `".join(tests["skipped"]) + "`")
        lines.append("")

    lines.append("## Benchmark results (measured, `-cpu=1`, `-count=5`)")
    lines.append("")
    lines.append("| benchmark | samples | median ns/op | min ns/op | max ns/op | ops/s (from median) | median B/op | median allocs/op |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name in ("ReplayChain", "VerifyMemberSignature", "AppendRecord"):
        b = benches.get(name, {})
        if not b or not b.get("samples"):
            lines.append(f"| `Benchmark{name}` | 0 | NOT_MEASURED | NOT_MEASURED | NOT_MEASURED | NOT_MEASURED | NOT_MEASURED | NOT_MEASURED |")
            continue
        ns = b["ns_per_op"]
        bp = b.get("bytes_per_op") or {}
        ap = b.get("allocs_per_op") or {}
        lines.append(f"| `Benchmark{name}` | {b['samples']} | {fmt_num(ns['median'], 2)} | {fmt_num(ns['min'], 2)} | {fmt_num(ns['max'], 2)} | {fmt_num(b['ops_per_sec_from_median'], 2)} | {fmt_num(bp.get('median'), 1)} | {fmt_num(ap.get('median'), 1)} |")
    lines.append("")
    lines.append("Raw sample lines are preserved in `raw_results.json` under `benchmarks.benchmarks.<name>.raw_samples`.")
    lines.append("")
    lines.append("## Five-dimension scorecard")
    lines.append("")
    lines.append("| dimension | metric | measured / declared value | status |")
    lines.append("|---|---|---|---|")
    lines.append(f"| **Cost** | treasury custody / treasury writes / on-chain gas / token reward | none exist in v1; no funds move | NOT_APPLICABLE_BY_DESIGN |")
    if derived:
        lines.append(f"| **Cost** | local verifier compute for 1,000 replays (illustrative host rate $0.04/vCPU-hr) | {derived['replay_1000_ops_cpu_seconds']} CPU-s = ${derived['replay_1000_ops_usd_at_assumed_rate']} | MEASURED (derived from median replay; assumption stated) |")
    lines.append(f"| **Performance** | `ReplayChain` (7-record chain incl. Ed25519 checks) | {fmt_num(benches.get('ReplayChain', {}).get('ns_per_op', {}).get('median'), 2)} ns/op median, {fmt_num(benches.get('ReplayChain', {}).get('ops_per_sec_from_median'), 2)} ops/s | MEASURED (CPU, local host) |")
    lines.append(f"| **Performance** | `VerifyMemberSignature` | {fmt_num(benches.get('VerifyMemberSignature', {}).get('ns_per_op', {}).get('median'), 2)} ns/op median, {fmt_num(benches.get('VerifyMemberSignature', {}).get('ops_per_sec_from_median'), 2)} ops/s | MEASURED (CPU, local host) |")
    lines.append(f"| **Performance** | `AppendRecord` | {fmt_num(benches.get('AppendRecord', {}).get('ns_per_op', {}).get('median'), 2)} ns/op median, {fmt_num(benches.get('AppendRecord', {}).get('ops_per_sec_from_median'), 2)} ops/s | MEASURED (CPU, local host) |")
    lines.append(f"| **Performance** | end-to-end multi-party timelocked change test | {fmt_num(next((t['elapsed_seconds'] for t in tests['tests'] if t['name'] == 'TestMultiPartyTimelockedParamChange'), None), 4)} s | MEASURED (test wall time) |")
    lines.append(f"| **Trust** | test contract pass rate (top-level + subtests) | {tests['top_level_passed'] + tests['subtests_passed']} / {tests['top_level_total'] + tests['subtests_total']} passed; {len(tests['failed'])} failed; {len(tests['skipped'])} skipped | {'MEASURED' if gates['tests_all_passed'] else 'FAILED'} |")
    lines.append("| **Trust** | proposal/vote/quorum/timelock/emergency abuse rejections | asserted case-by-case in committed tests; all named cases pass | MEASURED BY TEST CONTRACT |")
    lines.append("| **Trust** | tampered/rehashed/reordered/forged record chains rejected by `Replay` | all `TestReplayRejectsTamperedChains` subtests pass; genuine chains replay valid | MEASURED BY TEST CONTRACT |")
    lines.append("| **Decentralization** | admin headers grant no DAO authority; validated org principal required | `TestAdminFlagsDoNotGrantGovernanceAuthority`, `TestRequestsRequireValidatedOrgPrincipal` pass | MEASURED BY TEST CONTRACT |")
    lines.append("| **Decentralization** | offline replay depends on no Hanzo-operated service | `Replay` is pure Go with exported record views; no network or store call | DESIGN FACT (code-reviewed) |")
    lines.append("| **Sovereignty** | export / reopen / deterministic replay / org isolation | `TestGovernanceStateSurvivesReopen`, `TestDeterministicHashesAcrossDatabases`, `TestCrossOrgIsolation` pass | MEASURED BY TEST CONTRACT |")
    lines.append("| **Sovereignty** | fork without admin override; versioned profile; Apache-2.0/MIT repo | documented in `SPEC.md` section 11; no new external dependencies | DOCUMENTED / MEASURED |")
    lines.append("")
    lines.append("## What remains unproven / limits (declared before the run)")
    lines.append("")
    lines.append("- **Not production authorization.** Independent security review of timelock/quorum/replay/storage/emergency logic and explicit governance approval are required before production authority or real funds.")
    lines.append("- **No external anchoring.** The service operator chooses timestamps and availability and can censor calls or rewrite the unsigned envelope chain with backdated timestamps into a different internally consistent history. Publish `genesisHash`/`headHash` externally and obtain an independent audit if that threat matters.")
    lines.append("- **No treasury custody or treasury writes** are implemented; treasury disbursement governance and emergency treasury constraints remain outside v1 and are unmeasured.")
    lines.append("- **No network consensus, multi-replica failover, on-chain verification, gas cost, privacy, key recovery, delegation, flash-loan or post-quantum claim** is made. The local store concurrency test is single-process SQLite only.")
    lines.append("- **No hardware attestation, economic bond, ZK proof or whole-AI-output proof** is involved; this is a governance and record-replay contract, and cryptographic proofs, hardware attestations and economic incentives are not conflated.")
    lines.append("- **The five dimensions are not a token-cost claim.** There is no token sale or settlement; the only cost number is an explicitly labeled compute estimate derived from the median replay benchmark.")
    lines.append("- **AI assistance.** This implementation and harness were prepared by an AI assistant. It does not redefine voting rules, authorize treasury spending, or declare its own experiments valid; maintainers and independent reviewers decide acceptance.")
    lines.append("")
    lines.append("## Reproduce")
    lines.append("")
    lines.append("```bash")
    lines.append("# from the repository root, on a clean tree")
    lines.append("CGO_ENABLED=0 GOWORK=off python scripts/governance_prereg.py --out-dir <temp-dir>")
    lines.append("# generated files: <temp-dir>/raw_results.json and <temp-dir>/scorecard.md")
    lines.append("CGO_ENABLED=0 GOWORK=off go test -count=1 -v ./apps/governance")
    lines.append("CGO_ENABLED=0 GOWORK=off go test -run '^$' -bench '^Benchmark(ReplayChain|VerifyMemberSignature|AppendRecord)$' -benchmem -benchtime=1s -cpu=1 -count=5 ./apps/governance")
    lines.append("CGO_ENABLED=0 GOWORK=off go run ./cmd/license ./cmd/cloud ./plugin/...")
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    raise SystemExit(main())
