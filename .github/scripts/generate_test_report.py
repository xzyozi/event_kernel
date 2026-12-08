#!/usr/bin/env python3
"""JUnit XML・cargo test ログ・ベンチマーク JSON を集計し、試験成績書（report.md）を生成する。"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path


@dataclass
class RustSuiteSummary:
    passed: int
    failed: int
    ignored: int
    measured: int
    filtered: int


@dataclass
class PyTestCase:
    classname: str
    name: str
    time_s: float
    status: str  # PASSED | FAILED | ERROR | SKIPPED
    message: str = ""


def _run_cmd(args: list[str]) -> str:
    try:
        out = subprocess.check_output(args, stderr=subprocess.DEVNULL, text=True)
        return out.strip()
    except Exception:
        return "unknown"


def collect_metadata() -> dict[str, str]:
    now_utc = datetime.now(timezone.utc)
    now_jst = now_utc.astimezone(timezone(timedelta(hours=9)))
    git_sha = os.environ.get("GITHUB_SHA") or _run_cmd(["git", "rev-parse", "--short=12", "HEAD"])
    if len(git_sha) > 12:
        git_sha = git_sha[:12]
    git_ref = (
        os.environ.get("GITHUB_REF_NAME")
        or _run_cmd(["git", "rev-parse", "--abbrev-ref", "HEAD"])
    )
    rustc_ver = _run_cmd(["rustc", "--version"])
    py_ver = f"Python {platform.python_version()}"
    os_info = f"{platform.system()} {platform.release()} ({platform.machine()})"
    cpu_cnt = os.cpu_count() or 0
    if cpu_cnt > 0:
        os_info = f"{os_info}, {cpu_cnt} vCPU"
    return {
        "RUN_DATE": now_jst.strftime("%Y-%m-%d"),
        "RUN_TIMESTAMP": f"{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')} / {now_jst.strftime('%Y-%m-%d %H:%M:%S JST')}",
        "GIT_REF": git_ref,
        "GIT_SHA": git_sha,
        "OS_INFO": os_info,
        "TOOLCHAIN_INFO": f"{rustc_ver} / {py_ver}",
    }


def parse_rust_log(path: Path | None) -> tuple[list[RustSuiteSummary], int, int, int]:
    if path is None or not path.exists():
        return ([], 0, 0, 0)
    pattern = re.compile(
        r"test result: (?:ok|FAILED)\.\s+(\d+) passed;\s+(\d+) failed;\s+(\d+) ignored;\s+(\d+) measured;\s+(\d+) filtered out"
    )
    suites: list[RustSuiteSummary] = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = pattern.search(line)
        if m:
            s = RustSuiteSummary(
                passed=int(m.group(1)),
                failed=int(m.group(2)),
                ignored=int(m.group(3)),
                measured=int(m.group(4)),
                filtered=int(m.group(5)),
            )
            if s.passed + s.failed + s.ignored > 0:
                suites.append(s)
    total_passed = sum(s.passed for s in suites)
    total_failed = sum(s.failed for s in suites)
    total_ignored = sum(s.ignored for s in suites)
    return (suites, total_passed, total_failed, total_ignored)


def parse_junit_xml(path: Path | None) -> tuple[list[PyTestCase], int, int, int]:
    if path is None or not path.exists():
        return ([], 0, 0, 0)
    tree = ET.parse(path)
    root = tree.getroot()
    cases: list[PyTestCase] = []
    for tc in root.iter("testcase"):
        classname = tc.attrib.get("classname", "")
        name = tc.attrib.get("name", "")
        time_s = float(tc.attrib.get("time", "0") or "0")
        failure = tc.find("failure")
        error = tc.find("error")
        skipped = tc.find("skipped")
        if failure is not None:
            status = "FAILED"
            msg = failure.attrib.get("message", "")
        elif error is not None:
            status = "ERROR"
            msg = error.attrib.get("message", "")
        elif skipped is not None:
            status = "SKIPPED"
            msg = skipped.attrib.get("message", "")
        else:
            status = "PASSED"
            msg = ""
        cases.append(PyTestCase(classname=classname, name=name, time_s=time_s, status=status, message=msg))
    passed = sum(1 for c in cases if c.status == "PASSED")
    failed = sum(1 for c in cases if c.status in ("FAILED", "ERROR"))
    skipped = sum(1 for c in cases if c.status == "SKIPPED")
    return (cases, passed, failed, skipped)


def load_json_opt(path: Path | None) -> dict | None:
    if path is None or not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def format_bench_table(
    bench: dict | None,
    py_bench: dict | None,
    baseline: dict | None,
) -> tuple[str, int, int, int, list[dict]]:
    rust_cases = bench.get("cases", []) if bench else []
    py_cases = py_bench.get("cases", []) if py_bench else []
    if not rust_cases and not py_cases:
        return ("_ベンチマーク結果はありません。_", 0, 0, 0, [])

    default_rust_threshold = float(bench.get("threshold_events_per_sec", 10_000_000)) if bench else 10_000_000.0
    base_map: dict[str, float] = {}
    if baseline and baseline.get("cases"):
        for c in baseline["cases"]:
            base_map[str(c["label"])] = float(c["median_events_per_sec"])

    lines = [
        "| ケース | 閾値 | 今回実測 (median) | 前回基準 | 前回比 | 補足 (ハッシュ / Pythonピークメモリ) | 判定 |",
        "| :--- | :---: | :---: | :---: | :---: | :--- | :---: |",
    ]
    total = 0
    met = 0
    unmet = 0
    combined: list[dict] = []

    for c in [*rust_cases, *py_cases]:
        total += 1
        label = str(c["label"])
        val = float(c["median_events_per_sec"])
        threshold = float(c.get("threshold_events_per_sec", default_rust_threshold))
        ok = bool(c.get("nfr_03_met", val >= threshold))
        if ok:
            met += 1
            judge = "PASS"
        else:
            unmet += 1
            judge = "FAIL"

        if label in base_map and base_map[label] > 0:
            prev = base_map[label]
            diff_pct = ((val - prev) / prev) * 100.0
            prev_str = f"{prev:,.0f} events/s"
            diff_str = f"{diff_pct:+.2f}%"
            if diff_pct <= -10.0:
                diff_str = f"{diff_str} (注意)"
        else:
            prev_str = "-"
            diff_str = "-"

        if "py_peak_kb" in c:
            note = f"elapsed={c.get('median_elapsed_ms', '-')}ms, py_peak={c['py_peak_kb']}KB"
        else:
            note = f"`{c.get('last_hash', '-')}`"

        lines.append(
            f"| `{label}` | `>= {threshold:,.0f} events/s` | **{val:,.0f} events/s** | {prev_str} | {diff_str} | {note} | **{judge}** |"
        )
        combined.append(c)

    return ("\n".join(lines), total, met, unmet, combined)


def format_rust_details(suites: list[RustSuiteSummary]) -> str:
    if not suites:
        return "_Rust テスト結果はありません。_"
    rows = [
        "<details>",
        f"<summary>Rust テストバイナリ別集計（全 {len(suites)} スイート）</summary>",
        "",
        "| # | Passed | Failed | Ignored |",
        "| :---: | :---: | :---: | :---: |",
    ]
    for idx, s in enumerate(suites, start=1):
        rows.append(f"| {idx} | {s.passed} | {s.failed} | {s.ignored} |")
    rows.extend(["", "</details>"])
    return "\n".join(rows)


def format_py_details(cases: list[PyTestCase]) -> str:
    if not cases:
        return "_Python テスト結果はありません。_"
    rows = [
        "<details>",
        f"<summary>Python テスト全 {len(cases)} 件明細（クリックで展開）</summary>",
        "",
        "| テスト名 | 所要時間 (s) | 結果 |",
        "| :--- | :---: | :---: |",
    ]
    for c in cases:
        full_name = f"{c.classname}::{c.name}" if c.classname else c.name
        rows.append(f"| `{full_name}` | {c.time_s:.3f} | **{c.status}** |")
    rows.extend(["", "</details>"])
    return "\n".join(rows)


def format_failures(
    rust_failed: int,
    py_cases: list[PyTestCase],
    bench_unmet: int,
) -> str:
    failed_py = [c for c in py_cases if c.status in ("FAILED", "ERROR")]
    if rust_failed == 0 and not failed_py and bench_unmet == 0:
        return "失敗ケース・閾値未達ケースはありません（すべて **PASS**）。"
    lines = ["以下の失敗・未達が検出されました：", ""]
    if rust_failed > 0:
        lines.append(f"- **Rust テスト失敗**: {rust_failed} 件")
    if bench_unmet > 0:
        lines.append(f"- **ベンチマーク `NFR-03` 未達**: {bench_unmet} 件")
    for c in failed_py:
        lines.append(f"- **Python テスト失敗**: `{c.classname}::{c.name}` ({c.message})")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="試験成績書（report.md）生成スクリプト")
    parser.add_argument("--template", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rust-log", type=Path, default=None)
    parser.add_argument("--pytest-xml", type=Path, default=None)
    parser.add_argument("--bench-json", type=Path, default=None)
    parser.add_argument("--py-bench-json", type=Path, default=None)
    parser.add_argument("--baseline-json", type=Path, default=None)
    parser.add_argument("--update-baseline", action="store_true")
    parser.add_argument("--summary-out", type=Path, default=None)
    parser.add_argument("--version", default="1.0")
    args = parser.parse_args()

    meta = collect_metadata()
    suites, r_pass, r_fail, r_ign = parse_rust_log(args.rust_log)
    py_cases, py_pass, py_fail, py_skip = parse_junit_xml(args.pytest_xml)
    bench = load_json_opt(args.bench_json)
    py_bench = load_json_opt(args.py_bench_json)
    baseline = load_json_opt(args.baseline_json)

    bench_table, b_total, b_met, b_unmet, combined_cases = format_bench_table(
        bench, py_bench, baseline
    )

    rust_total = r_pass + r_fail + r_ign
    py_total = py_pass + py_fail + py_skip

    rust_status = "PASS" if (rust_total > 0 and r_fail == 0) else ("N/A" if rust_total == 0 else "FAIL")
    py_status = "PASS" if (py_total > 0 and py_fail == 0) else ("N/A" if py_total == 0 else "FAIL")
    bench_status = "PASS" if (b_total > 0 and b_unmet == 0) else ("N/A" if b_total == 0 else "FAIL")
    overall = "PASS" if (r_fail == 0 and py_fail == 0 and b_unmet == 0 and (rust_total + py_total + b_total) > 0) else "FAIL"

    replacements = {
        "REPORT_VERSION": args.version,
        "OVERALL_STATUS": overall,
        "RUST_TOTAL": str(rust_total),
        "RUST_PASSED": str(r_pass),
        "RUST_FAILED": str(r_fail),
        "RUST_IGNORED": str(r_ign),
        "RUST_STATUS": rust_status,
        "PY_TOTAL": str(py_total),
        "PY_PASSED": str(py_pass),
        "PY_FAILED": str(py_fail),
        "PY_SKIPPED": str(py_skip),
        "PY_STATUS": py_status,
        "BENCH_TOTAL": str(b_total),
        "BENCH_MET": str(b_met),
        "BENCH_UNMET": str(b_unmet),
        "BENCH_STATUS": bench_status,
        "BENCH_TABLE": bench_table,
        "FAILURE_EXTRACT": format_failures(r_fail, py_cases, b_unmet),
        "RUST_DETAILS": format_rust_details(suites),
        "PY_DETAILS": format_py_details(py_cases),
        **meta,
    }

    content = args.template.read_text(encoding="utf-8")
    content = re.sub(
        r'^version:\s*"[^"]+"',
        f'version: "{args.version}"',
        content,
        flags=re.MULTILINE,
    )
    content = re.sub(
        r'^updated_at:\s*"[^"]+"',
        f'updated_at: "{meta["RUN_DATE"]}"',
        content,
        flags=re.MULTILINE,
    )
    content = content.replace("相対パス: ../../", "相対パス: ../")
    content = content.replace(
        "相対パス: ../EK-TEST-001_テスト計画・結果報告書.md",
        "相対パス: ./EK-TEST-001_テスト計画・結果報告書.md",
    )
    for key, value in replacements.items():
        content = content.replace(f"{{{{{key}}}}}", value)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(content, encoding="utf-8")

    if args.summary_out is not None:
        with args.summary_out.open("a", encoding="utf-8") as fh:
            fh.write(content + "\n")

    if args.update_baseline and args.baseline_json is not None and combined_cases and b_unmet == 0:
        args.baseline_json.parent.mkdir(parents=True, exist_ok=True)
        baseline_payload = {
            "updated_at": meta["RUN_TIMESTAMP"],
            "git_sha": meta["GIT_SHA"],
            "threshold_events_per_sec": bench.get("threshold_events_per_sec", 10_000_000)
            if bench
            else 10_000_000,
            "cases": combined_cases,
        }
        args.baseline_json.write_text(
            json.dumps(baseline_payload, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

    return 0 if overall == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
