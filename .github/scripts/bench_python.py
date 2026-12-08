#!/usr/bin/env python3
"""Python 境界・ネイティブ Rust 戦略のスループット計測スクリプト（EK-TEST-002 用）。"""

from __future__ import annotations

import argparse
import json
import statistics
import time
import tracemalloc
from pathlib import Path

import event_kernel as ek
from event_kernel import finance as ek_fin


def _bench_case(
    label: str,
    event_count: int,
    runs: int,
    threshold: float,
    fn,
) -> dict[str, object]:
    rates: list[float] = []
    elapsed_ms_list: list[float] = []
    peak_kb_list: list[float] = []

    for _ in range(runs):
        tracemalloc.start()
        t0 = time.perf_counter()
        processed = fn(event_count)
        dt = time.perf_counter() - t0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        rates.append(processed / max(dt, 1e-9))
        elapsed_ms_list.append(dt * 1000.0)
        peak_kb_list.append(peak_bytes / 1024.0)

    median_rate = statistics.median(rates)
    median_ms = statistics.median(elapsed_ms_list)
    median_peak_kb = statistics.median(peak_kb_list)
    met = median_rate >= threshold
    print(
        f"[{label}] median: {median_rate:,.0f} events/s "
        f"(elapsed={median_ms:.2f}ms, py_peak={median_peak_kb:.1f}KB, "
        f"threshold>={threshold:,.0f}: {'met' if met else 'not met'})"
    )
    return {
        "label": label,
        "events": event_count,
        "runs": runs,
        "median_events_per_sec": round(median_rate, 2),
        "median_elapsed_ms": round(median_ms, 2),
        "py_peak_kb": round(median_peak_kb, 2),
        "threshold_events_per_sec": threshold,
        "nfr_03_met": met,
        "last_hash": "-",
    }


def _run_py_on_event(n: int) -> int:
    class _Strat:
        def on_event(self, _ctx: ek.StrategyContext, _ev: ek.EventRecordView) -> int:
            return 0

    ts = list(range(1, n + 1))
    cfg = ek.KernelConfig(history_ring_len=64, arena_size=256)
    with ek.Kernel(cfg, [ek.InMemoryEventFeed(ts)], ek.NullEnvironment(), _Strat()) as k:
        res = k.run()
        return res.processed_event_count


def _run_py_on_events_batch(n: int) -> int:
    class _BatchStrat:
        def on_events(self, _ctx: ek.StrategyContext, _batch: ek.EventBatchView) -> int:
            return 0

    ts = list(range(1, n + 1))
    cfg = ek.KernelConfig(history_ring_len=64, arena_size=256, strategy_batch_size=256)
    with ek.Kernel(
        cfg, [ek.InMemoryEventFeed(ts)], ek.NullEnvironment(), _BatchStrat()
    ) as k:
        res = k.run()
        return res.processed_event_count


def _run_native_noop(n: int) -> int:
    ts = list(range(1, n + 1))
    cfg = ek.KernelConfig(history_ring_len=64, arena_size=256)
    with ek.Kernel(
        cfg,
        [ek.InMemoryEventFeed(ts)],
        ek.NullEnvironment(),
        ek.NativeNoopStrategy(),
    ) as k:
        res = k.run()
        return res.processed_event_count


def _run_native_sma(n: int) -> int:
    ts = list(range(1, n + 1))
    cfg = ek.KernelConfig(
        history_ring_len=64,
        arena_size=256,
        strategy_event_mask=ek.event_type_bit(ek_fin.MarketEventType.TICK),
    )
    with ek_fin.FinanceKernel(
        cfg,
        [ek_fin.InMemoryMarketFeed(ts, stream_id=0, event_type=ek_fin.MarketEventType.TICK)],
        ek_fin.SimExecution(delay_ns=5, initial_cash=100_000),
        ek_fin.NativeSmaCrossStrategy(instrument_id=0, short_window=5, long_window=20),
    ) as fk:
        res = fk.run()
        return res.processed_event_count


def main() -> int:
    parser = argparse.ArgumentParser(description="Python 境界・ネイティブ戦略ベンチマーク")
    parser.add_argument("--json-out", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    runs = max(args.runs, 3)
    cases = [
        _bench_case("py:on_event", 20_000, runs, 50_000.0, _run_py_on_event),
        _bench_case("py:on_events(batch=256)", 50_000, runs, 200_000.0, _run_py_on_events_batch),
        _bench_case("py:NativeNoopStrategy", 200_000, runs, 1_000_000.0, _run_native_noop),
        _bench_case("py:NativeSmaCrossStrategy", 200_000, runs, 1_000_000.0, _run_native_sma),
    ]

    payload = {
        "cases": cases,
    }
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
