"""ネイティブ Rust Strategy（Python 境界往復ゼロ実行）の契約・パリティテスト。"""

from __future__ import annotations

import pyarrow as pa
import pytest

import event_kernel as ek
from event_kernel import finance as ek_fin


def test_native_noop_and_periodic_strategies_with_generic_kernel() -> None:
    """NativeNoopStrategy と NativePeriodicStrategy が Python 往復なしで動作すること。"""
    cfg = ek.KernelConfig(history_ring_len=16, arena_size=256)
    feed = ek.InMemoryEventFeed([100, 200, 300, 400], stream_id=0, event_type=10)

    with ek.Kernel(cfg, [feed], ek.NullEnvironment(), ek.NativeNoopStrategy()) as k_noop:
        res = k_noop.run()
        assert res.status == ek.StepStatus.FINISHED
        assert res.processed_event_count == 4
        assert k_noop.export_events().row_count == 0

    with pytest.raises(ValueError):
        ek.NativePeriodicStrategy(interval=0)
    with pytest.raises(ValueError):
        ek.NativePeriodicStrategy(latency_ns=-1)

    feed2 = ek.InMemoryEventFeed([100, 200, 300, 400], stream_id=0, event_type=10)
    periodic = ek.NativePeriodicStrategy(
        action_kind=1,
        latency_ns=5,
        interval=2,
        event_type_filter=10,
        payload=b"ping",
    )
    with ek.Kernel(cfg, [feed2], ek.SimExecution(delay_ns=5), periodic) as k_per:
        res2 = k_per.run()
        assert res2.status == ek.StepStatus.FINISHED
        # 4 input events + 2 periodic actions * (ActionArrival + Fill) = 8 events
        assert res2.processed_event_count == 8
        assert k_per.export_events().row_count == 2
        assert k_per.export_fills().row_count == 2


def test_native_sma_cross_strategy_parity_with_python_reference() -> None:
    """NativeSmaCrossStrategy が Python 実装の SMA クロス戦略と決定論的に完全一致すること。"""
    with pytest.raises(ValueError):
        ek_fin.NativeSmaCrossStrategy(short_window=0, long_window=4)
    with pytest.raises(ValueError):
        ek_fin.NativeSmaCrossStrategy(short_window=4, long_window=4)
    with pytest.raises(ValueError):
        ek_fin.NativeSmaCrossStrategy(short_window=2, long_window=4, order_qty=0)

    prices = [100, 100, 100, 100, 120, 140, 80, 60]

    class _TickFeed:
        def __init__(self) -> None:
            self.idx = 0

        def peek_next_timestamp(self) -> int | None:
            if self.idx >= len(prices):
                return None
            return (self.idx + 1) * 100

        def pop_next(self) -> tuple[int, int, int, int, int, bytes]:
            i = self.idx
            self.idx += 1
            pl = ek_fin.encode_tick(instrument_id=7, side=1, price=prices[i], qty=10)
            return ((i + 1) * 100, i + 1, 0, int(ek_fin.MarketEventType.TICK), 0, pl)

    class _PySmaCrossReference:
        def __init__(self) -> None:
            self.window: list[int] = []
            self.pos_side = 0

        def on_event(self, ctx: ek.StrategyContext, event: ek.EventRecordView) -> int:
            if event.event_type != int(ek_fin.MarketEventType.TICK):
                return 0
            tick = ek_fin.decode_tick(event.payload)
            if tick.instrument_id != 7:
                return 0
            self.window.append(tick.price)
            if len(self.window) > 4:
                self.window.pop(0)
            if len(self.window) < 4:
                return 0
            short_sum = sum(self.window[-2:])
            long_sum = sum(self.window)
            if short_sum * 4 > long_sum * 2 and self.pos_side <= 0:
                self.pos_side = 1
                ctx.submit_action(1, 5)
            elif short_sum * 4 < long_sum * 2 and self.pos_side >= 0:
                self.pos_side = -1
                ctx.submit_action(1, 5)
            return 0

    cfg = ek.KernelConfig(
        history_ring_len=32,
        arena_size=256,
        strategy_event_mask=ek.event_type_bit(ek_fin.MarketEventType.TICK),
    )

    native_strat = ek_fin.NativeSmaCrossStrategy(
        instrument_id=7,
        short_window=2,
        long_window=4,
        order_qty=3,
        latency_ns=5,
        action_kind=1,
    )
    with ek_fin.FinanceKernel(
        cfg,
        [_TickFeed()],
        ek_fin.SimExecution(delay_ns=5, initial_cash=50_000),
        native_strat,
    ) as fk_native:
        res_native = fk_native.run()
        native_fills = pa.RecordBatchReader.from_stream(fk_native.export_fills()).read_all().to_pydict()
        native_eq = pa.RecordBatchReader.from_stream(fk_native.export_equity()).read_all().to_pydict()
        native_digest = fk_native.export_fills().digest()

    with ek_fin.FinanceKernel(
        cfg,
        [_TickFeed()],
        ek_fin.SimExecution(delay_ns=5, initial_cash=50_000),
        _PySmaCrossReference(),
    ) as fk_py:
        res_py = fk_py.run()
        py_fills = pa.RecordBatchReader.from_stream(fk_py.export_fills()).read_all().to_pydict()
        py_eq = pa.RecordBatchReader.from_stream(fk_py.export_equity()).read_all().to_pydict()
        py_digest = fk_py.export_fills().digest()

    assert res_native.status == ek.StepStatus.FINISHED
    assert res_native.processed_event_count == res_py.processed_event_count == 12
    assert native_fills == py_fills
    assert native_eq == py_eq
    assert native_digest == py_digest
