"""汎用 Python API（InMemoryEventFeed / NullEnvironment / export_events）と
金融ラッパ（event_kernel.finance）の分離契約テスト（Issue #59）。
"""

from __future__ import annotations

import gc
import struct

import polars as pl
import pyarrow as pa
import pytest

import event_kernel as ek
from event_kernel import finance as ek_fin


def test_generic_kernel_with_null_environment() -> None:
    """金融型を使わずに汎用 Kernel + InMemoryEventFeed + NullEnvironment で動作すること。"""
    seen_types: list[int] = []

    class _GenericStrategy:
        def on_event(self, ctx: ek.StrategyContext, event: ek.EventRecordView) -> int:
            seen_types.append(event.event_type)
            if event.timestamp_ns == 100:
                ctx.submit_action(action_kind=7, latency_ns=5)
            return 0

    cfg = ek.KernelConfig(history_ring_len=16, arena_size=256)
    feed = ek.InMemoryEventFeed([100, 200, 300], stream_id=0, event_type=10)

    with ek.Kernel(cfg, [feed], ek.NullEnvironment(), _GenericStrategy()) as kernel:
        res = kernel.run()
        assert res.status == ek.StepStatus.FINISHED
        assert res.processed_event_count == 4
        assert seen_types == [10, 10, 10]
        assert kernel.export_events().row_count == 0
        assert len(kernel.state_digest()) == 32

    # execution=None（デフォルト NullEnvironment）でも同一結果になること
    with ek.Kernel(
        cfg,
        [ek.InMemoryEventFeed([100, 200, 300], stream_id=0, event_type=10)],
        strategy=_GenericStrategy(),
    ) as k2:
        res2 = k2.run()
        assert res2.status == ek.StepStatus.FINISHED
        assert res2.processed_event_count == 4


def test_generic_kernel_export_events_zero_copy_arrow() -> None:
    """カスタム汎用環境の応答イベントが Kernel.export_events() でゼロコピー Arrow 出力されること。"""

    class _CustomGenericEnv:
        def __init__(self) -> None:
            self.queue: list[tuple[int, int, int, int, int, bytes]] = []
            self.seq = 0

        def on_arrival(
            self, hdr: tuple[int, int, int, int, int], payload: bytes, _rng: int
        ) -> None:
            self.seq += 1
            self.queue.append((hdr[0] + 5, self.seq, 9, 19, 0x0A, payload))

        def poll_result(self) -> tuple[int, int, int, int, int, bytes] | None:
            if not self.queue:
                return None
            return self.queue.pop(0)

    class _SubmitOnce:
        def on_event(self, ctx: ek.StrategyContext, event: ek.EventRecordView) -> int:
            if event.event_type == 10 and event.timestamp_ns == 100:
                ctx.submit_action(action_kind=1, latency_ns=5)
            return 0

    cfg = ek.KernelConfig(history_ring_len=16, arena_size=256)
    feed = ek.InMemoryEventFeed([100, 200], stream_id=0, event_type=10)
    with ek.Kernel(cfg, [feed], _CustomGenericEnv(), _SubmitOnce()) as kernel:
        res = kernel.run()
        assert res.status == ek.StepStatus.FINISHED

        ev_stream = kernel.export_events()
        assert ev_stream.table_name == "events"
        assert ev_stream.row_count == 1
        src_ptrs = set(ev_stream.buffer_addresses())

        reader = pa.RecordBatchReader.from_stream(ev_stream)
        table = reader.read_all()
        assert table.column_names == [
            "timestamp_ns",
            "sequence_id",
            "stream_id",
            "event_type",
            "flags",
        ]
        assert table.to_pydict() == {
            "timestamp_ns": [110],
            "sequence_id": [1],
            "stream_id": [9],
            "event_type": [19],
            "flags": [0x0A],
        }
        pa_ptrs = {buf.address for col in table.columns for chunk in col.chunks for buf in chunk.buffers() if buf is not None}
        assert src_ptrs & pa_ptrs

        del table, reader
        gc.collect()
        assert ev_stream.release_count() >= 1

        df = pl.DataFrame(kernel.export_events())
        assert df.shape == (1, 5)


def test_finance_kernel_and_payload_codecs() -> None:
    """event_kernel.finance の FinanceKernel と Tick/Bar/Fill コーデックが動作すること。"""
    tick_bytes = ek_fin.encode_tick(instrument_id=7, side=1, price=15_000, qty=200)
    assert len(tick_bytes) == 64
    assert ek_fin.decode_tick(tick_bytes) == ek_fin.TickPayload(7, 1, 15_000, 200)

    bar_bytes = ek_fin.encode_bar(
        instrument_id=7, open_price=100, high=110, low=95, close=105, volume=5000
    )
    assert len(bar_bytes) == 64
    assert ek_fin.decode_bar(bar_bytes) == ek_fin.BarPayload(7, 100, 110, 95, 105, 5000)

    fill_bytes = ek_fin.encode_fill(
        action_id=3, instrument_id=7, side=-1, fill_price=15_050, fill_qty=100, fee=25
    )
    assert len(fill_bytes) == 64
    assert ek_fin.decode_fill(fill_bytes) == ek_fin.FillPayload(3, 7, -1, 15_050, 100, 25)

    with pytest.raises(ValueError):
        ek_fin.decode_tick(b"short")
    with pytest.raises(ValueError):
        ek_fin.decode_bar(b"short")
    with pytest.raises(ValueError):
        ek_fin.decode_fill(b"short")

    class _FinStrategy:
        def on_event(self, ctx: ek.StrategyContext, event: ek.EventRecordView) -> int:
            if event.event_type == ek_fin.MarketEventType.TICK and event.timestamp_ns == 100:
                ctx.submit_action(
                    action_kind=1,
                    latency_ns=5,
                    payload=struct.pack("<IIq", 1, 1, 100),
                )
            return 0

    cfg = ek.KernelConfig(history_ring_len=16, arena_size=256)
    feed = ek_fin.InMemoryMarketFeed([100, 200], stream_id=0, event_type=ek_fin.MarketEventType.TICK)

    with ek_fin.FinanceKernel(cfg, [feed], strategy=_FinStrategy()) as fk:
        res = fk.run()
        assert res.status == ek.StepStatus.FINISHED
        assert fk.export_fills().row_count == 1
        assert fk.export_events().row_count == 1
        assert fk.export_equity().row_count >= 1
        assert fk.export_transitions().row_count == 0
