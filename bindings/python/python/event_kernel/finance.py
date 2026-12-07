"""金融ドメイン向け Python ラッパ（`event_kernel.finance`）。

汎用カーネル基盤（`event_kernel`）から金融固有の型・標準ペイロード・約定シミュレーションを分離して提供する。
ホットパス（`SimExecution` の状態更新および `fills` / `equity_curve` の連続列蓄積）は
Rust（PyO3）側で実行し、Python 側ラッパでのイベントごとのオーバーヘッドを発生させない。
"""

from __future__ import annotations

from collections.abc import Sequence
from enum import IntEnum
from typing import Any, NamedTuple

from event_kernel._core import (
    ArrowResultStream,
    InMemoryEventFeed,
    Kernel,
    KernelConfig,
    NativeSmaCrossStrategy,
    SimExecution,
    StepResult,
    decode_bar_payload,
    decode_fill_payload,
    decode_tick_payload,
    encode_bar_payload,
    encode_fill_payload,
    encode_tick_payload,
)


class MarketEventType(IntEnum):
    """金融イベント種別コード（EK-DS-001 2.4節）。"""

    TICK = 1
    BAR = 2
    BOOK_UPDATE = 3
    INDICATOR = 4
    TIMER = 5
    ACTION_ARRIVAL = 16
    ORDER_ACK = 17
    FILL = 18


EventType = MarketEventType
InMemoryMarketFeed = InMemoryEventFeed


class TickPayload(NamedTuple):
    """`Tick`（`event_type = 1`）標準ペイロード。"""

    instrument_id: int
    side: int
    price: int
    qty: int


class BarPayload(NamedTuple):
    """`Bar`（`event_type = 2`）標準ペイロード。"""

    instrument_id: int
    open: int
    high: int
    low: int
    close: int
    volume: int


class FillPayload(NamedTuple):
    """`Fill`（`event_type = 18`）標準ペイロード。"""

    action_id: int
    instrument_id: int
    side: int
    fill_price: int
    fill_qty: int
    fee: int


def encode_tick(instrument_id: int, side: int, price: int, qty: int) -> bytes:
    """`Tick` 標準 64B ペイロードを Rust 側コーデックで生成する。"""
    return encode_tick_payload(instrument_id, side, price, qty)


def decode_tick(payload: bytes | bytearray | memoryview) -> TickPayload:
    """`Tick` 標準ペイロードを Rust 側コーデックで復号する。"""
    return TickPayload(*decode_tick_payload(bytes(payload)))


def encode_bar(
    instrument_id: int,
    open_price: int,
    high: int,
    low: int,
    close: int,
    volume: int,
) -> bytes:
    """`Bar` 標準 64B ペイロードを Rust 側コーデックで生成する。"""
    return encode_bar_payload(instrument_id, open_price, high, low, close, volume)


def decode_bar(payload: bytes | bytearray | memoryview) -> BarPayload:
    """`Bar` 標準ペイロードを Rust 側コーデックで復号する。"""
    return BarPayload(*decode_bar_payload(bytes(payload)))


def encode_fill(
    action_id: int,
    instrument_id: int,
    side: int,
    fill_price: int,
    fill_qty: int,
    fee: int = 0,
) -> bytes:
    """`Fill` 標準 64B ペイロードを Rust 側コーデックで生成する。"""
    return encode_fill_payload(action_id, instrument_id, side, fill_price, fill_qty, fee)


def decode_fill(payload: bytes | bytearray | memoryview) -> FillPayload:
    """`Fill` 標準ペイロードを Rust 側コーデックで復号する。"""
    return FillPayload(*decode_fill_payload(bytes(payload)))


class FinanceKernel:
    """金融シミュレーション向け `Kernel` ラッパ。

    `execution` 省略時は `SimExecution()` を既定使用し、`export_fills()` /
    `export_equity()` / `export_transitions()` / `export_events()` を提供する。
    """

    def __init__(
        self,
        config: KernelConfig,
        feeds: Sequence[Any],
        execution: Any | None = None,
        strategy: Any = None,
        trace_sink: Any | None = None,
    ) -> None:
        if strategy is None:
            raise TypeError("FinanceKernel() missing required argument: 'strategy'")
        exec_port = SimExecution() if execution is None else execution
        self._kernel = Kernel(config, feeds, exec_port, strategy, trace_sink)

    def state(self) -> str:
        return self._kernel.state()

    def step(self) -> StepResult:
        return self._kernel.step()

    def run(self, max_events: int | None = None) -> StepResult:
        return self._kernel.run(max_events)

    def init_strategy_arena(self, offset: int, data: bytes) -> None:
        self._kernel.init_strategy_arena(offset, data)

    def read_strategy_arena(self, offset: int = 0, length: int | None = None) -> bytes:
        return self._kernel.read_strategy_arena(offset, length)

    def capture(self, snapshot_port: Any) -> None:
        self._kernel.capture(snapshot_port)

    def restore(self, blob: bytes) -> None:
        self._kernel.restore(blob)

    def state_digest(self) -> bytes:
        return self._kernel.state_digest()

    def export_events(self) -> ArrowResultStream:
        return self._kernel.export_events()

    def export_fills(self) -> ArrowResultStream:
        return self._kernel.export_fills()

    def export_equity(self) -> ArrowResultStream:
        return self._kernel.export_equity()

    def export_transitions(self) -> ArrowResultStream:
        return self._kernel.export_transitions()

    def close(self) -> None:
        self._kernel.close()

    def __enter__(self) -> FinanceKernel:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        return self._kernel.__exit__(exc_type, exc_val, exc_tb)


__all__ = [
    "BarPayload",
    "EventType",
    "FillPayload",
    "FinanceKernel",
    "InMemoryMarketFeed",
    "MarketEventType",
    "NativeSmaCrossStrategy",
    "SimExecution",
    "TickPayload",
    "decode_bar",
    "decode_fill",
    "decode_tick",
    "encode_bar",
    "encode_fill",
    "encode_tick",
]
