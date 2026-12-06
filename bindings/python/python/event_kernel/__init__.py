"""Deterministic Event Kernel Python バインディング（EK-IF-001 IF-002 / IF-003）。"""

from __future__ import annotations

from enum import IntEnum

from event_kernel._core import (
    DEFAULT_STRATEGY_EVENT_MASK,
    OK,
    RUN_LIMIT_REACHED,
    RUN_SNAPSHOT_REQUESTED,
    STEP_FINISHED,
    ActionQueueFullError,
    ArrowResultStream,
    CausalityViolationError,
    DiskSnapshotPort,
    DiskTraceSink,
    EventBatchView,
    EventRecordView,
    HistoryView,
    InMemoryEventFeed,
    Kernel,
    KernelCapacityError,
    KernelConfig,
    KernelError,
    KernelFatalError,
    KernelPanicError,
    KernelPoisonedError,
    NativeNoopStrategy,
    NativePeriodicStrategy,
    NullEnvironment,
    PortFailureError,
    ReentrantError,
    ResultOverflowError,
    SequenceViolationError,
    SimExecution,
    SnapshotIoError,
    SnapshotRestoreError,
    SnapshotUnsupportedError,
    StepResult,
    StrategyArenaView,
    StrategyContext,
    StrategyFailureError,
)

# 移行互換 re-export（新規利用は `event_kernel.finance` を推奨）
InMemoryMarketFeed = InMemoryEventFeed


class StepStatus(IntEnum):
    """`StepResult.status` の正常終了コード。"""

    OK = OK
    FINISHED = STEP_FINISHED
    LIMIT_REACHED = RUN_LIMIT_REACHED
    SNAPSHOT_REQUESTED = RUN_SNAPSHOT_REQUESTED


class EventType(IntEnum):
    """イベント種別コード（EK-DS-001 2.4節）。"""

    TICK = 1
    BAR = 2
    BOOK_UPDATE = 3
    INDICATOR = 4
    TIMER = 5
    ACTION_ARRIVAL = 16
    ORDER_ACK = 17
    FILL = 18


def event_type_bit(ev_type: int) -> int:
    """`KernelConfig.strategy_event_mask` 用のビット値を返す。"""
    return 1 << int(ev_type) if 0 <= int(ev_type) < 32 else 0


__all__ = [
    "ActionQueueFullError",
    "ArrowResultStream",
    "CausalityViolationError",
    "DEFAULT_STRATEGY_EVENT_MASK",
    "DiskSnapshotPort",
    "DiskTraceSink",
    "EventBatchView",
    "EventRecordView",
    "EventType",
    "HistoryView",
    "InMemoryEventFeed",
    "event_type_bit",
    "InMemoryMarketFeed",
    "Kernel",
    "KernelCapacityError",
    "KernelConfig",
    "KernelError",
    "KernelFatalError",
    "KernelPanicError",
    "KernelPoisonedError",
    "NativeNoopStrategy",
    "NativePeriodicStrategy",
    "NullEnvironment",
    "PortFailureError",
    "ReentrantError",
    "ResultOverflowError",
    "SequenceViolationError",
    "SimExecution",
    "SnapshotIoError",
    "SnapshotRestoreError",
    "SnapshotUnsupportedError",
    "StepResult",
    "StepStatus",
    "StrategyArenaView",
    "StrategyContext",
    "StrategyFailureError",
]
