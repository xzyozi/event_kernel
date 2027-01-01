from __future__ import annotations

import ctypes
import gc
import hashlib
import struct
import sys
import time
from collections import deque
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest

import event_kernel as ek
from event_kernel._core import (
    EventBatchView,
    EventRecordView,
    HistoryView,
    StrategyArenaView,
    StrategyContext,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_capi_lib() -> ctypes.CDLL:
    if sys.platform == "darwin":
        lib_name = "libek_capi.dylib"
    elif sys.platform.startswith("linux"):
        lib_name = "libek_capi.so"
    else:
        lib_name = "ek_capi.dll"

    candidates = [
        REPO_ROOT / "target" / "release" / lib_name,
        REPO_ROOT / "target" / "debug" / lib_name,
    ]
    for cand in candidates:
        if cand.exists():
            return ctypes.CDLL(str(cand))
    raise FileNotFoundError(f"Could not locate {lib_name} in {[str(c) for c in candidates]}")


class EkKernelConfig(ctypes.Structure):
    _fields_ = [
        ("struct_size", ctypes.c_uint32),
        ("history_ring_len", ctypes.c_uint32),
        ("arena_size", ctypes.c_uint64),
        ("strategy_arena_offset", ctypes.c_uint64),
        ("strategy_arena_size", ctypes.c_uint64),
        ("action_queue_capacity", ctypes.c_uint32),
        ("payload_record_size", ctypes.c_uint32),
        ("prng_seed", ctypes.c_uint64),
        ("env_state_max_bytes", ctypes.c_uint32),
        ("feed_token_max_bytes", ctypes.c_uint32),
        ("hash_interval", ctypes.c_uint64),
        ("trace_enabled", ctypes.c_uint8),
        ("reserved", ctypes.c_uint8 * 7),
        ("max_total_bytes", ctypes.c_uint64),
        ("strategy_event_mask", ctypes.c_uint32),
        ("strategy_batch_size", ctypes.c_uint32),
    ]


class EkEventHeader(ctypes.Structure):
    _fields_ = [
        ("timestamp_ns", ctypes.c_int64),
        ("sequence_id", ctypes.c_uint64),
        ("stream_id", ctypes.c_uint32),
        ("event_type", ctypes.c_uint16),
        ("flags", ctypes.c_uint16),
        ("payload_idx", ctypes.c_uint64),
    ]


class EkStepResult(ctypes.Structure):
    _fields_ = [
        ("status", ctypes.c_int32),
        ("detail", ctypes.c_int32),
        ("processed_event_count", ctypes.c_uint64),
        ("now_ns", ctypes.c_int64),
    ]


class EkAction(ctypes.Structure):
    _fields_ = [
        ("action_kind", ctypes.c_uint16),
        ("reserved", ctypes.c_uint8 * 6),
        ("latency_ns", ctypes.c_int64),
        ("payload_ptr", ctypes.POINTER(ctypes.c_uint8)),
        ("payload_len", ctypes.c_uint32),
    ]


class EkStrategyCtx(ctypes.Structure):
    _fields_ = [
        ("now_ns", ctypes.c_int64),
        ("history_headers", ctypes.POINTER(EkEventHeader)),
        ("history_len", ctypes.c_uint32),
        ("strategy_arena_ptr", ctypes.POINTER(ctypes.c_uint8)),
        ("strategy_arena_len", ctypes.c_uint64),
        ("prng", ctypes.c_void_p),
        ("action_ctx", ctypes.c_void_p),
    ]


FEED_PEEK_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8), ctypes.POINTER(ctypes.c_int64)
)
FEED_POP_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
)
FEED_POSITION_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.POINTER(ctypes.c_size_t),
)
FEED_VALIDATE_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8), ctypes.c_size_t
)
FEED_SEEK_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8), ctypes.c_size_t
)


class EkFeedVTable(ctypes.Structure):
    _fields_ = [
        ("user_data", ctypes.c_void_p),
        ("peek_next_timestamp", FEED_PEEK_FN),
        ("pop_next", FEED_POP_FN),
        ("position", FEED_POSITION_FN),
        ("validate_position", FEED_VALIDATE_FN),
        ("seek", FEED_SEEK_FN),
    ]


EXEC_ON_ARRIVAL_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.c_void_p,
)
EXEC_ON_MARKET_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.POINTER(EkEventHeader),
    ctypes.c_uint32,
    ctypes.c_void_p,
)
EXEC_POLL_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
)
EXEC_CAPTURE_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.POINTER(ctypes.c_size_t),
)
EXEC_STATE_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8), ctypes.c_size_t
)


class EkEnvVTable(ctypes.Structure):
    _fields_ = [
        ("user_data", ctypes.c_void_p),
        ("on_arrival", EXEC_ON_ARRIVAL_FN),
        ("on_observation", EXEC_ON_MARKET_FN),
        ("poll_result", EXEC_POLL_FN),
        ("capture_state", EXEC_CAPTURE_FN),
        ("validate_state", EXEC_STATE_FN),
        ("restore_state", EXEC_STATE_FN),
    ]


STRATEGY_ON_EVENT_FN = ctypes.CFUNCTYPE(
    ctypes.c_uint32,
    ctypes.c_void_p,
    ctypes.POINTER(EkStrategyCtx),
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
)
STRATEGY_ON_EVENTS_FN = ctypes.CFUNCTYPE(
    ctypes.c_uint32,
    ctypes.c_void_p,
    ctypes.POINTER(EkStrategyCtx),
    ctypes.POINTER(EkEventHeader),
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.c_size_t,
)


class EkStrategyVTable(ctypes.Structure):
    _fields_ = [
        ("user_data", ctypes.c_void_p),
        ("on_event", STRATEGY_ON_EVENT_FN),
        ("on_events", STRATEGY_ON_EVENTS_FN),
    ]


SNAP_STORE_FN = ctypes.CFUNCTYPE(
    ctypes.c_int32,
    ctypes.c_void_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.c_int64,
    ctypes.c_uint64,
)


class EkSnapVTable(ctypes.Structure):
    _fields_ = [
        ("user_data", ctypes.c_void_p),
        ("store", SNAP_STORE_FN),
    ]


def _setup_capi_signatures(lib: ctypes.CDLL) -> ctypes.CDLL:
    lib.ek_capi_abi_version.argtypes = [ctypes.POINTER(ctypes.c_uint32), ctypes.POINTER(ctypes.c_uint32)]
    lib.ek_capi_abi_version.restype = ctypes.c_int32

    lib.ek_prng_next_u64.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64)]
    lib.ek_prng_next_u64.restype = ctypes.c_int32

    lib.ek_kernel_create.argtypes = [
        ctypes.POINTER(EkKernelConfig),
        ctypes.POINTER(EkFeedVTable),
        ctypes.c_size_t,
        ctypes.POINTER(EkEnvVTable),
        ctypes.c_void_p,
        ctypes.POINTER(EkStrategyVTable),
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.ek_kernel_create.restype = ctypes.c_int32

    lib.ek_kernel_run.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.POINTER(EkStepResult)]
    lib.ek_kernel_run.restype = ctypes.c_int32

    lib.ek_kernel_step.argtypes = [ctypes.c_void_p, ctypes.POINTER(EkStepResult)]
    lib.ek_kernel_step.restype = ctypes.c_int32

    lib.ek_kernel_submit_action.argtypes = [ctypes.c_void_p, ctypes.POINTER(EkAction)]
    lib.ek_kernel_submit_action.restype = ctypes.c_int32

    lib.ek_kernel_capture.argtypes = [ctypes.c_void_p, ctypes.POINTER(EkSnapVTable)]
    lib.ek_kernel_capture.restype = ctypes.c_int32

    lib.ek_kernel_restore.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8), ctypes.c_size_t]
    lib.ek_kernel_restore.restype = ctypes.c_int32

    lib.ek_kernel_state_digest.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8)]
    lib.ek_kernel_state_digest.restype = ctypes.c_int32

    lib.ek_kernel_destroy.argtypes = [ctypes.c_void_p]
    lib.ek_kernel_destroy.restype = ctypes.c_int32
    return lib


def test_tc018_tc019_capi_abi_version_layout_and_null_guards() -> None:
    lib = _setup_capi_signatures(_load_capi_lib())
    assert ctypes.sizeof(EkEventHeader) == 32

    major = ctypes.c_uint32(0)
    minor = ctypes.c_uint32(0)
    rc = lib.ek_capi_abi_version(ctypes.byref(major), ctypes.byref(minor))
    assert rc == 0
    assert (major.value, minor.value) == (1, 0)

    assert lib.ek_capi_abi_version(None, ctypes.byref(minor)) == -1
    assert lib.ek_kernel_step(None, None) == -1
    assert lib.ek_kernel_state_digest(None, None) == -1


class _SubmitActionStrategy:
    def on_event(self, ctx: ek.StrategyContext, event: EventRecordView) -> int:
        if event.event_type == 1:
            rnd = ctx.prng_next_u64()
            arena = ctx.strategy_arena
            arena[0:8] = int(event.timestamp_ns).to_bytes(8, "little", signed=True)
            payload = struct.pack("<Q", rnd) + b"\x00" * 8 + struct.pack("<qqq", 1000, 1, 2)
            ctx.submit_action(1, 5, payload)
        return 0


class _BatchNoopStrategy:
    def on_events(self, ctx: ek.StrategyContext, batch: EventBatchView) -> int:
        mv = memoryview(batch)
        try:
            _ = len(mv)
        finally:
            mv.release()
        return 0


def test_tc020_v01_single_and_batch_callback_paths() -> None:
    n_events = 2_000
    timestamps = [1_000 + i * 10 for i in range(n_events)]
    cfg = ek.KernelConfig(history_ring_len=16, arena_size=4096, strategy_arena_size=128)
    feed = ek.InMemoryMarketFeed(timestamps)
    exec_port = ek.SimExecution(delay_ns=5)

    class _NoopStrat:
        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            return 0

    t0 = time.perf_counter()
    kernel = ek.Kernel(cfg, [feed], exec_port, _NoopStrat())
    res = kernel.run()
    t_single = time.perf_counter() - t0
    assert res.status == ek.StepStatus.FINISHED
    assert res.processed_event_count == n_events

    t1 = time.perf_counter()
    batch_processed = ek.Kernel.benchmark_batch_callbacks(_BatchNoopStrategy(), timestamps, batch_size=64)
    t_batch = time.perf_counter() - t1
    assert batch_processed == n_events
    assert t_single > 0.0 and t_batch > 0.0


def _compute_expected_arrow_digest(table_name: str, table: pa.Table) -> bytes:
    hasher = hashlib.sha256()
    hasher.update(table_name.encode("utf-8"))
    hasher.update(struct.pack("<Q", table.num_rows))
    hasher.update(struct.pack("<I", table.num_columns))
    for field, col in zip(table.schema, table.columns, strict=True):
        name_bytes = field.name.encode("utf-8")
        hasher.update(struct.pack("<I", len(name_bytes)))
        hasher.update(name_bytes)
        arr = col.combine_chunks().to_numpy(zero_copy_only=False)
        hasher.update(arr.tobytes(order="C"))
    return hasher.digest()


def test_tc021_v02_arrow_pycapsule_zero_copy_release_and_digest() -> None:
    cfg = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_offset=0,
        strategy_arena_size=128,
        action_queue_capacity=64,
        payload_record_size=64,
        prng_seed=777,
    )
    kernel = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([1000, 2000, 3000])],
        ek.SimExecution(delay_ns=5),
        _SubmitActionStrategy(),
    )
    res = kernel.run()
    assert res.status == ek.StepStatus.FINISHED

    fills_stream = kernel.export_fills()
    expected_addrs = fills_stream.buffer_addresses()
    expected_digest = fills_stream.digest()
    assert fills_stream.row_count == 3
    assert fills_stream.release_count() == 0

    reader = pa.RecordBatchReader.from_stream(fills_stream)
    pa_table = reader.read_all()
    assert pa_table.num_rows == 3
    fills_dict = pa_table.to_pydict()
    # ActionArrival の sequence_id (0, 2, 4) が action_id に格納される
    assert fills_dict["action_id"] == [0, 2, 4]
    assert fills_dict["instrument_id"] == [0, 0, 0]
    assert fills_dict["side"] == [1, 1, 1]
    assert fills_dict["fill_price"] == [1000, 1000, 1000]
    assert fills_dict["fill_qty"] == [1, 1, 1]
    assert fills_dict["fee"] == [0, 0, 0]
    # ゼロコピー検証: timestamp_ns 列の C Data Interface バッファポインタが一致する
    col0_buf = pa_table.column(0).chunk(0).buffers()[1]
    assert col0_buf is not None
    assert col0_buf.address == expected_addrs[0]
    assert _compute_expected_arrow_digest("fills", pa_table) == expected_digest

    del col0_buf
    del pa_table
    del reader
    gc.collect()
    assert fills_stream.release_count() == 1

    # Polars でもゼロコピー PyCapsule Consumer 経由で読み込めること
    pl_df = pl.DataFrame(kernel.export_fills())
    assert isinstance(pl_df, pl.DataFrame)
    assert pl_df.height == 3
    assert pl_df.columns[0] == "timestamp_ns"

    eq_stream = kernel.export_equity()
    assert eq_stream.row_count > 0
    tr_stream = kernel.export_transitions()
    assert tr_stream.row_count == 0


def test_tc022_v03_capi_and_python_pyo3_state_digest_parity() -> None:
    timestamps = [100, 200, 300, 400]
    py_cfg = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_offset=0,
        strategy_arena_size=256,
        action_queue_capacity=128,
        payload_record_size=64,
        prng_seed=42,
        env_state_max_bytes=1024,
        feed_token_max_bytes=4096,
        hash_interval=0,
        trace_enabled=False,
    )
    py_kernel = ek.Kernel(
        py_cfg,
        [ek.InMemoryMarketFeed(timestamps, stream_id=0, event_type=1)],
        ek.SimExecution(delay_ns=5),
        _SubmitActionStrategy(),
    )
    py_res = py_kernel.run()
    assert py_res.status == ek.StepStatus.FINISHED
    py_digest = py_kernel.state_digest()
    assert len(py_digest) == 32

    # 同一設定・同一処理列を core-capi (`ctypes`) 経由で実行し SHA-256 を比較する
    lib = _setup_capi_signatures(_load_capi_lib())
    c_cfg = EkKernelConfig(
        struct_size=ctypes.sizeof(EkKernelConfig),
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_offset=0,
        strategy_arena_size=256,
        action_queue_capacity=128,
        payload_record_size=64,
        prng_seed=42,
        env_state_max_bytes=1024,
        feed_token_max_bytes=4096,
        hash_interval=0,
        trace_enabled=0,
        reserved=(ctypes.c_uint8 * 7)(),
        max_total_bytes=268_435_456,
        strategy_event_mask=ek.DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size=1,
    )

    feed_state: dict[str, int] = {"pos": 0}
    pending_fills: deque[tuple[EkEventHeader, bytes]] = deque()

    @FEED_PEEK_FN
    def c_peek(_ud: Any, out_has: Any, out_ts: Any) -> int:
        pos = feed_state["pos"]
        if pos < len(timestamps):
            out_ts[0] = timestamps[pos]
            out_has[0] = 1
        else:
            out_has[0] = 0
        return 0

    @FEED_POP_FN
    def c_pop(_ud: Any, out_hdr: Any, out_pl: Any, pl_len: int) -> int:
        pos = feed_state["pos"]
        if pos >= len(timestamps):
            return -20
        ts = timestamps[pos]
        feed_state["pos"] = pos + 1
        out_hdr[0] = EkEventHeader(ts, feed_state["pos"], 0, 1, 0, 0)
        ctypes.memset(out_pl, 0, pl_len)
        return 0

    @FEED_POSITION_FN
    def c_pos(_ud: Any, out_seek: Any, out_tok: Any, _tok_cap: int, out_len: Any) -> int:
        out_seek[0] = 1
        out_len[0] = 8
        raw = struct.pack("<Q", feed_state["pos"])
        ctypes.memmove(out_tok, raw, 8)
        return 0

    @FEED_VALIDATE_FN
    def c_val(_ud: Any, _tok: Any, tok_len: int) -> int:
        return 0 if tok_len == 8 else -20

    @FEED_SEEK_FN
    def c_seek(_ud: Any, tok: Any, tok_len: int) -> int:
        if tok_len != 8:
            return -20
        raw = ctypes.string_at(tok, 8)
        feed_state["pos"] = struct.unpack("<Q", raw)[0]
        return 0

    @EXEC_ON_ARRIVAL_FN
    def c_on_arrival(_ud: Any, hdr_ptr: Any, _pl_ptr: Any, pl_len: int, prng_ptr: Any) -> int:
        rnd_val = ctypes.c_uint64(0)
        if lib.ek_prng_next_u64(prng_ptr, ctypes.byref(rnd_val)) != 0:
            return -20
        src = hdr_ptr[0]
        buf = bytearray(pl_len)
        if pl_len >= 8:
            buf[0:8] = struct.pack("<Q", src.sequence_id)
        if pl_len >= 13:
            buf[12:13] = struct.pack("<b", 1)
        if pl_len >= 24:
            buf[16:24] = struct.pack("<q", 1000)
        if pl_len >= 32:
            buf[24:32] = struct.pack("<q", 1)
        fill_hdr = EkEventHeader(
            src.timestamp_ns + 5,
            src.sequence_id,
            src.stream_id,
            18,  # event_type::FILL
            src.flags,
            src.payload_idx,
        )
        pending_fills.append((fill_hdr, bytes(buf)))
        return 0

    @EXEC_ON_MARKET_FN
    def c_on_market(*_args: Any) -> int:
        return 0

    @EXEC_POLL_FN
    def c_poll(_ud: Any, out_has: Any, out_hdr: Any, out_pl: Any, pl_len: int) -> int:
        if not pending_fills:
            out_has[0] = 0
            return 0
        hdr, payload = pending_fills.popleft()
        out_hdr[0] = hdr
        ctypes.memset(out_pl, 0, pl_len)
        n = min(pl_len, len(payload))
        ctypes.memmove(out_pl, payload, n)
        out_has[0] = 1
        return 0

    @EXEC_CAPTURE_FN
    def c_cap_exec(_ud: Any, out_buf: Any, _buf_cap: int, out_len: Any) -> int:
        out_len[0] = 8
        ctypes.memmove(out_buf, struct.pack("<Q", len(pending_fills)), 8)
        return 0

    @EXEC_STATE_FN
    def c_val_exec(_ud: Any, _buf: Any, buf_len: int) -> int:
        return 0 if buf_len >= 8 else -20

    @EXEC_STATE_FN
    def c_rest_exec(_ud: Any, _buf: Any, _buf_len: int) -> int:
        pending_fills.clear()
        return 0

    @STRATEGY_ON_EVENT_FN
    def c_on_event(_ud: Any, ctx_ptr: Any, hdr_ptr: Any, _pl_ptr: Any, _pl_len: int) -> int:
        hdr = hdr_ptr[0]
        if hdr.event_type == 1:
            ctx = ctx_ptr[0]
            rnd_val = ctypes.c_uint64(0)
            if lib.ek_prng_next_u64(ctx.prng, ctypes.byref(rnd_val)) != 0:
                return 1
            ts_bytes = int(hdr.timestamp_ns).to_bytes(8, "little", signed=True)
            ctypes.memmove(ctx.strategy_arena_ptr, ts_bytes, 8)
            payload = struct.pack("<Q", rnd_val.value) + b"\x00" * 8 + struct.pack("<qqq", 1000, 1, 2)
            raw_buf = (ctypes.c_uint8 * len(payload)).from_buffer_copy(payload)
            act = EkAction(1, (ctypes.c_uint8 * 6)(), 5, raw_buf, len(payload))
            rc = lib.ek_kernel_submit_action(ctx.action_ctx, ctypes.byref(act))
            if rc != 0:
                return 1
        return 0

    feed_vt = EkFeedVTable(None, c_peek, c_pop, c_pos, c_val, c_seek)
    exec_vt = EkEnvVTable(None, c_on_arrival, c_on_market, c_poll, c_cap_exec, c_val_exec, c_rest_exec)
    strat_vt = EkStrategyVTable(None, c_on_event, STRATEGY_ON_EVENTS_FN())

    handle = ctypes.c_void_p()
    rc = lib.ek_kernel_create(
        ctypes.byref(c_cfg),
        ctypes.byref(feed_vt),
        1,
        ctypes.byref(exec_vt),
        None,
        ctypes.byref(strat_vt),
        ctypes.byref(handle),
    )
    assert rc == 0
    try:
        step_res = EkStepResult()
        rc = lib.ek_kernel_run(handle, 0, ctypes.byref(step_res))
        assert rc == ek.StepStatus.FINISHED
        assert step_res.status == 1  # STEP_FINISHED
        assert step_res.processed_event_count == py_res.processed_event_count

        c_digest_buf = (ctypes.c_uint8 * 32)()
        assert lib.ek_kernel_state_digest(handle, c_digest_buf) == 0
        c_digest = bytes(c_digest_buf)
        assert c_digest == py_digest
    finally:
        lib.ek_kernel_destroy(handle)


def test_tc023_v04_v06_exception_panic_poison_and_restore_recovery() -> None:
    captured_blobs: list[bytes] = []

    class _SnapPort:
        def store(self, blob: bytes, logical_time_ns: int, event_count: int) -> None:
            captured_blobs.append(blob)

    class _BoomOnThird:
        def __init__(self) -> None:
            self.calls = 0

        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            self.calls += 1
            if self.calls == 3:
                raise ValueError("strategy failure boom")
            return 0

    cfg = ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_arena_size=64)
    feed = ek.InMemoryMarketFeed([10, 20, 30, 40])
    strat = _BoomOnThird()
    kernel = ek.Kernel(cfg, [feed], ek.SimExecution(), strat)

    assert kernel.step().status == 0
    kernel.capture(_SnapPort())
    assert len(captured_blobs) == 1

    assert kernel.step().status == 0
    with pytest.raises(ek.StrategyFailureError) as exc_info:
        kernel.step()
    assert isinstance(exc_info.value.__cause__, ValueError)
    assert kernel.state() == "Poisoned"

    with pytest.raises(ek.KernelPoisonedError):
        kernel.step()

    # restore() による Poisoned からの復旧
    kernel.restore(captured_blobs[0])
    assert kernel.state() == "Ready"
    strat.calls = -100  # 再実行時はエラーを発生させない
    end_res = kernel.run()
    assert end_res.status == ek.StepStatus.FINISHED

    # 境界内部 panic 捕捉 -> KernelPanicError + Poisoned
    with pytest.raises(ek.KernelPanicError):
        kernel._debug_trigger_internal_panic()
    assert kernel.state() == "Poisoned"


def test_tc025_v05_qg013_view_guard_lifetime_invalidation() -> None:
    retained_views: dict[str, Any] = {}

    class _RetainingStrategy:
        def __init__(self, raise_exc: bool = False) -> None:
            self.raise_exc = raise_exc

        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            retained_views["ctx"] = ctx
            retained_views["event"] = event
            retained_views["history"] = ctx.history
            retained_views["arena"] = ctx.strategy_arena
            arena: StrategyArenaView = ctx.strategy_arena
            arena[0:4] = b"\xde\xad\xbe\xef"
            if self.raise_exc:
                raise RuntimeError("abort mid-callback")
            return 0

    cfg = ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_arena_size=64)
    k_ok = ek.Kernel(cfg, [ek.InMemoryMarketFeed([100])], ek.SimExecution(), _RetainingStrategy(False))
    assert k_ok.run().status == ek.StepStatus.FINISHED
    assert k_ok.read_strategy_arena(0, 4) == b"\xde\xad\xbe\xef"

    ctx_r: StrategyContext = retained_views["ctx"]
    ev_r: EventRecordView = retained_views["event"]
    hist_r: HistoryView = retained_views["history"]
    arena_r: StrategyArenaView = retained_views["arena"]

    with pytest.raises(RuntimeError):
        _ = ctx_r.now_ns
    with pytest.raises(RuntimeError):
        _ = ev_r.timestamp_ns
    with pytest.raises(RuntimeError):
        _ = len(hist_r)
    with pytest.raises(RuntimeError):
        _ = arena_r.tobytes()
    with pytest.raises(RuntimeError):
        memoryview(arena_r)

    # 例外脱出経路でも ViewGuard が無効化されること
    retained_views.clear()
    k_err = ek.Kernel(cfg, [ek.InMemoryMarketFeed([100])], ek.SimExecution(), _RetainingStrategy(True))
    with pytest.raises(ek.StrategyFailureError):
        k_err.step()
    with pytest.raises(RuntimeError):
        _ = retained_views["arena"].tobytes()

    # memoryview リーク検出: release() 忘れ時は RuntimeError だが Poisoned にはしない (#37)
    leaked_mvs: list[memoryview] = []

    class _LeakingMvStrategy:
        def __init__(self, leak_once: bool = True) -> None:
            self.leak_once = leak_once
            self.calls = 0

        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            self.calls += 1
            if not self.leak_once or self.calls == 1:
                leaked_mvs.append(memoryview(ctx.strategy_arena))
            return 0

    k_leak = ek.Kernel(cfg, [ek.InMemoryMarketFeed([100])], ek.SimExecution(), _LeakingMvStrategy())
    try:
        with pytest.raises(RuntimeError):
            k_leak.step()
        assert k_leak.state() == "Ready"
    finally:
        for mv in leaked_mvs:
            mv.release()
        leaked_mvs.clear()
    assert k_leak.run().status == ek.StepStatus.FINISHED
    assert k_leak.state() == "Finished"

    # run() 途中のリークでも後続イベントへ進まず停止し、Ready のまま継続できること
    k_run_leak = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200])],
        ek.SimExecution(),
        _LeakingMvStrategy(leak_once=True),
    )
    try:
        with pytest.raises(RuntimeError):
            k_run_leak.run()
        assert k_run_leak.state() == "Ready"
    finally:
        for mv in leaked_mvs:
            mv.release()
        leaked_mvs.clear()
    next_res = k_run_leak.step()
    assert next_res.status == ek.OK
    assert next_res.now_ns == 200
    assert k_run_leak.run().status == ek.StepStatus.FINISHED

    # バッチビュー (EventBatchView) もコールバック終了後に無効化されること
    retained_batches: list[EventBatchView] = []

    class _RetainBatchStrategy:
        def on_events(self, ctx: StrategyContext, batch: EventBatchView) -> int:
            retained_batches.append(batch)
            return 0

    processed = ek.Kernel.benchmark_batch_callbacks(_RetainBatchStrategy(), [1, 2, 3], batch_size=2)
    assert processed == 3
    with pytest.raises(RuntimeError):
        _ = len(retained_batches[0])
    with pytest.raises(RuntimeError):
        memoryview(retained_batches[0])


def test_tc016_python_disk_snapshot_and_trace_adapters(tmp_path: Path) -> None:
    snap_dir = tmp_path / "snaps"
    trace_dir = tmp_path / "traces"
    snap_port = ek.DiskSnapshotPort(str(snap_dir), "py-run-1")
    trace_sink = ek.DiskTraceSink(str(trace_dir), "py-run-1")

    cfg = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_size=128,
        hash_interval=1,
        trace_enabled=True,
    )
    kernel = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200, 300, 400])],
        ek.SimExecution(delay_ns=5),
        _SubmitActionStrategy(),
        trace_sink=trace_sink,
    )
    r1 = kernel.step()
    assert r1.status == 0
    kernel.capture(snap_port)
    snap_file = Path(snap_port.snapshot_path(r1.now_ns, r1.processed_event_count))
    assert snap_file.exists()

    # 同一キー再保存は SnapshotIoError で拒否されること
    with pytest.raises(ek.SnapshotIoError):
        kernel.capture(snap_port)

    end_res = kernel.run()
    assert end_res.status == ek.StepStatus.FINISHED
    expected_digest = kernel.state_digest()
    trace_sink.sync()
    assert Path(trace_sink.path()).exists()

    # 途中スナップショットから restore し再完走しても完全一致すること
    blob = snap_port.load(r1.now_ns, r1.processed_event_count)
    kernel.restore(blob)
    assert kernel.run().status == ek.StepStatus.FINISHED
    assert kernel.state_digest() == expected_digest

    # 不正 run_id は DiskSnapshotPort / DiskTraceSink ともに ValueError を送出すること
    with pytest.raises(ValueError):
        ek.DiskSnapshotPort(str(snap_dir), "bad_id")
    with pytest.raises(ValueError):
        ek.DiskTraceSink(str(trace_dir), "bad_id")

    # DiskTraceSink.write_header / write は余剰・不足バイト列を拒否すること
    direct_sink = ek.DiskTraceSink(str(trace_dir), "direct-len-check")
    with pytest.raises(ek.PortFailureError):
        direct_sink.write_header(b"\x00" * 33)
    with pytest.raises(ek.PortFailureError):
        direct_sink.write(b"\x00" * 41)
    with pytest.raises(ek.PortFailureError):
        direct_sink.write(b"\x00" * 16)


def test_export_equity_values_custom_exec_and_failure_exclusion() -> None:
    cfg = ek.KernelConfig(history_ring_len=16, arena_size=4096, strategy_arena_size=128)
    kernel = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200, 300])],
        ek.SimExecution(delay_ns=5, initial_cash=10_000),
        _SubmitActionStrategy(),
    )
    assert kernel.run().status == ek.StepStatus.FINISHED
    eq_dict = pa.RecordBatchReader.from_stream(kernel.export_equity()).read_all().to_pydict()
    # ActionArrival (2, 5, 8) では戦略を呼ばないため、評価時点の processed_event_count は 1,3,4,6,7,9
    assert eq_dict["event_count"] == [1, 3, 4, 6, 7, 9]
    assert eq_dict["cash"][0] == 10_000
    assert eq_dict["position_value"][0] == 0
    assert eq_dict["total_equity"][0] == 10_000
    assert any(c < 10_000 and pv > 0 for c, pv in zip(eq_dict["cash"], eq_dict["position_value"]))
    for c, pv, tot in zip(eq_dict["cash"], eq_dict["position_value"], eq_dict["total_equity"]):
        assert tot == c + pv

    class _CustomEquityExec:
        def __init__(self) -> None:
            self.step_no = 0

        def on_arrival(self, _hdr: Any, _pl: bytes, _rnd: int) -> None:
            pass

        def on_market_event(self, _hdr: Any, _pl: bytes, _hlen: int, _rnd: int) -> None:
            self.step_no += 1

        def poll_result(self) -> None:
            return None

        def equity_snapshot(self) -> tuple[int, int]:
            return (5000 + self.step_no * 100, self.step_no * 25)

    class _FailSecondStrategy:
        def __init__(self) -> None:
            self.n = 0

        def on_event(self, _ctx: StrategyContext, _event: EventRecordView) -> int:
            self.n += 1
            if self.n == 2:
                raise ValueError("fail second")
            return 0

    k_custom = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([10, 20])],
        _CustomEquityExec(),
        _FailSecondStrategy(),
    )
    assert k_custom.step().status == ek.OK
    with pytest.raises(ek.StrategyFailureError):
        k_custom.step()
    custom_eq = pa.RecordBatchReader.from_stream(k_custom.export_equity()).read_all().to_pydict()
    assert custom_eq["event_count"] == [1]
    assert custom_eq["cash"] == [5100]
    assert custom_eq["position_value"] == [25]
    assert custom_eq["total_equity"] == [5125]


@pytest.mark.parametrize(
    "bad_return",
    [-1, "err", 1.5, None, True, False, 2**40],
)
def test_python_strategy_rejects_non_integer_and_bool_returns(bad_return: Any) -> None:
    cfg = ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_arena_size=64)

    class _BadReturnStrategy:
        def on_event(self, _ctx: StrategyContext, _event: EventRecordView) -> Any:
            return bad_return

    kernel = ek.Kernel(cfg, [ek.InMemoryMarketFeed([100])], ek.SimExecution(), _BadReturnStrategy())
    with pytest.raises(ek.StrategyFailureError) as exc_info:
        kernel.step()
    assert isinstance(exc_info.value.__cause__, (TypeError, OverflowError))
    assert kernel.state() == "Poisoned"


def test_python_port_exceptions_preserve_cause() -> None:
    cfg = ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_arena_size=64)

    class _BrokenFeed:
        def peek_next_timestamp(self) -> int:
            return 100

        def pop_next(self) -> Any:
            raise ValueError("feed pop failed")

    class _NoopStrat:
        def on_event(self, _ctx: StrategyContext, _event: EventRecordView) -> int:
            return 0

    with pytest.raises(ek.PortFailureError) as feed_exc:
        ek.Kernel(cfg, [_BrokenFeed()], ek.SimExecution(), _NoopStrat())
    assert isinstance(feed_exc.value.__cause__, ValueError)

    class _MidRunBrokenFeed:
        def __init__(self) -> None:
            self.calls = 0

        def peek_next_timestamp(self) -> int:
            return 100 + self.calls * 10

        def pop_next(self) -> tuple[int, int, int, int, int, bytes]:
            self.calls += 1
            if self.calls >= 2:
                raise RuntimeError("mid-run feed failure")
            return (100, 1, 0, 1, 0, b"")

    k_mid = ek.Kernel(cfg, [_MidRunBrokenFeed()], ek.SimExecution(), _NoopStrat())
    with pytest.raises(ek.PortFailureError) as mid_exc:
        k_mid.step()
    assert isinstance(mid_exc.value.__cause__, RuntimeError)

    class _BrokenSnapPort:
        def store(self, _blob: bytes, _t: int, _n: int) -> None:
            raise PermissionError("disk readonly")

    k_snap = ek.Kernel(cfg, [ek.InMemoryMarketFeed([100])], ek.SimExecution(), _NoopStrat())
    k_snap.step()
    with pytest.raises(ek.SnapshotIoError) as snap_exc:
        k_snap.capture(_BrokenSnapPort())
    assert isinstance(snap_exc.value.__cause__, PermissionError)


def test_python_batch_execution_subscription_mask_and_snapshot_v2(tmp_path: Path) -> None:
    # 1. #44 購読マスク: TICK を購読外・BAR と FILL のみを購読し、非購読イベントは戦略を通さないが
    #    ExecutionPort / HistoryView / processed_event_count には反映されること
    class _MixedFeed:
        def __init__(self) -> None:
            # (ts, seq, stream, event_type, flags)
            self.rows = [
                (100, 1, 0, ek.EventType.TICK, 0),
                (110, 2, 0, ek.EventType.TICK, 0),
                (120, 3, 0, ek.EventType.BAR, 0),
                (130, 4, 0, ek.EventType.BAR, 0),
                (140, 5, 0, ek.EventType.BAR, 0),
                (150, 6, 0, ek.EventType.TICK, 0),
                (160, 7, 0, ek.EventType.BAR, 0),
            ]
            self.pos = 0

        def peek_next_timestamp(self) -> int | None:
            return self.rows[self.pos][0] if self.pos < len(self.rows) else None

        def pop_next(self) -> tuple[int, int, int, int, int, bytes]:
            ts, seq, st, et, fl = self.rows[self.pos]
            self.pos += 1
            return (ts, seq, st, et, fl, struct.pack("<q", ts))

        def position(self) -> tuple[bool, bytes]:
            return (True, struct.pack("<Q", self.pos))

        def validate_position(self, token: bytes) -> None:
            if len(token) != 8:
                raise ValueError("bad token")

        def seek(self, token: bytes) -> None:
            (self.pos,) = struct.unpack("<Q", token)

    class _CountingExec:
        def __init__(self) -> None:
            self.market_calls = 0

        def on_arrival(self, _hdr: Any, _pl: bytes, _rnd: int) -> None:
            pass

        def on_observation(self, _hdr: Any, _pl: bytes, _hlen: int, _rnd: int) -> None:
            self.market_calls += 1

        def poll_result(self) -> None:
            return None

    class _BatchCollector:
        def __init__(self) -> None:
            self.batches: list[list[tuple[int, int]]] = []
            self.ctx_now_per_batch: list[int] = []
            self.hist_lens: list[int] = []

        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            self.batches.append([(event.timestamp_ns, event.event_type)])
            self.ctx_now_per_batch.append(ctx.now_ns)
            self.hist_lens.append(len(ctx.history))
            return 0

        def on_events(self, ctx: StrategyContext, batch: EventBatchView) -> int:
            items = [(batch[i].timestamp_ns, batch[i].event_type) for i in range(len(batch))]
            self.batches.append(items)
            self.ctx_now_per_batch.append(ctx.now_ns)
            self.hist_lens.append(len(ctx.history))
            return 0

    mask = ek.event_type_bit(ek.EventType.BAR) | ek.event_type_bit(ek.EventType.FILL)
    cfg_batch = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_size=64,
        strategy_event_mask=mask,
        strategy_batch_size=2,
    )
    exec_port = _CountingExec()
    strat = _BatchCollector()
    k = ek.Kernel(cfg_batch, [_MixedFeed()], exec_port, strat)
    res = k.run()
    assert res.status == ek.StepStatus.FINISHED
    assert res.processed_event_count == 7
    assert exec_port.market_calls == 7
    # [BAR@120, BAR@130] で batch_size=2 満杯、[BAR@140] は TICK@150（非購読ギャップ）手前でフラッシュ、[BAR@160] は終端でフラッシュ
    assert strat.batches == [
        [(120, ek.EventType.BAR), (130, ek.EventType.BAR)],
        [(140, ek.EventType.BAR)],
        [(160, ek.EventType.BAR)],
    ]
    assert strat.ctx_now_per_batch == [130, 140, 160]
    assert strat.hist_lens == [4, 5, 7]

    # 2. スナップショット v2: strategy_event_mask / strategy_batch_size が一致しないカーネルへの restore は拒否されること
    snap_dir = tmp_path / "snaps"
    port = ek.DiskSnapshotPort(str(snap_dir), "v2-run")
    k_snap_src = ek.Kernel(cfg_batch, [_MixedFeed()], _CountingExec(), _BatchCollector())
    assert k_snap_src.run(max_events=3).status == ek.StepStatus.LIMIT_REACHED
    k_snap_src.capture(port)
    blob = port.load(k_snap_src.run(max_events=1).now_ns if False else 120, 3)

    cfg_diff_batch = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_size=64,
        strategy_event_mask=mask,
        strategy_batch_size=4,
    )
    k_mismatch_batch = ek.Kernel(cfg_diff_batch, [_MixedFeed()], _CountingExec(), _BatchCollector())
    with pytest.raises(ek.SnapshotRestoreError):
        k_mismatch_batch.restore(blob)

    cfg_diff_mask = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_size=64,
        strategy_event_mask=ek.DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size=2,
    )
    k_mismatch_mask = ek.Kernel(cfg_diff_mask, [_MixedFeed()], _CountingExec(), _BatchCollector())
    with pytest.raises(ek.SnapshotRestoreError):
        k_mismatch_mask.restore(blob)

    # 同一設定のカーネルでは restore -> 再完走が一致すること
    k_ok = ek.Kernel(cfg_batch, [_MixedFeed()], _CountingExec(), _BatchCollector())
    k_ok.restore(blob)
    assert k_ok.run().status == ek.StepStatus.FINISHED
    assert k_ok.state_digest() == k.state_digest()

    # 3. memoryview(batch) リーク時も非 Poisoned 維持で RuntimeError を送出すること
    leaked_mvs: list[memoryview] = []

    class _LeakBatchMvStrat:
        def __init__(self) -> None:
            self.leak = True

        def on_event(self, _ctx: StrategyContext, _event: EventRecordView) -> int:
            return 0

        def on_events(self, _ctx: StrategyContext, batch: EventBatchView) -> int:
            if self.leak:
                leaked_mvs.append(memoryview(batch))
            return 0

    leak_strat = _LeakBatchMvStrat()
    k_leak = ek.Kernel(
        ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_arena_size=64, strategy_batch_size=2),
        [ek.InMemoryMarketFeed([10, 20, 30, 40])],
        ek.SimExecution(),
        leak_strat,
    )
    with pytest.raises(RuntimeError):
        k_leak.run()
    assert k_leak.state() == "Ready"
    leak_strat.leak = False
    leaked_mvs.clear()
    gc.collect()
    assert k_leak.run().status == ek.StepStatus.FINISHED

    # 4. strategy_batch_size = 0 は ValueError
    with pytest.raises(ValueError):
        ek.KernelConfig(history_ring_len=8, arena_size=4096, strategy_batch_size=0)


def test_e2e_python_multifeed_std_payload_batch_mask_arrow_and_snapshot_v2(tmp_path: Path) -> None:
    class _StdMarketFeed:
        def __init__(self) -> None:
            # stream_id=1: (ts, seq, stream_id, event_type, flags, payload)
            bar_pl = bytearray(64)
            struct.pack_into("<I", bar_pl, 0, 1)
            struct.pack_into("<qqqqq", bar_pl, 8, 100, 120, 90, 110, 500)

            book_pl = bytearray(64)
            struct.pack_into("<IBBH", book_pl, 0, 1, 1, 1, 0b1)
            struct.pack_into("<qq", book_pl, 8, 10_000, 10)

            tick_pl = bytearray(64)
            struct.pack_into("<Ib3xqq", tick_pl, 0, 1, -1, 10_500, 3)

            self.rows = [
                (200, 1, 1, ek.EventType.BAR, 0, bytes(bar_pl)),
                (300, 2, 1, ek.EventType.BOOK_UPDATE, 1, bytes(book_pl)),  # flags=1 (SNAPSHOT_TRIGGER)
                (400, 3, 1, ek.EventType.TICK, 0, bytes(tick_pl)),
            ]
            self.pos = 0

        def peek_next_timestamp(self) -> int | None:
            return self.rows[self.pos][0] if self.pos < len(self.rows) else None

        def pop_next(self) -> tuple[int, int, int, int, int, bytes]:
            row = self.rows[self.pos]
            self.pos += 1
            return row

        def position(self) -> tuple[bool, bytes]:
            return (True, struct.pack("<Q", self.pos))

        def validate_position(self, token: bytes) -> None:
            if len(token) != 8:
                raise ValueError("bad token")

        def seek(self, token: bytes) -> None:
            (self.pos,) = struct.unpack("<Q", token)

    class _HybridPyE2eStrategy:
        def __init__(self) -> None:
            self.single_types: list[int] = []
            self.batches: list[list[tuple[int, int, int]]] = []

        def _handle(self, ctx: StrategyContext, ev: EventRecordView) -> None:
            tick_cnt, fill_cnt = struct.unpack("<II", bytes(ctx.strategy_arena[8:16]))
            if ev.event_type == ek.EventType.TICK:
                tick_cnt += 1
                _ = ctx.prng_next_u64()
                ctx.submit_action(1, 5, struct.pack("<q", ev.timestamp_ns))
            elif ev.event_type == ek.EventType.FILL:
                fill_cnt += 1
                # EK-DS-001 2.4 Fill 標準レイアウト検証
                _aid, _iid, side, price, qty, fee = struct.unpack_from("<QIb3xqqq", ev.payload, 0)
                assert (side, price, qty, fee) == (1, 1000, 1, 0)
            else:
                raise AssertionError(f"unexpected non-subscribed event_type={ev.event_type}")
            ctx.strategy_arena[8:16] = struct.pack("<II", tick_cnt, fill_cnt)

        def on_event(self, ctx: StrategyContext, event: EventRecordView) -> int:
            self.single_types.append(event.event_type)
            self._handle(ctx, event)
            return 0

        def on_events(self, ctx: StrategyContext, batch: EventBatchView) -> int:
            self.batches.append([(batch[i].timestamp_ns, batch[i].stream_id, batch[i].event_type) for i in range(len(batch))])
            for i in range(len(batch)):
                self._handle(ctx, batch[i])
            return 0

    cfg = ek.KernelConfig(
        history_ring_len=16,
        arena_size=4096,
        strategy_arena_size=64,
        payload_record_size=64,
        prng_seed=2026,
        hash_interval=1,
        trace_enabled=True,
        strategy_event_mask=ek.event_type_bit(ek.EventType.TICK) | ek.event_type_bit(ek.EventType.FILL),
        strategy_batch_size=2,
    )

    snap_port = ek.DiskSnapshotPort(str(tmp_path / "snaps"), "py-e2e")
    trace1 = ek.DiskTraceSink(str(tmp_path / "traces"), "py-e2e-1")
    strat1 = _HybridPyE2eStrategy()
    k1 = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200, 400], stream_id=0, event_type=ek.EventType.TICK), _StdMarketFeed()],
        ek.SimExecution(delay_ns=5, initial_cash=50_000),
        strat1,
        trace_sink=trace1,
    )
    k1.init_strategy_arena(0, b"PYE2E001")

    mid = k1.run()
    assert mid.status == ek.StepStatus.SNAPSHOT_REQUESTED
    assert mid.now_ns == 300
    k1.capture(snap_port)

    end1 = k1.run()
    assert end1.status == ek.StepStatus.FINISHED
    expected_digest = k1.state_digest()
    expected_arena = k1.read_strategy_arena(0, 16)
    assert expected_arena[:8] == b"PYE2E001"
    assert struct.unpack("<II", expected_arena[8:16]) == (4, 4)

    fills_stream = k1.export_fills()
    eq_stream = k1.export_equity()
    tr_stream = k1.export_transitions()
    expected_fills_digest = fills_stream.digest()
    expected_eq_digest = eq_stream.digest()
    assert fills_stream.row_count == 4
    assert tr_stream.row_count == 0

    # PyArrow と Polars の双方で fills / equity を検証
    pa_fills = pa.RecordBatchReader.from_stream(fills_stream).read_all()
    pl_eq = pl.DataFrame(eq_stream)
    assert pa_fills.num_rows == 4
    assert all(
        c + pv == tot
        for c, pv, tot in zip(pl_eq["cash"].to_list(), pl_eq["position_value"].to_list(), pl_eq["total_equity"].to_list())
    )
    trace1.sync()
    assert Path(trace1.path()).stat().st_size > 32

    # 同一設定の連続完走カーネル（capture/restore なし）と digest・Arena・Arrow 出力・Trace が一致すること
    trace_ref = ek.DiskTraceSink(str(tmp_path / "traces"), "py-e2e-ref")
    k_ref = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200, 400], stream_id=0, event_type=ek.EventType.TICK), _StdMarketFeed()],
        ek.SimExecution(delay_ns=5, initial_cash=50_000),
        _HybridPyE2eStrategy(),
        trace_sink=trace_ref,
    )
    k_ref.init_strategy_arena(0, b"PYE2E001")
    for _ in range(100):
        ref_res = k_ref.run()
        if ref_res.status != ek.StepStatus.SNAPSHOT_REQUESTED:
            break
    else:
        raise AssertionError("k_ref.run() did not terminate within 100 SNAPSHOT_REQUESTED iterations")
    assert ref_res.status == ek.StepStatus.FINISHED
    assert k_ref.state_digest() == expected_digest
    assert k_ref.read_strategy_arena(0, 16) == expected_arena
    assert k_ref.export_fills().digest() == expected_fills_digest
    assert k_ref.export_equity().digest() == expected_eq_digest
    trace_ref.sync()
    assert Path(trace_ref.path()).read_bytes() == Path(trace1.path()).read_bytes()

    # 新規カーネルへスナップショット復元し、step() + run() で完走一致すること
    blob = snap_port.load(mid.now_ns, mid.processed_event_count)
    trace2 = ek.DiskTraceSink(str(tmp_path / "traces"), "py-e2e-2")
    strat2 = _HybridPyE2eStrategy()
    k2 = ek.Kernel(
        cfg,
        [ek.InMemoryMarketFeed([100, 200, 400], stream_id=0, event_type=ek.EventType.TICK), _StdMarketFeed()],
        ek.SimExecution(delay_ns=5, initial_cash=50_000),
        strat2,
        trace_sink=trace2,
    )
    k2.restore(blob)
    _ = k2.step()
    end2 = k2.run()
    assert end2.status == ek.StepStatus.FINISHED
    assert end2.processed_event_count == end1.processed_event_count
    assert k2.state_digest() == expected_digest
    assert k2.read_strategy_arena(0, 16) == expected_arena
    assert k2.export_fills().row_count >= 1
    assert k2.export_equity().row_count >= 1
    trace2.sync()
    assert Path(trace2.path()).stat().st_size > 32




