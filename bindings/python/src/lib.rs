//! PyO3 による Python 拡張モジュール `event_kernel._core`（EK-IF-001 4.2〜4.3節、ADR-003）。
//!
//! `core` の安全な Rust API（`ek_core`）を直接呼び出し、Python 戦略コールバック・
//! `ViewGuard` 寿命制御・例外変換・Arrow PyCapsule 結果出力を担う。

#![allow(unsafe_code)]

mod arrow;
mod errors;
mod ports;
mod strategy;
mod views;

use std::cell::{Cell, RefCell, UnsafeCell};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use arrow::{ArrowColumn, ArrowColumnData, PyArrowResultStream};
use ek_core::{
    ACTION_PAYLOAD_OFFSET, Action, DEFAULT_STRATEGY_EVENT_MASK, ERR_PANIC, EventHeader,
    HandleState, Kernel, KernelConfig, OK, Prng, RUN_LIMIT_REACHED, RUN_SNAPSHOT_REQUESTED,
    STEP_FINISHED, StepResult, ViewLease,
};
use errors::{
    ActionQueueFullError, CausalityViolationError, KernelCapacityError, KernelError,
    KernelFatalError, KernelPanicError, KernelPoisonedError, PortFailureError, ReentrantError,
    ResultOverflowError, SequenceViolationError, SnapshotIoError, SnapshotRestoreError,
    SnapshotUnsupportedError, StrategyFailureError, map_error_code,
};
use ports::{
    PyDiskSnapshotPort, PyDiskTraceSink, PyExecKind, PyExecPortAdapter, PyFeedKind,
    PyFeedPortAdapter, PyInMemoryEventFeed, PyNullEnvironment, PySimExecution, PySnapPortAdapter,
    PyTraceKind, PyTraceSinkAdapter, ResultTables,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PySequence};
use strategy::{
    NativeStrategy, PyNativeNoopStrategy, PyNativePeriodicStrategy, PyNativeSmaCrossStrategy,
    PyStrategyAdapter, PyStrategyKind,
};
use views::{
    ArenaBufferBox, PyEventBatchView, PyEventRecordView, PyHistoryView, PyKernelConfig,
    PyStepResult, PyStrategyArenaView, PyStrategyContext, erase_submit_lifetime,
};

/// `Kernel` Python ラッパ（EK-IF-001 4.2.1節）。
#[pyclass(name = "Kernel", module = "event_kernel._core", unsendable)]
pub struct PyKernel {
    kernel:
        Option<Kernel<PyFeedPortAdapter, PyExecPortAdapter, PyStrategyAdapter, PyTraceSinkAdapter>>,
    last_py_err: Rc<RefCell<Option<PyErr>>>,
    leaked_buffer: Rc<Cell<bool>>,
    tables: Rc<RefCell<ResultTables>>,
    config: KernelConfig,
}

impl PyKernel {
    fn kernel_ref(
        &self,
    ) -> PyResult<
        &Kernel<PyFeedPortAdapter, PyExecPortAdapter, PyStrategyAdapter, PyTraceSinkAdapter>,
    > {
        self.kernel
            .as_ref()
            .ok_or_else(|| KernelError::new_err("Kernel has already been closed"))
    }

    fn handle_step_outcome(&self, py: Python<'_>, res: StepResult) -> PyResult<PyStepResult> {
        let leaked = self.leaked_buffer.replace(false);
        let py_err = self.last_py_err.borrow_mut().take();
        if leaked {
            return Err(PyRuntimeError::new_err(
                "Derived memoryview/buffer was retained past callback exit",
            ));
        }
        if res.status >= 0 {
            return Ok(PyStepResult::from(res));
        }
        Err(map_error_code(py, res.status, res.detail, py_err))
    }
}

#[pymethods]
impl PyKernel {
    #[new]
    #[pyo3(signature = (config, feeds, execution=None, strategy=None, trace_sink=None))]
    fn new(
        py: Python<'_>,
        config: PyKernelConfig,
        feeds: &Bound<'_, PySequence>,
        execution: Option<Py<PyAny>>,
        strategy: Option<Py<PyAny>>,
        trace_sink: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let strategy = strategy.ok_or_else(|| {
            pyo3::exceptions::PyTypeError::new_err("Kernel() missing required argument: 'strategy'")
        })?;
        let last_py_err = Rc::new(RefCell::new(None));
        let leaked_buffer = Rc::new(Cell::new(false));
        let mut feed_adapters = Vec::with_capacity(feeds.len()?);
        for i in 0..feeds.len()? {
            let item = feeds.get_item(i)?;
            if let Ok(native) = item.extract::<PyRef<'_, PyInMemoryEventFeed>>() {
                feed_adapters.push(PyFeedPortAdapter {
                    kind: PyFeedKind::Native(native.clone()),
                    last_py_err: Rc::clone(&last_py_err),
                });
            } else {
                feed_adapters.push(PyFeedPortAdapter {
                    kind: PyFeedKind::PythonObj(item.unbind()),
                    last_py_err: Rc::clone(&last_py_err),
                });
            }
        }
        let tables = Rc::new(RefCell::new(ResultTables::default()));
        let exec_kind_val = match execution {
            None => PyExecKind::Null,
            Some(exec_obj) => {
                if exec_obj
                    .bind(py)
                    .extract::<PyRef<'_, PyNullEnvironment>>()
                    .is_ok()
                {
                    PyExecKind::Null
                } else if let Ok(native) = exec_obj.bind(py).extract::<PyRef<'_, PySimExecution>>()
                {
                    PyExecKind::Native(native.clone())
                } else {
                    PyExecKind::PythonObj(exec_obj)
                }
            }
        };
        let exec_kind = Rc::new(RefCell::new(exec_kind_val));
        let exec_adapter = PyExecPortAdapter {
            kind: Rc::clone(&exec_kind),
            tables: Rc::clone(&tables),
            last_py_err: Rc::clone(&last_py_err),
        };
        let arena_len = usize::try_from(config.inner.strategy_arena_size).unwrap_or(0);
        let arena_box = Rc::new(ArenaBufferBox {
            bytes: UnsafeCell::new(vec![0u8; arena_len]),
            active_exports: Cell::new(0),
        });
        let strategy_kind = if strategy
            .bind(py)
            .extract::<PyRef<'_, PyNativeNoopStrategy>>()
            .is_ok()
        {
            PyStrategyKind::Native(NativeStrategy::Noop)
        } else if let Ok(native) = strategy
            .bind(py)
            .extract::<PyRef<'_, PyNativePeriodicStrategy>>()
        {
            PyStrategyKind::Native(NativeStrategy::Periodic(native.clone()))
        } else if let Ok(native) = strategy
            .bind(py)
            .extract::<PyRef<'_, PyNativeSmaCrossStrategy>>()
        {
            PyStrategyKind::Native(NativeStrategy::SmaCross(native.inner.clone()))
        } else {
            PyStrategyKind::PythonObj(strategy)
        };
        let strat_adapter = PyStrategyAdapter {
            kind: strategy_kind,
            lease: ViewLease::new(),
            arena_box,
            exec_kind,
            last_py_err: Rc::clone(&last_py_err),
            leaked_buffer: Rc::clone(&leaked_buffer),
            tables: Rc::clone(&tables),
        };
        let trace_kind = match trace_sink {
            None => PyTraceKind::None,
            Some(obj) => {
                if let Ok(native) = obj.bind(py).extract::<PyRef<'_, PyDiskTraceSink>>() {
                    PyTraceKind::NativeDisk(Rc::clone(&native.inner))
                } else {
                    PyTraceKind::PythonObj(obj)
                }
            }
        };
        let trace_adapter = PyTraceSinkAdapter {
            kind: trace_kind,
            last_py_err: Rc::clone(&last_py_err),
        };
        let kernel = Kernel::create_multi_with_trace(
            config.inner,
            feed_adapters,
            exec_adapter,
            strat_adapter,
            trace_adapter,
        )
        .map_err(|code| {
            let cause = last_py_err.borrow_mut().take();
            map_error_code(py, code, 0, cause)
        })?;
        Ok(Self {
            kernel: Some(kernel),
            last_py_err,
            leaked_buffer,
            tables,
            config: config.inner,
        })
    }

    fn state(&self) -> PyResult<&'static str> {
        let k = self.kernel_ref()?;
        Ok(match k.state() {
            HandleState::Ready => "Ready",
            HandleState::Running => "Running",
            HandleState::Finished => "Finished",
            HandleState::Poisoned => "Poisoned",
        })
    }

    fn step(&self, py: Python<'_>) -> PyResult<PyStepResult> {
        let k = self.kernel_ref()?;
        let _ = self.last_py_err.borrow_mut().take();
        self.leaked_buffer.set(false);
        let outcome = catch_unwind(AssertUnwindSafe(|| k.step()));
        match outcome {
            Ok(res) => self.handle_step_outcome(py, res),
            Err(_) => {
                k.poison();
                Err(map_error_code(py, ERR_PANIC, 0, None))
            }
        }
    }

    #[pyo3(signature = (max_events=None))]
    fn run(&self, py: Python<'_>, max_events: Option<u64>) -> PyResult<PyStepResult> {
        let k = self.kernel_ref()?;
        if matches!(max_events, Some(0)) {
            return Err(PyValueError::new_err("max_events must be >= 1 or None"));
        }
        let _ = self.last_py_err.borrow_mut().take();
        self.leaked_buffer.set(false);
        let mut total_processed = 0u64;
        loop {
            let limit_arg = match max_events {
                Some(limit) => limit.saturating_sub(total_processed),
                None => 0,
            };
            let before = k
                .processed_event_count()
                .map_err(|rc| map_error_code(py, rc, 0, None))?;
            let outcome = catch_unwind(AssertUnwindSafe(|| k.run_one_batch(limit_arg)));
            let res = match outcome {
                Ok(res) => res,
                Err(_) => {
                    k.poison();
                    return Err(map_error_code(py, ERR_PANIC, 0, None));
                }
            };
            total_processed =
                total_processed.saturating_add(res.processed_event_count.saturating_sub(before));
            if self.leaked_buffer.get()
                || res.status < 0
                || res.status == STEP_FINISHED
                || res.status == RUN_SNAPSHOT_REQUESTED
                || res.status == RUN_LIMIT_REACHED
            {
                return self.handle_step_outcome(py, res);
            }
            if let Some(limit) = max_events
                && total_processed >= limit
            {
                let mut out = res;
                out.status = RUN_LIMIT_REACHED;
                return self.handle_step_outcome(py, out);
            }
        }
    }

    /// バッチ単位コールバック比較用ランナー（ADR-003 V-01）。
    #[pyo3(signature = (strategy, timestamps, batch_size=64, payload_record_size=64))]
    #[staticmethod]
    fn benchmark_batch_callbacks(
        py: Python<'_>,
        strategy: Py<PyAny>,
        timestamps: Vec<i64>,
        batch_size: usize,
        payload_record_size: usize,
    ) -> PyResult<u64> {
        if batch_size == 0 || payload_record_size < 16 {
            return Err(PyValueError::new_err("Invalid batch benchmark arguments"));
        }
        let lease = ViewLease::new();
        let mut processed: u64 = 0;
        let arena_box = Rc::new(ArenaBufferBox {
            bytes: UnsafeCell::new(Vec::new()),
            active_exports: Cell::new(0),
        });
        let mut prng = Prng::from_seed(1);
        let mut noop_submit = |_action: &Action<'_>| OK;
        let submit_ptr = unsafe { erase_submit_lifetime(&mut noop_submit) };

        for chunk in timestamps.chunks(batch_size) {
            let (guard, token) = lease.enter();
            let mut headers = Vec::with_capacity(chunk.len());
            for (i, &ts) in chunk.iter().enumerate() {
                headers.push(EventHeader {
                    timestamp_ns: ts,
                    sequence_id: processed + (i as u64) + 1,
                    stream_id: 0,
                    event_type: 1,
                    flags: 0,
                    payload_idx: 0,
                });
            }
            let py_batch = Py::new(
                py,
                PyEventBatchView {
                    headers,
                    payloads: vec![0u8; chunk.len() * payload_record_size],
                    payload_stride: payload_record_size,
                    timestamps_buf: chunk.to_vec(),
                    active_exports: Cell::new(0),
                    token: token.clone(),
                },
            )?;
            let py_hist = Py::new(
                py,
                PyHistoryView {
                    records: Vec::new(),
                    token: token.clone(),
                },
            )?;
            let py_arena = Py::new(
                py,
                PyStrategyArenaView {
                    backing: Rc::clone(&arena_box),
                    token: token.clone(),
                },
            )?;
            let py_ctx = Py::new(
                py,
                PyStrategyContext {
                    now_ns: *chunk.last().unwrap_or(&0),
                    history: py_hist,
                    strategy_arena: py_arena,
                    prng_ptr: &mut prng,
                    submit_fn: submit_ptr,
                    token: token.clone(),
                },
            )?;
            let res = strategy.call_method1(py, "on_events", (py_ctx, py_batch));
            drop(guard);
            res?;
            processed += chunk.len() as u64;
        }
        Ok(processed)
    }

    fn init_strategy_arena(&self, py: Python<'_>, offset: u64, data: &[u8]) -> PyResult<()> {
        let k = self.kernel_ref()?;
        let rc = k.init_strategy_arena(offset, data);
        if rc == OK {
            Ok(())
        } else {
            Err(map_error_code(py, rc, 0, None))
        }
    }

    #[pyo3(signature = (offset=0, length=None))]
    fn read_strategy_arena<'py>(
        &self,
        py: Python<'py>,
        offset: u64,
        length: Option<usize>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let k = self.kernel_ref()?;
        let total = usize::try_from(self.config.strategy_arena_size).unwrap_or(0);
        let len = length.unwrap_or_else(|| total.saturating_sub(offset as usize));
        let mut out = vec![0u8; len];
        let rc = k.read_strategy_arena(offset, &mut out);
        if rc == OK {
            Ok(PyBytes::new(py, &out))
        } else {
            Err(map_error_code(py, rc, 0, None))
        }
    }

    fn capture(&self, py: Python<'_>, snapshot_port: Py<PyAny>) -> PyResult<()> {
        let k = self.kernel_ref()?;
        let _ = self.last_py_err.borrow_mut().take();
        let mut adapter = PySnapPortAdapter {
            obj: snapshot_port,
            last_py_err: Rc::clone(&self.last_py_err),
        };
        let rc = k.capture(&mut adapter);
        if rc == OK {
            Ok(())
        } else {
            let cause = self.last_py_err.borrow_mut().take();
            Err(map_error_code(py, rc, 0, cause))
        }
    }

    fn restore(&self, py: Python<'_>, blob: &[u8]) -> PyResult<()> {
        let k = self.kernel_ref()?;
        if blob.is_empty() {
            return Err(PyValueError::new_err("snapshot blob cannot be empty"));
        }
        let _ = self.last_py_err.borrow_mut().take();
        let rc = k.restore(blob);
        if rc == OK {
            Ok(())
        } else {
            let cause = self.last_py_err.borrow_mut().take();
            Err(map_error_code(py, rc, 0, cause))
        }
    }

    fn state_digest<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let k = self.kernel_ref()?;
        match k.state_digest() {
            Ok(d) => Ok(PyBytes::new(py, &d)),
            Err(code) => Err(map_error_code(py, code, 0, None)),
        }
    }

    fn export_events(&self) -> PyResult<PyArrowResultStream> {
        let k = self.kernel_ref()?;
        if k.state() == HandleState::Running {
            return Err(ReentrantError::new_err("Cannot export while Running"));
        }
        let t = self.tables.borrow();
        let rows = t.ev_ts.len();
        let cols = vec![
            ArrowColumn {
                name: "timestamp_ns",
                format: "l",
                buffer: ArrowColumnData::I64(t.ev_ts.clone()),
            },
            ArrowColumn {
                name: "sequence_id",
                format: "L",
                buffer: ArrowColumnData::U64(t.ev_seq.clone()),
            },
            ArrowColumn {
                name: "stream_id",
                format: "I",
                buffer: ArrowColumnData::U32(t.ev_stream_id.clone()),
            },
            ArrowColumn {
                name: "event_type",
                format: "S",
                buffer: ArrowColumnData::U16(t.ev_type.clone()),
            },
            ArrowColumn {
                name: "flags",
                format: "S",
                buffer: ArrowColumnData::U16(t.ev_flags.clone()),
            },
        ];
        Ok(PyArrowResultStream::from_columns("events", rows, cols))
    }

    fn export_fills(&self) -> PyResult<PyArrowResultStream> {
        let k = self.kernel_ref()?;
        if k.state() == HandleState::Running {
            return Err(ReentrantError::new_err("Cannot export while Running"));
        }
        let t = self.tables.borrow();
        let rows = t.fills_ts.len();
        let cols = vec![
            ArrowColumn {
                name: "timestamp_ns",
                format: "l",
                buffer: ArrowColumnData::I64(t.fills_ts.clone()),
            },
            ArrowColumn {
                name: "sequence_id",
                format: "L",
                buffer: ArrowColumnData::U64(t.fills_seq.clone()),
            },
            ArrowColumn {
                name: "action_id",
                format: "L",
                buffer: ArrowColumnData::U64(t.fills_action_id.clone()),
            },
            ArrowColumn {
                name: "instrument_id",
                format: "I",
                buffer: ArrowColumnData::U32(t.fills_instrument.clone()),
            },
            ArrowColumn {
                name: "side",
                format: "c",
                buffer: ArrowColumnData::I8(t.fills_side.clone()),
            },
            ArrowColumn {
                name: "fill_price",
                format: "l",
                buffer: ArrowColumnData::I64(t.fills_price.clone()),
            },
            ArrowColumn {
                name: "fill_qty",
                format: "l",
                buffer: ArrowColumnData::I64(t.fills_qty.clone()),
            },
            ArrowColumn {
                name: "fee",
                format: "l",
                buffer: ArrowColumnData::I64(t.fills_fee.clone()),
            },
        ];
        Ok(PyArrowResultStream::from_columns("fills", rows, cols))
    }

    fn export_equity(&self) -> PyResult<PyArrowResultStream> {
        let k = self.kernel_ref()?;
        if k.state() == HandleState::Running {
            return Err(ReentrantError::new_err("Cannot export while Running"));
        }
        let t = self.tables.borrow();
        let rows = t.eq_ts.len();
        let cols = vec![
            ArrowColumn {
                name: "timestamp_ns",
                format: "l",
                buffer: ArrowColumnData::I64(t.eq_ts.clone()),
            },
            ArrowColumn {
                name: "event_count",
                format: "L",
                buffer: ArrowColumnData::U64(t.eq_count.clone()),
            },
            ArrowColumn {
                name: "cash",
                format: "l",
                buffer: ArrowColumnData::I64(t.eq_cash.clone()),
            },
            ArrowColumn {
                name: "position_value",
                format: "l",
                buffer: ArrowColumnData::I64(t.eq_pos.clone()),
            },
            ArrowColumn {
                name: "total_equity",
                format: "l",
                buffer: ArrowColumnData::I64(t.eq_total.clone()),
            },
        ];
        Ok(PyArrowResultStream::from_columns(
            "equity_curve",
            rows,
            cols,
        ))
    }

    fn export_transitions(&self) -> PyResult<PyArrowResultStream> {
        let k = self.kernel_ref()?;
        if k.state() == HandleState::Running {
            return Err(ReentrantError::new_err("Cannot export while Running"));
        }
        let t = self.tables.borrow();
        let rows = t.tr_ts.len();
        let cols = vec![
            ArrowColumn {
                name: "timestamp_ns",
                format: "l",
                buffer: ArrowColumnData::I64(t.tr_ts.clone()),
            },
            ArrowColumn {
                name: "sequence_id",
                format: "L",
                buffer: ArrowColumnData::U64(t.tr_seq.clone()),
            },
            ArrowColumn {
                name: "from_state",
                format: "S",
                buffer: ArrowColumnData::U16(t.tr_from.clone()),
            },
            ArrowColumn {
                name: "to_state",
                format: "S",
                buffer: ArrowColumnData::U16(t.tr_to.clone()),
            },
            ArrowColumn {
                name: "reason_code",
                format: "S",
                buffer: ArrowColumnData::U16(t.tr_reason.clone()),
            },
        ];
        Ok(PyArrowResultStream::from_columns(
            "state_transitions",
            rows,
            cols,
        ))
    }

    fn close(&mut self) -> PyResult<()> {
        if let Some(k) = self.kernel.take() {
            if k.state() == HandleState::Running {
                self.kernel = Some(k);
                return Err(ReentrantError::new_err("Cannot close while Running"));
            }
            let _ = k.destroy_multi_with_trace();
        }
        Ok(())
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<Py<PyAny>>,
        _exc_val: Option<Py<PyAny>>,
        _exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        self.close()?;
        Ok(false)
    }

    /// V-04 / V-06 テスト用: 境界内部のパニック捕捉および Poisoned 遷移を強制発火させる。
    fn _debug_trigger_internal_panic(&self, py: Python<'_>) -> PyResult<()> {
        let k = self.kernel_ref()?;
        let outcome = catch_unwind(AssertUnwindSafe(|| -> i32 {
            let _ = ACTION_PAYLOAD_OFFSET;
            panic!("simulated internal Rust panic inside Python boundary");
        }));
        match outcome {
            Ok(_) => Ok(()),
            Err(_) => {
                k.poison();
                Err(map_error_code(py, ERR_PANIC, 0, None))
            }
        }
    }
}

#[pyfunction]
fn encode_tick_payload<'py>(
    py: Python<'py>,
    instrument_id: u32,
    side: i8,
    price: i64,
    qty: i64,
) -> Bound<'py, PyBytes> {
    let mut buf = [0u8; 64];
    ek_finance::Tick {
        instrument_id,
        side,
        price,
        qty,
    }
    .encode_into(&mut buf);
    PyBytes::new(py, &buf)
}

#[pyfunction]
fn decode_tick_payload(payload: &[u8]) -> PyResult<(u32, i8, i64, i64)> {
    let t = ek_finance::Tick::decode(payload).ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err("Tick payload must be at least 24 bytes")
    })?;
    Ok((t.instrument_id, t.side, t.price, t.qty))
}

#[pyfunction]
fn encode_bar_payload<'py>(
    py: Python<'py>,
    instrument_id: u32,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: i64,
) -> Bound<'py, PyBytes> {
    let mut buf = [0u8; 64];
    ek_finance::Bar {
        instrument_id,
        open,
        high,
        low,
        close,
        volume,
    }
    .encode_into(&mut buf);
    PyBytes::new(py, &buf)
}

#[pyfunction]
fn decode_bar_payload(payload: &[u8]) -> PyResult<(u32, i64, i64, i64, i64, i64)> {
    let b = ek_finance::Bar::decode(payload).ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err("Bar payload must be at least 48 bytes")
    })?;
    Ok((b.instrument_id, b.open, b.high, b.low, b.close, b.volume))
}

#[pyfunction]
fn encode_fill_payload<'py>(
    py: Python<'py>,
    action_id: u64,
    instrument_id: u32,
    side: i8,
    fill_price: i64,
    fill_qty: i64,
    fee: i64,
) -> Bound<'py, PyBytes> {
    let mut buf = [0u8; 64];
    ek_finance::Fill {
        action_id,
        instrument_id,
        side,
        fill_price,
        fill_qty,
        fee,
    }
    .encode_into(&mut buf);
    PyBytes::new(py, &buf)
}

#[pyfunction]
fn decode_fill_payload(payload: &[u8]) -> PyResult<(u64, u32, i8, i64, i64, i64)> {
    let f = ek_finance::Fill::decode(payload).ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err("Fill payload must be at least 40 bytes")
    })?;
    Ok((
        f.action_id,
        f.instrument_id,
        f.side,
        f.fill_price,
        f.fill_qty,
        f.fee,
    ))
}

#[pymodule]
fn _core(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("OK", OK)?;
    m.add("STEP_FINISHED", STEP_FINISHED)?;
    m.add("RUN_LIMIT_REACHED", RUN_LIMIT_REACHED)?;
    m.add("RUN_SNAPSHOT_REQUESTED", RUN_SNAPSHOT_REQUESTED)?;
    m.add("DEFAULT_STRATEGY_EVENT_MASK", DEFAULT_STRATEGY_EVENT_MASK)?;

    m.add_class::<PyKernelConfig>()?;
    m.add_class::<PyStepResult>()?;
    m.add_class::<PyEventRecordView>()?;
    m.add_class::<PyEventBatchView>()?;
    m.add_class::<PyHistoryView>()?;
    m.add_class::<PyStrategyArenaView>()?;
    m.add_class::<PyStrategyContext>()?;
    m.add_class::<PyInMemoryEventFeed>()?;
    m.add_class::<PyNullEnvironment>()?;
    m.add_class::<PyNativeNoopStrategy>()?;
    m.add_class::<PyNativePeriodicStrategy>()?;
    m.add_class::<PyNativeSmaCrossStrategy>()?;
    m.add_class::<PySimExecution>()?;
    m.add_class::<PyKernel>()?;
    m.add_class::<PyArrowResultStream>()?;
    m.add_class::<PyDiskSnapshotPort>()?;
    m.add_class::<PyDiskTraceSink>()?;

    m.add_function(wrap_pyfunction!(encode_tick_payload, m)?)?;
    m.add_function(wrap_pyfunction!(decode_tick_payload, m)?)?;
    m.add_function(wrap_pyfunction!(encode_bar_payload, m)?)?;
    m.add_function(wrap_pyfunction!(decode_bar_payload, m)?)?;
    m.add_function(wrap_pyfunction!(encode_fill_payload, m)?)?;
    m.add_function(wrap_pyfunction!(decode_fill_payload, m)?)?;

    m.add("KernelError", py.get_type::<KernelError>())?;
    m.add("KernelFatalError", py.get_type::<KernelFatalError>())?;
    m.add("KernelCapacityError", py.get_type::<KernelCapacityError>())?;
    m.add(
        "ActionQueueFullError",
        py.get_type::<ActionQueueFullError>(),
    )?;
    m.add("KernelPoisonedError", py.get_type::<KernelPoisonedError>())?;
    m.add("ReentrantError", py.get_type::<ReentrantError>())?;
    m.add(
        "SnapshotUnsupportedError",
        py.get_type::<SnapshotUnsupportedError>(),
    )?;
    m.add("SnapshotIoError", py.get_type::<SnapshotIoError>())?;
    m.add(
        "SnapshotRestoreError",
        py.get_type::<SnapshotRestoreError>(),
    )?;
    m.add(
        "CausalityViolationError",
        py.get_type::<CausalityViolationError>(),
    )?;
    m.add(
        "SequenceViolationError",
        py.get_type::<SequenceViolationError>(),
    )?;
    m.add("PortFailureError", py.get_type::<PortFailureError>())?;
    m.add("ResultOverflowError", py.get_type::<ResultOverflowError>())?;
    m.add(
        "StrategyFailureError",
        py.get_type::<StrategyFailureError>(),
    )?;
    m.add("KernelPanicError", py.get_type::<KernelPanicError>())?;
    Ok(())
}
