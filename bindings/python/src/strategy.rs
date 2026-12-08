//! Python 戦略アダプタおよびネイティブ Rust 戦略ラッパ。

#![allow(unsafe_code)]

use std::cell::{Cell, RefCell, UnsafeCell};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use ek_core::{
    Action, Context, EventHeader, EventRecord, Prng, Strategy, StrategyStatus, ViewLease, ViewToken,
};
use pyo3::prelude::*;

use crate::errors::{ReentrantError, extract_strategy_status};
use crate::ports::{PyExecKind, ResultTables};
use crate::views::{
    ArenaBufferBox, PyEventBatchView, PyEventRecordView, PyHistoryView, PyStrategyArenaView,
    PyStrategyContext, erase_submit_lifetime,
};

/// 無状態・何もしないネイティブ Rust 戦略（最大スループット測定・純フィード検証用）。
#[pyclass(name = "NativeNoopStrategy", module = "event_kernel._core")]
#[derive(Clone, Default)]
pub struct PyNativeNoopStrategy;

#[pymethods]
impl PyNativeNoopStrategy {
    #[new]
    fn new() -> Self {
        Self
    }
}

/// 一定間隔でアクションを投入する汎用ネイティブ Rust 戦略（Python 境界往復ゼロ）。
#[pyclass(name = "NativePeriodicStrategy", module = "event_kernel._core")]
#[derive(Clone)]
pub struct PyNativePeriodicStrategy {
    action_kind: u16,
    latency_ns: i64,
    interval: u64,
    event_type_filter: Option<u16>,
    payload: Vec<u8>,
    seen: u64,
}

#[pymethods]
impl PyNativePeriodicStrategy {
    #[new]
    #[pyo3(signature = (action_kind=1, latency_ns=5, interval=1, event_type_filter=None, payload=None))]
    fn new(
        action_kind: u16,
        latency_ns: i64,
        interval: u64,
        event_type_filter: Option<u16>,
        payload: Option<Vec<u8>>,
    ) -> PyResult<Self> {
        if interval == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "interval must be >= 1",
            ));
        }
        if latency_ns < 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "latency_ns must be >= 0",
            ));
        }
        Ok(Self {
            action_kind,
            latency_ns,
            interval,
            event_type_filter,
            payload: payload.unwrap_or_default(),
            seen: 0,
        })
    }
}

impl Strategy for PyNativePeriodicStrategy {
    #[inline]
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        if let Some(expected) = self.event_type_filter
            && event.header.event_type != expected
        {
            return 0;
        }
        self.seen += 1;
        if self.seen.is_multiple_of(self.interval) {
            let action = Action {
                action_kind: self.action_kind,
                latency_ns: self.latency_ns,
                payload: &self.payload,
            };
            let _ = context.submit_action(&action);
        }
        0
    }
}

/// 金融ドメイン向けネイティブ Rust 移動平均クロス戦略（Python 境界往復ゼロ）。
#[pyclass(name = "NativeSmaCrossStrategy", module = "event_kernel._core")]
#[derive(Clone)]
pub struct PyNativeSmaCrossStrategy {
    pub(crate) inner: ek_finance::SmaCrossStrategy,
}

#[pymethods]
impl PyNativeSmaCrossStrategy {
    #[new]
    #[pyo3(signature = (instrument_id=0, short_window=5, long_window=20, order_qty=1, latency_ns=5, action_kind=1))]
    fn new(
        instrument_id: u32,
        short_window: usize,
        long_window: usize,
        order_qty: i64,
        latency_ns: i64,
        action_kind: u16,
    ) -> PyResult<Self> {
        let inner = ek_finance::SmaCrossStrategy::new(
            instrument_id,
            short_window,
            long_window,
            order_qty,
            latency_ns,
            action_kind,
        )
        .map_err(|_| {
            pyo3::exceptions::PyValueError::new_err(
                "invalid SmaCrossStrategy parameters (require 1 <= short_window < long_window, order_qty > 0, latency_ns >= 0)",
            )
        })?;
        Ok(Self { inner })
    }
}

pub(crate) enum NativeStrategy {
    Noop,
    Periodic(PyNativePeriodicStrategy),
    SmaCross(ek_finance::SmaCrossStrategy),
}

pub(crate) enum PyStrategyKind {
    Native(NativeStrategy),
    PythonObj(Py<PyAny>),
}

pub(crate) struct PyStrategyAdapter {
    pub(crate) kind: PyStrategyKind,
    pub(crate) lease: ViewLease,
    pub(crate) arena_box: Rc<ArenaBufferBox>,
    pub(crate) exec_kind: Rc<RefCell<PyExecKind>>,
    pub(crate) last_py_err: Rc<RefCell<Option<PyErr>>>,
    pub(crate) leaked_buffer: Rc<Cell<bool>>,
    pub(crate) tables: Rc<RefCell<ResultTables>>,
}

impl PyStrategyAdapter {
    fn sync_arena_from_core(&self, src: &[u8]) {
        let dst = unsafe { &mut *self.arena_box.bytes.get() };
        if dst.len() != src.len() {
            dst.resize(src.len(), 0);
        }
        dst.copy_from_slice(src);
    }

    fn sync_arena_to_core(&self, dst: &mut [u8]) {
        let src = unsafe { &*self.arena_box.bytes.get() };
        if src.len() == dst.len() {
            dst.copy_from_slice(src);
        }
    }

    /// `memoryview` リーク時は旧バッファを切り離し、以後の Rust 書換による UB を防ぐ（#37）。
    fn isolate_leaked_arena(&mut self) {
        let len = unsafe { (*self.arena_box.bytes.get()).len() };
        self.arena_box = Rc::new(ArenaBufferBox {
            bytes: UnsafeCell::new(vec![0u8; len]),
            active_exports: Cell::new(0),
        });
    }

    fn query_equity_snapshot(&self, py: Python<'_>) -> PyResult<(i64, i64)> {
        let kind = self
            .exec_kind
            .try_borrow()
            .map_err(|_| ReentrantError::new_err("Execution port reentrant borrow"))?;
        match &*kind {
            PyExecKind::Null => Ok((0, 0)),
            PyExecKind::Native(sim) => Ok(sim.equity_snapshot()),
            PyExecKind::PythonObj(obj) => {
                if !obj.bind(py).hasattr("equity_snapshot").unwrap_or(false) {
                    return Ok((0, 0));
                }
                obj.call_method0(py, "equity_snapshot")?.extract(py)
            }
        }
    }

    fn record_equity_row(&self, now_ns: i64, event_count: u64, cash: i64, pos_val: i64) {
        let mut t = self.tables.borrow_mut();
        t.eq_ts.push(now_ns);
        t.eq_count.push(event_count);
        t.eq_cash.push(cash);
        t.eq_pos.push(pos_val);
        t.eq_total.push(cash.saturating_add(pos_val));
    }

    fn build_strategy_context(
        &self,
        py: Python<'_>,
        context: &mut Context<'_>,
        prng_copy: &mut Prng,
        submit_ptr: *mut (dyn FnMut(&Action<'_>) -> i32 + 'static),
        token: &ViewToken,
    ) -> PyResult<Py<PyStrategyContext>> {
        let mut hist_records = Vec::with_capacity(context.history().len());
        for i in 0..context.history().len() {
            if let Some(rec) = context.history().get(i) {
                hist_records.push((rec.header, rec.payload.to_vec()));
            }
        }
        let py_hist = Py::new(
            py,
            PyHistoryView {
                records: hist_records,
                token: token.clone(),
            },
        )?;
        let py_arena = Py::new(
            py,
            PyStrategyArenaView {
                backing: Rc::clone(&self.arena_box),
                token: token.clone(),
            },
        )?;
        Py::new(
            py,
            PyStrategyContext {
                now_ns: context.now_ns(),
                history: py_hist,
                strategy_arena: py_arena,
                prng_ptr: prng_copy,
                submit_fn: submit_ptr,
                token: token.clone(),
            },
        )
    }

    fn execute_py_callback<F>(&mut self, context: &mut Context<'_>, invoke: F) -> StrategyStatus
    where
        F: FnOnce(
            Python<'_>,
            &Py<PyAny>,
            Py<PyStrategyContext>,
            &ViewToken,
        ) -> PyResult<(Py<PyAny>, bool)>,
    {
        let obj = match &self.kind {
            PyStrategyKind::PythonObj(obj) => Python::attach(|py| obj.clone_ref(py)),
            PyStrategyKind::Native(_) => return 0,
        };
        let mut status: StrategyStatus = 0;
        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            Python::attach(|py| {
                self.sync_arena_from_core(context.strategy_arena());
                let (guard, token) = self.lease.enter();
                let now_ns = context.now_ns();
                let event_count = context.processed_event_count();
                let mut prng_copy = context.rng().clone();
                let prng_ptr: *mut Prng = &mut prng_copy;
                let mut submit_closure = |action: &Action<'_>| context.submit_action(action);
                let submit_ptr = unsafe { erase_submit_lifetime(&mut submit_closure) };
                let py_ctx = match self.build_strategy_context(
                    py,
                    context,
                    &mut prng_copy,
                    submit_ptr,
                    &token,
                ) {
                    Ok(c) => c,
                    Err(e) => {
                        drop(guard);
                        *self.last_py_err.borrow_mut() = Some(e);
                        status = 1;
                        return;
                    }
                };

                let call_res = invoke(py, &obj, py_ctx, &token);
                // ViewGuard を明示的に drop し、残存エクスポートを確認する。
                drop(guard);
                let _ = prng_ptr;
                let arena_leaked = self.arena_box.active_exports.get() > 0;
                let extra_leaked = matches!(call_res, Ok((_, true)));
                if arena_leaked || extra_leaked {
                    // #37: 仕様上「状態変化なし（Poisoned にしない）」のため status=0 を返し、
                    // リーク中のバッファを切り離した上で Python 境界で RuntimeError を送出する。
                    if arena_leaked {
                        self.isolate_leaked_arena();
                    }
                    self.leaked_buffer.set(true);
                    return;
                }

                *context.rng() = prng_copy;
                self.sync_arena_to_core(context.strategy_arena());

                match call_res {
                    Ok((ret, _)) => match extract_strategy_status(py, ret) {
                        Ok(code) => status = code,
                        Err(e) => {
                            *self.last_py_err.borrow_mut() = Some(e);
                            status = 1;
                        }
                    },
                    Err(e) => {
                        *self.last_py_err.borrow_mut() = Some(e);
                        status = 1;
                    }
                }
                if status == 0 {
                    match self.query_equity_snapshot(py) {
                        Ok((cash, pos_val)) => {
                            self.record_equity_row(now_ns, event_count, cash, pos_val);
                        }
                        Err(e) => {
                            *self.last_py_err.borrow_mut() = Some(e);
                            status = 1;
                        }
                    }
                }
            });
        }));
        if let Err(payload) = panic_res {
            std::panic::resume_unwind(payload);
        }
        status
    }
    fn record_native_equity_if_needed(&self, now_ns: i64, event_count: u64) -> StrategyStatus {
        let Ok(kind) = self.exec_kind.try_borrow() else {
            return 1;
        };
        match &*kind {
            PyExecKind::Null => 0,
            PyExecKind::Native(sim) => {
                let (cash, pos_val) = sim.equity_snapshot();
                self.record_equity_row(now_ns, event_count, cash, pos_val);
                0
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("equity_snapshot").unwrap_or(false) {
                    self.record_equity_row(now_ns, event_count, 0, 0);
                    return 0;
                }
                match obj
                    .call_method0(py, "equity_snapshot")
                    .and_then(|r| r.extract::<(i64, i64)>(py))
                {
                    Ok((cash, pos_val)) => {
                        self.record_equity_row(now_ns, event_count, cash, pos_val);
                        0
                    }
                    Err(e) => {
                        *self.last_py_err.borrow_mut() = Some(e);
                        1
                    }
                }
            }),
        }
    }
}

impl Strategy for PyStrategyAdapter {
    fn on_event(&mut self, context: &mut Context<'_>, event: EventRecord<'_>) -> StrategyStatus {
        match &mut self.kind {
            PyStrategyKind::Native(native) => {
                let status = match native {
                    NativeStrategy::Noop => 0,
                    NativeStrategy::Periodic(s) => s.on_event(context, event),
                    NativeStrategy::SmaCross(s) => s.on_event(context, event),
                };
                if status == 0 {
                    return self.record_native_equity_if_needed(
                        context.now_ns(),
                        context.processed_event_count(),
                    );
                }
                status
            }
            PyStrategyKind::PythonObj(_) => {
                let header = event.header;
                let payload_vec = event.payload.to_vec();
                self.execute_py_callback(context, move |py, obj, py_ctx, token| {
                    let py_event = Py::new(
                        py,
                        PyEventRecordView {
                            header,
                            payload: payload_vec,
                            token: token.clone(),
                        },
                    )?;
                    let ret = obj.call_method1(py, "on_event", (py_ctx, py_event))?;
                    Ok((ret, false))
                })
            }
        }
    }

    fn on_events(
        &mut self,
        context: &mut Context<'_>,
        headers: &[EventHeader],
        payloads: &[u8],
        payload_stride: usize,
    ) -> StrategyStatus {
        let obj = match &self.kind {
            PyStrategyKind::Native(_) => {
                for (i, &hdr) in headers.iter().enumerate() {
                    let start = i.saturating_mul(payload_stride);
                    let end = start.saturating_add(payload_stride);
                    let payload = payloads.get(start..end).unwrap_or(&[]);
                    let status = self.on_event(
                        context,
                        EventRecord {
                            header: hdr,
                            payload,
                        },
                    );
                    if status != 0 {
                        return status;
                    }
                }
                return 0;
            }
            PyStrategyKind::PythonObj(obj) => obj,
        };
        let has_on_events = Python::attach(|py| obj.bind(py).hasattr("on_events").unwrap_or(false));
        if !has_on_events {
            for (i, &hdr) in headers.iter().enumerate() {
                let start = i.saturating_mul(payload_stride);
                let end = start.saturating_add(payload_stride);
                let payload = payloads.get(start..end).unwrap_or(&[]);
                let status = self.on_event(
                    context,
                    EventRecord {
                        header: hdr,
                        payload,
                    },
                );
                if status != 0 {
                    return status;
                }
            }
            return 0;
        }
        let headers_vec = headers.to_vec();
        let payloads_vec = payloads.to_vec();
        let timestamps_buf: Vec<i64> = headers.iter().map(|h| h.timestamp_ns).collect();
        self.execute_py_callback(context, move |py, obj, py_ctx, token| {
            let py_batch = Py::new(
                py,
                PyEventBatchView {
                    headers: headers_vec,
                    payloads: payloads_vec,
                    payload_stride,
                    timestamps_buf,
                    active_exports: Cell::new(0),
                    token: token.clone(),
                },
            )?;
            let batch_ref = py_batch.clone_ref(py);
            let call_res = obj.call_method1(py, "on_events", (py_ctx, py_batch));
            let leaked = batch_ref.borrow(py).active_exports.get() > 0;
            match call_res {
                Ok(ret) => Ok((ret, leaked)),
                Err(e) => {
                    if leaked {
                        // リーク検証を優先するためダミー戻り値＋leaked=true で中断
                        Ok((py.None(), true))
                    } else {
                        Err(e)
                    }
                }
            }
        })
    }
}
