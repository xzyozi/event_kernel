//! Python 境界の型ラッパ・`ViewGuard` 付きゼロコピービュー・`StrategyContext`。

#![allow(unsafe_code)]

use std::cell::{Cell, UnsafeCell};
use std::ffi::{c_int, c_void};
use std::rc::Rc;

use ek_core::{
    Action, DEFAULT_STRATEGY_EVENT_MASK, ERR_INVALID_ARGUMENT, ERR_QUEUE_FULL, EventHeader,
    KernelConfig, OK, Prng, StepResult, ViewToken,
};
use pyo3::exceptions::{PyIndexError, PyRuntimeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PySlice};

use crate::errors::{ActionQueueFullError, KernelError, ensure_valid};

/// # Safety
/// 呼び出し元（コールバック終了時）が `ViewGuard` により `PyStrategyContext` を無効化し、
/// 返された生ポインタが元の `submit_dyn` の生存期間を超えて参照されないこと。
pub(crate) unsafe fn erase_submit_lifetime(
    submit_dyn: &mut dyn FnMut(&Action<'_>) -> i32,
) -> *mut (dyn FnMut(&Action<'_>) -> i32 + 'static) {
    unsafe {
        std::mem::transmute::<
            *mut dyn FnMut(&Action<'_>) -> i32,
            *mut (dyn FnMut(&Action<'_>) -> i32 + 'static),
        >(submit_dyn)
    }
}

/// `KernelConfig`（EK-IF-001 4.2.1節）。
#[pyclass(
    name = "KernelConfig",
    module = "event_kernel._core",
    frozen,
    from_py_object
)]
#[derive(Clone, Copy)]
pub struct PyKernelConfig {
    pub(crate) inner: KernelConfig,
}

#[pymethods]
impl PyKernelConfig {
    #[new]
    #[pyo3(signature = (
        history_ring_len,
        arena_size,
        strategy_arena_offset=0,
        strategy_arena_size=0,
        action_queue_capacity=1024,
        payload_record_size=64,
        prng_seed=0,
        env_state_max_bytes=1024,
        feed_token_max_bytes=4096,
        hash_interval=0,
        trace_enabled=false,
        max_total_bytes=268_435_456,
        strategy_event_mask=DEFAULT_STRATEGY_EVENT_MASK,
        strategy_batch_size=1,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        history_ring_len: u32,
        arena_size: u64,
        strategy_arena_offset: u64,
        strategy_arena_size: u64,
        action_queue_capacity: u32,
        payload_record_size: u32,
        prng_seed: u64,
        env_state_max_bytes: u32,
        feed_token_max_bytes: u32,
        hash_interval: u64,
        trace_enabled: bool,
        max_total_bytes: u64,
        strategy_event_mask: u32,
        strategy_batch_size: u32,
    ) -> PyResult<Self> {
        if history_ring_len == 0
            || !arena_size.is_multiple_of(8)
            || !strategy_arena_offset.is_multiple_of(8)
            || !strategy_arena_size.is_multiple_of(8)
            || action_queue_capacity == 0
            || !payload_record_size.is_multiple_of(8)
            || payload_record_size < 16
            || !env_state_max_bytes.is_multiple_of(8)
            || feed_token_max_bytes == 0
            || strategy_batch_size == 0
        {
            return Err(PyValueError::new_err(
                "Invalid KernelConfig field constraint",
            ));
        }
        let end = strategy_arena_offset
            .checked_add(strategy_arena_size)
            .ok_or_else(|| PyValueError::new_err("strategy_arena overflow"))?;
        if end > arena_size {
            return Err(PyValueError::new_err(
                "strategy_arena_offset + strategy_arena_size exceeds arena_size",
            ));
        }
        Ok(Self {
            inner: KernelConfig {
                history_ring_len,
                arena_size,
                strategy_arena_offset,
                strategy_arena_size,
                action_queue_capacity,
                payload_record_size,
                prng_seed,
                env_state_max_bytes,
                feed_token_max_bytes,
                hash_interval,
                trace_enabled,
                max_total_bytes,
                strategy_event_mask,
                strategy_batch_size,
            },
        })
    }

    #[getter]
    fn history_ring_len(&self) -> u32 {
        self.inner.history_ring_len
    }

    #[getter]
    fn arena_size(&self) -> u64 {
        self.inner.arena_size
    }

    #[getter]
    fn strategy_arena_offset(&self) -> u64 {
        self.inner.strategy_arena_offset
    }

    #[getter]
    fn strategy_arena_size(&self) -> u64 {
        self.inner.strategy_arena_size
    }

    #[getter]
    fn action_queue_capacity(&self) -> u32 {
        self.inner.action_queue_capacity
    }

    #[getter]
    fn payload_record_size(&self) -> u32 {
        self.inner.payload_record_size
    }

    #[getter]
    fn prng_seed(&self) -> u64 {
        self.inner.prng_seed
    }

    #[getter]
    fn env_state_max_bytes(&self) -> u32 {
        self.inner.env_state_max_bytes
    }

    #[getter]
    fn feed_token_max_bytes(&self) -> u32 {
        self.inner.feed_token_max_bytes
    }

    #[getter]
    fn hash_interval(&self) -> u64 {
        self.inner.hash_interval
    }

    #[getter]
    fn trace_enabled(&self) -> bool {
        self.inner.trace_enabled
    }

    #[getter]
    fn max_total_bytes(&self) -> u64 {
        self.inner.max_total_bytes
    }

    #[getter]
    fn strategy_event_mask(&self) -> u32 {
        self.inner.strategy_event_mask
    }

    #[getter]
    fn strategy_batch_size(&self) -> u32 {
        self.inner.strategy_batch_size
    }
}

/// `StepResult`（EK-IF-001 4.1.2 / 4.2.1節）。
#[pyclass(name = "StepResult", module = "event_kernel._core", frozen)]
#[derive(Clone, Copy)]
pub struct PyStepResult {
    #[pyo3(get)]
    pub status: i32,
    #[pyo3(get)]
    pub detail: i32,
    #[pyo3(get)]
    pub processed_event_count: u64,
    #[pyo3(get)]
    pub now_ns: i64,
}

impl From<StepResult> for PyStepResult {
    fn from(r: StepResult) -> Self {
        Self {
            status: r.status,
            detail: r.detail,
            processed_event_count: r.processed_event_count,
            now_ns: r.now_ns,
        }
    }
}

/// コールバック内のみ有効なイベントレコードビュー（V-05 / QG-013）。
#[pyclass(name = "EventRecordView", module = "event_kernel._core", unsendable)]
pub struct PyEventRecordView {
    pub(crate) header: EventHeader,
    pub(crate) payload: Vec<u8>,
    pub(crate) token: ViewToken,
}

#[pymethods]
impl PyEventRecordView {
    #[getter]
    fn timestamp_ns(&self) -> PyResult<i64> {
        ensure_valid(&self.token)?;
        Ok(self.header.timestamp_ns)
    }

    #[getter]
    fn sequence_id(&self) -> PyResult<u64> {
        ensure_valid(&self.token)?;
        Ok(self.header.sequence_id)
    }

    #[getter]
    fn stream_id(&self) -> PyResult<u32> {
        ensure_valid(&self.token)?;
        Ok(self.header.stream_id)
    }

    #[getter]
    fn event_type(&self) -> PyResult<u16> {
        ensure_valid(&self.token)?;
        Ok(self.header.event_type)
    }

    #[getter]
    fn flags(&self) -> PyResult<u16> {
        ensure_valid(&self.token)?;
        Ok(self.header.flags)
    }

    #[getter]
    fn payload_idx(&self) -> PyResult<u64> {
        ensure_valid(&self.token)?;
        Ok(self.header.payload_idx)
    }

    #[getter]
    fn payload<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        ensure_valid(&self.token)?;
        Ok(PyBytes::new(py, &self.payload))
    }
}

/// 連続メモリに保持したイベントバッチビュー（`on_events(ctx, batch)` / V-01 / V-05）。
#[pyclass(name = "EventBatchView", module = "event_kernel._core", unsendable)]
pub struct PyEventBatchView {
    pub(crate) headers: Vec<EventHeader>,
    pub(crate) payloads: Vec<u8>,
    pub(crate) payload_stride: usize,
    pub(crate) timestamps_buf: Vec<i64>,
    pub(crate) active_exports: Cell<usize>,
    pub(crate) token: ViewToken,
}

#[pymethods]
impl PyEventBatchView {
    fn __len__(&self) -> PyResult<usize> {
        ensure_valid(&self.token)?;
        Ok(self.headers.len())
    }

    fn __getitem__(&self, index: isize) -> PyResult<PyEventRecordView> {
        ensure_valid(&self.token)?;
        let len = self.headers.len() as isize;
        let idx = if index < 0 { len + index } else { index };
        if idx < 0 || idx >= len {
            return Err(PyIndexError::new_err("EventBatchView index out of range"));
        }
        let u = idx as usize;
        let start = u * self.payload_stride;
        let end = start + self.payload_stride;
        Ok(PyEventRecordView {
            header: self.headers[u],
            payload: self.payloads[start..end].to_vec(),
            token: self.token.clone(),
        })
    }

    /// ゼロコピー NumPy 閲覧向けバッファプロトコル（タイムスタンプ `int64` 連続配列）。
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        let this = slf.borrow();
        ensure_valid(&this.token)?;
        if (flags & ffi::PyBUF_WRITABLE) != 0 {
            return Err(PyRuntimeError::new_err(
                "EventBatchView buffer is read-only",
            ));
        }
        if view.is_null() {
            return Err(PyValueError::new_err("Null Py_buffer"));
        }
        let byte_len = std::mem::size_of_val(this.timestamps_buf.as_slice()) as ffi::Py_ssize_t;
        let rc = unsafe {
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                this.timestamps_buf.as_ptr() as *mut c_void,
                byte_len,
                1,
                flags,
            )
        };
        if rc != 0 {
            return Err(PyErr::fetch(slf.py()));
        }
        this.active_exports.set(this.active_exports.get() + 1);
        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {
        self.active_exports
            .set(self.active_exports.get().saturating_sub(1));
    }
}

/// 履歴ウィンドウの読み取り専用ビュー（V-05 / QG-013）。
#[pyclass(name = "HistoryView", module = "event_kernel._core", unsendable)]
pub struct PyHistoryView {
    pub(crate) records: Vec<(EventHeader, Vec<u8>)>,
    pub(crate) token: ViewToken,
}

#[pymethods]
impl PyHistoryView {
    fn __len__(&self) -> PyResult<usize> {
        ensure_valid(&self.token)?;
        Ok(self.records.len())
    }

    fn __getitem__(&self, index: isize) -> PyResult<PyEventRecordView> {
        ensure_valid(&self.token)?;
        let len = self.records.len() as isize;
        let idx = if index < 0 { len + index } else { index };
        if idx < 0 || idx >= len {
            return Err(PyIndexError::new_err("HistoryView index out of range"));
        }
        let (header, payload) = &self.records[idx as usize];
        Ok(PyEventRecordView {
            header: *header,
            payload: payload.clone(),
            token: self.token.clone(),
        })
    }

    fn latest(&self) -> PyResult<Option<PyEventRecordView>> {
        ensure_valid(&self.token)?;
        Ok(self
            .records
            .last()
            .map(|(header, payload)| PyEventRecordView {
                header: *header,
                payload: payload.clone(),
                token: self.token.clone(),
            }))
    }
}

/// `StrategyArena` バッファ（`Py_buffer` 公開時もメモリ安全を保証）。
pub(crate) struct ArenaBufferBox {
    pub(crate) bytes: UnsafeCell<Vec<u8>>,
    pub(crate) active_exports: Cell<usize>,
}

/// 書き込み可能 `StrategyArena` ビュー（V-05 / QG-013）。
#[pyclass(name = "StrategyArenaView", module = "event_kernel._core", unsendable)]
pub struct PyStrategyArenaView {
    pub(crate) backing: Rc<ArenaBufferBox>,
    pub(crate) token: ViewToken,
}

#[pymethods]
impl PyStrategyArenaView {
    fn __len__(&self) -> PyResult<usize> {
        ensure_valid(&self.token)?;
        let len = unsafe { (*self.backing.bytes.get()).len() };
        Ok(len)
    }

    fn tobytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        ensure_valid(&self.token)?;
        let slice = unsafe { &*self.backing.bytes.get() };
        Ok(PyBytes::new(py, slice))
    }

    fn __getitem__(&self, index: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        ensure_valid(&self.token)?;
        let py = index.py();
        let slice = unsafe { &*self.backing.bytes.get() };
        if let Ok(slice_obj) = index.cast::<PySlice>() {
            let indices = slice_obj.indices(slice.len() as isize)?;
            let mut out = Vec::with_capacity(indices.slicelength);
            let mut cur = indices.start;
            for _ in 0..indices.slicelength {
                out.push(slice[cur as usize]);
                cur += indices.step;
            }
            return Ok(PyBytes::new(py, &out).into_any().unbind());
        }
        let raw_idx: isize = index.extract()?;
        let len = slice.len() as isize;
        let idx = if raw_idx < 0 { len + raw_idx } else { raw_idx };
        if idx < 0 || idx >= len {
            return Err(PyIndexError::new_err(
                "StrategyArenaView index out of range",
            ));
        }
        Ok(slice[idx as usize].into_pyobject(py)?.into_any().unbind())
    }

    fn __setitem__(&self, index: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        ensure_valid(&self.token)?;
        let slice = unsafe { &mut *self.backing.bytes.get() };
        if let Ok(slice_obj) = index.cast::<PySlice>() {
            let indices = slice_obj.indices(slice.len() as isize)?;
            let src: Vec<u8> = value.extract()?;
            if src.len() != indices.slicelength {
                return Err(PyValueError::new_err("slice assignment length mismatch"));
            }
            let mut cur = indices.start;
            for byte in src {
                slice[cur as usize] = byte;
                cur += indices.step;
            }
            return Ok(());
        }
        let raw_idx: isize = index.extract()?;
        let len = slice.len() as isize;
        let idx = if raw_idx < 0 { len + raw_idx } else { raw_idx };
        if idx < 0 || idx >= len {
            return Err(PyIndexError::new_err(
                "StrategyArenaView index out of range",
            ));
        }
        let byte: u8 = value.extract()?;
        slice[idx as usize] = byte;
        Ok(())
    }

    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        let this = slf.borrow();
        ensure_valid(&this.token)?;
        if view.is_null() {
            return Err(PyValueError::new_err("Null Py_buffer"));
        }
        let ptr = unsafe { (*this.backing.bytes.get()).as_mut_ptr() };
        let len = unsafe { (*this.backing.bytes.get()).len() as ffi::Py_ssize_t };
        let rc = unsafe { ffi::PyBuffer_FillInfo(view, slf.as_ptr(), ptr.cast(), len, 0, flags) };
        if rc != 0 {
            return Err(PyErr::fetch(slf.py()));
        }
        this.backing
            .active_exports
            .set(this.backing.active_exports.get() + 1);
        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {
        self.backing
            .active_exports
            .set(self.backing.active_exports.get().saturating_sub(1));
    }
}

/// 戦略コールバック内へ渡されるコンテキスト（EK-IF-001 4.2.2節）。
#[pyclass(name = "StrategyContext", module = "event_kernel._core", unsendable)]
pub struct PyStrategyContext {
    pub(crate) now_ns: i64,
    pub(crate) history: Py<PyHistoryView>,
    pub(crate) strategy_arena: Py<PyStrategyArenaView>,
    pub(crate) prng_ptr: *mut Prng,
    pub(crate) submit_fn: *mut dyn FnMut(&Action<'_>) -> i32,
    pub(crate) token: ViewToken,
}

#[pymethods]
impl PyStrategyContext {
    #[getter]
    fn now_ns(&self) -> PyResult<i64> {
        ensure_valid(&self.token)?;
        Ok(self.now_ns)
    }

    #[getter]
    fn history(&self, py: Python<'_>) -> PyResult<Py<PyHistoryView>> {
        ensure_valid(&self.token)?;
        Ok(self.history.clone_ref(py))
    }

    #[getter]
    fn strategy_arena(&self, py: Python<'_>) -> PyResult<Py<PyStrategyArenaView>> {
        ensure_valid(&self.token)?;
        Ok(self.strategy_arena.clone_ref(py))
    }

    fn prng_next_u64(&self) -> PyResult<u64> {
        ensure_valid(&self.token)?;
        let rng = unsafe { &mut *self.prng_ptr };
        Ok(rng.next_u64())
    }

    #[pyo3(signature = (action_kind, latency_ns, payload=None))]
    fn submit_action(
        &self,
        action_kind: u16,
        latency_ns: i64,
        payload: Option<&[u8]>,
    ) -> PyResult<i32> {
        ensure_valid(&self.token)?;
        let action = Action {
            action_kind,
            latency_ns,
            payload: payload.unwrap_or(&[]),
        };
        let submit = unsafe { &mut *self.submit_fn };
        let rc = submit(&action);
        match rc {
            OK => Ok(OK),
            ERR_QUEUE_FULL => Err(ActionQueueFullError::new_err("Action queue is full")),
            ERR_INVALID_ARGUMENT => Err(PyValueError::new_err("Invalid action arguments")),
            other => Err(KernelError::new_err(format!("submit_action error {other}"))),
        }
    }
}
