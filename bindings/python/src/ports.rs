//! 外部ポート（Feed / Environment / Snapshot / Trace）および結果蓄積バッファ。

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use ek_adapters::{DiskSnapshotStore, DiskTraceSink};
use ek_core::{
    ERR_PORT_FAILURE, ERR_REENTRANT, ERR_SNAPSHOT_IO, EnvironmentPort, EventFeedPort, EventHeader,
    EventRecord, FeedPosition, HistoryView, PortError, Prng, SnapshotPort, TraceHeader,
    TraceRecord, TraceSink, event_type,
};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::errors::{capture_py_port_err, map_error_code};

/// 約定・資産推移・状態遷移の結果蓄積バッファ（IF-003 出力生成用）。
#[derive(Default)]
pub(crate) struct ResultTables {
    pub(crate) fills_ts: Vec<i64>,
    pub(crate) fills_seq: Vec<u64>,
    pub(crate) fills_action_id: Vec<u64>,
    pub(crate) fills_instrument: Vec<u32>,
    pub(crate) fills_side: Vec<i8>,
    pub(crate) fills_price: Vec<i64>,
    pub(crate) fills_qty: Vec<i64>,
    pub(crate) fills_fee: Vec<i64>,

    pub(crate) eq_ts: Vec<i64>,
    pub(crate) eq_count: Vec<u64>,
    pub(crate) eq_cash: Vec<i64>,
    pub(crate) eq_pos: Vec<i64>,
    pub(crate) eq_total: Vec<i64>,

    pub(crate) tr_ts: Vec<i64>,
    pub(crate) tr_seq: Vec<u64>,
    pub(crate) tr_from: Vec<u16>,
    pub(crate) tr_to: Vec<u16>,
    pub(crate) tr_reason: Vec<u16>,

    pub(crate) ev_ts: Vec<i64>,
    pub(crate) ev_seq: Vec<u64>,
    pub(crate) ev_stream_id: Vec<u32>,
    pub(crate) ev_type: Vec<u16>,
    pub(crate) ev_flags: Vec<u16>,
}

impl ResultTables {
    fn record_event(&mut self, header: EventHeader) {
        self.ev_ts.push(header.timestamp_ns);
        self.ev_seq.push(header.sequence_id);
        self.ev_stream_id.push(header.stream_id);
        self.ev_type.push(header.event_type);
        self.ev_flags.push(header.flags);
    }

    fn record_fill(&mut self, header: EventHeader, payload: &[u8]) {
        self.fills_ts.push(header.timestamp_ns);
        self.fills_seq.push(header.sequence_id);
        let fill = ek_finance::Fill::decode(payload).unwrap_or(ek_finance::Fill {
            action_id: header.sequence_id,
            instrument_id: header.stream_id,
            side: 1,
            fill_price: 0,
            fill_qty: 0,
            fee: 0,
        });
        self.fills_action_id.push(fill.action_id);
        self.fills_instrument.push(fill.instrument_id);
        self.fills_side.push(fill.side);
        self.fills_price.push(fill.fill_price);
        self.fills_qty.push(fill.fill_qty);
        self.fills_fee.push(fill.fee);
    }
}

/// 高速ネイティブ汎用イベントフィード（V-01 計測 / 決定論テスト用、純 Python フィードと併存可能）。
#[pyclass(name = "InMemoryEventFeed", module = "event_kernel._core")]
#[derive(Clone)]
pub struct PyInMemoryEventFeed {
    timestamps: Vec<i64>,
    stream_id: u32,
    event_type: u16,
    pos: usize,
}

#[pymethods]
impl PyInMemoryEventFeed {
    #[new]
    #[pyo3(signature = (timestamps, stream_id=0, event_type=1))]
    fn new(timestamps: Vec<i64>, stream_id: u32, event_type: u16) -> Self {
        Self {
            timestamps,
            stream_id,
            event_type,
            pos: 0,
        }
    }
}

pub(crate) enum PyFeedKind {
    Native(PyInMemoryEventFeed),
    PythonObj(Py<PyAny>),
}

pub(crate) struct PyFeedPortAdapter {
    pub(crate) kind: PyFeedKind,
    pub(crate) last_py_err: Rc<RefCell<Option<PyErr>>>,
}

impl EventFeedPort for PyFeedPortAdapter {
    fn peek_next_timestamp(&mut self) -> Result<Option<i64>, PortError> {
        match &mut self.kind {
            PyFeedKind::Native(n) => Ok(n.timestamps.get(n.pos).copied()),
            PyFeedKind::PythonObj(obj) => Python::attach(|py| {
                let res = capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method0(py, "peek_next_timestamp"),
                )?;
                if res.is_none(py) {
                    Ok(None)
                } else {
                    capture_py_port_err(
                        &self.last_py_err,
                        ERR_PORT_FAILURE,
                        res.extract::<i64>(py).map(Some),
                    )
                }
            }),
        }
    }

    fn pop_next(&mut self, header: &mut EventHeader, payload: &mut [u8]) -> Result<(), PortError> {
        match &mut self.kind {
            PyFeedKind::Native(n) => {
                let Some(&ts) = n.timestamps.get(n.pos) else {
                    return Err(PortError(ERR_PORT_FAILURE));
                };
                n.pos += 1;
                *header = EventHeader {
                    timestamp_ns: ts,
                    sequence_id: n.pos as u64,
                    stream_id: n.stream_id,
                    event_type: n.event_type,
                    flags: 0,
                    payload_idx: 0,
                };
                payload.fill(0);
                Ok(())
            }
            PyFeedKind::PythonObj(obj) => Python::attach(|py| {
                let tuple = capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method0(py, "pop_next"),
                )?;
                let bound = tuple.bind(py);
                let (ts, seq, stream_id, ev_type, flags, data): (i64, u64, u32, u16, u16, Vec<u8>) =
                    capture_py_port_err(&self.last_py_err, ERR_PORT_FAILURE, bound.extract())?;
                *header = EventHeader {
                    timestamp_ns: ts,
                    sequence_id: seq,
                    stream_id,
                    event_type: ev_type,
                    flags,
                    payload_idx: 0,
                };
                payload.fill(0);
                let n = payload.len().min(data.len());
                payload[..n].copy_from_slice(&data[..n]);
                Ok(())
            }),
        }
    }

    fn position(&self, out: &mut [u8]) -> Result<FeedPosition, PortError> {
        match &self.kind {
            PyFeedKind::Native(n) => {
                if out.len() < 8 {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                out[..8].copy_from_slice(&(n.pos as u64).to_le_bytes());
                Ok(FeedPosition {
                    seekable: true,
                    len: 8,
                })
            }
            PyFeedKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("position").unwrap_or(false) {
                    return Ok(FeedPosition {
                        seekable: false,
                        len: 0,
                    });
                }
                let res = capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method0(py, "position"),
                )?;
                let (seekable, token): (bool, Vec<u8>) =
                    capture_py_port_err(&self.last_py_err, ERR_PORT_FAILURE, res.extract(py))?;
                if !seekable {
                    return Ok(FeedPosition {
                        seekable: false,
                        len: 0,
                    });
                }
                if token.len() > out.len() {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                out[..token.len()].copy_from_slice(&token);
                Ok(FeedPosition {
                    seekable: true,
                    len: token.len(),
                })
            }),
        }
    }

    fn validate_position(&self, token: &[u8]) -> Result<(), PortError> {
        match &self.kind {
            PyFeedKind::Native(n) => {
                if token.len() != 8 {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                let idx = u64::from_le_bytes(token[..8].try_into().unwrap()) as usize;
                if idx <= n.timestamps.len() {
                    Ok(())
                } else {
                    Err(PortError(ERR_PORT_FAILURE))
                }
            }
            PyFeedKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("validate_position").unwrap_or(false) {
                    return Ok(());
                }
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(py, "validate_position", (PyBytes::new(py, token),)),
                )
                .map(|_| ())
            }),
        }
    }

    fn seek(&mut self, token: &[u8]) -> Result<(), PortError> {
        match &mut self.kind {
            PyFeedKind::Native(n) => {
                if token.len() != 8 {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                let idx = u64::from_le_bytes(token[..8].try_into().unwrap()) as usize;
                if idx > n.timestamps.len() {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                n.pos = idx;
                Ok(())
            }
            PyFeedKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("seek").unwrap_or(false) {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(py, "seek", (PyBytes::new(py, token),)),
                )
                .map(|_| ())
            }),
        }
    }
}

/// 高速ネイティブ約定モデル（V-01〜V-03 計測 / テスト用）。
#[pyclass(name = "SimExecution", module = "event_kernel._core")]
#[derive(Clone, Default)]
pub struct PySimExecution {
    pending: VecDeque<(EventHeader, Vec<u8>)>,
    delay_ns: i64,
    cash: i64,
    position_qty: i64,
    last_price: i64,
}

impl PySimExecution {
    fn apply_fill(&mut self, payload: &[u8]) {
        let fill = ek_finance::Fill::decode(payload).unwrap_or_default();
        let side = i64::from(if fill.side == 0 { 1 } else { fill.side });
        let signed_qty = side.saturating_mul(fill.fill_qty);
        let notional = signed_qty.saturating_mul(fill.fill_price);
        self.cash = self.cash.saturating_sub(notional).saturating_sub(fill.fee);
        self.position_qty = self.position_qty.saturating_add(signed_qty);
        self.last_price = fill.fill_price;
    }

    pub(crate) fn equity_snapshot(&self) -> (i64, i64) {
        (self.cash, self.position_qty.saturating_mul(self.last_price))
    }
}

#[pymethods]
impl PySimExecution {
    #[new]
    #[pyo3(signature = (delay_ns=5, initial_cash=0))]
    fn new(delay_ns: i64, initial_cash: i64) -> Self {
        Self {
            pending: VecDeque::new(),
            delay_ns: delay_ns.max(0),
            cash: initial_cash,
            position_qty: 0,
            last_price: 0,
        }
    }
}

/// 無状態汎用環境ポート（アクションを受け流す既定の環境）。
#[pyclass(name = "NullEnvironment", module = "event_kernel._core")]
#[derive(Clone, Default)]
pub struct PyNullEnvironment;

#[pymethods]
impl PyNullEnvironment {
    #[new]
    fn new() -> Self {
        Self
    }
}

pub(crate) enum PyExecKind {
    Null,
    Native(PySimExecution),
    PythonObj(Py<PyAny>),
}

pub(crate) struct PyExecPortAdapter {
    pub(crate) kind: Rc<RefCell<PyExecKind>>,
    pub(crate) tables: Rc<RefCell<ResultTables>>,
    pub(crate) last_py_err: Rc<RefCell<Option<PyErr>>>,
}

impl EnvironmentPort for PyExecPortAdapter {
    fn on_arrival(&mut self, event: EventRecord<'_>, rng: &mut Prng) -> Result<(), PortError> {
        let mut kind = self
            .kind
            .try_borrow_mut()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &mut *kind {
            PyExecKind::Null => Ok(()),
            PyExecKind::Native(sim) => {
                let _rnd = rng.next_u64();
                let mut payload = vec![0u8; event.payload.len()];
                ek_finance::write_standard_fill_payload(
                    &mut payload,
                    event.header.sequence_id,
                    0,
                    1,
                    1000,
                    1,
                    0,
                );
                let mut hdr = event.header;
                hdr.timestamp_ns = event.header.timestamp_ns.saturating_add(sim.delay_ns);
                hdr.event_type = event_type::FILL;
                sim.pending.push_back((hdr, payload));
                Ok(())
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                let rnd = rng.next_u64();
                let hdr = (
                    event.header.timestamp_ns,
                    event.header.sequence_id,
                    event.header.stream_id,
                    event.header.event_type,
                    event.header.flags,
                );
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(
                        py,
                        "on_arrival",
                        (hdr, PyBytes::new(py, event.payload), rnd),
                    ),
                )
                .map(|_| ())
            }),
        }
    }

    fn on_observation(
        &mut self,
        event: EventRecord<'_>,
        history: HistoryView<'_>,
        rng: &mut Prng,
    ) -> Result<(), PortError> {
        let mut kind = self
            .kind
            .try_borrow_mut()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &mut *kind {
            PyExecKind::Null => Ok(()),
            PyExecKind::Native(_) => Ok(()),
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                let bound = obj.bind(py);
                let method = if bound.hasattr("on_observation").unwrap_or(false) {
                    "on_observation"
                } else if bound.hasattr("on_market_event").unwrap_or(false) {
                    "on_market_event"
                } else {
                    return Ok(());
                };
                let rnd = rng.next_u64();
                let hdr = (
                    event.header.timestamp_ns,
                    event.header.sequence_id,
                    event.header.stream_id,
                    event.header.event_type,
                    event.header.flags,
                );
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(
                        py,
                        method,
                        (hdr, PyBytes::new(py, event.payload), history.len(), rnd),
                    ),
                )
                .map(|_| ())
            }),
        }
    }

    fn poll_result(
        &mut self,
        header: &mut EventHeader,
        payload: &mut [u8],
    ) -> Result<bool, PortError> {
        let mut kind = self
            .kind
            .try_borrow_mut()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &mut *kind {
            PyExecKind::Null => Ok(false),
            PyExecKind::Native(sim) => {
                let Some((hdr, pl)) = sim.pending.pop_front() else {
                    return Ok(false);
                };
                *header = hdr;
                payload.fill(0);
                let n = payload.len().min(pl.len());
                payload[..n].copy_from_slice(&pl[..n]);
                let mut tables = self.tables.borrow_mut();
                tables.record_event(*header);
                if hdr.event_type == event_type::FILL {
                    sim.apply_fill(payload);
                    tables.record_fill(hdr, payload);
                }
                Ok(true)
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                let res = capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method0(py, "poll_result"),
                )?;
                if res.is_none(py) {
                    return Ok(false);
                }
                let (ts, seq, stream_id, ev_type, flags, data): (i64, u64, u32, u16, u16, Vec<u8>) =
                    capture_py_port_err(&self.last_py_err, ERR_PORT_FAILURE, res.extract(py))?;
                *header = EventHeader {
                    timestamp_ns: ts,
                    sequence_id: seq,
                    stream_id,
                    event_type: ev_type,
                    flags,
                    payload_idx: 0,
                };
                payload.fill(0);
                let n = payload.len().min(data.len());
                payload[..n].copy_from_slice(&data[..n]);
                let mut tables = self.tables.borrow_mut();
                tables.record_event(*header);
                if ev_type == event_type::FILL {
                    tables.record_fill(*header, payload);
                }
                Ok(true)
            }),
        }
    }

    fn capture_state(&self, out: &mut [u8]) -> Result<usize, PortError> {
        let kind = self
            .kind
            .try_borrow()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &*kind {
            PyExecKind::Null => Ok(0),
            PyExecKind::Native(sim) => {
                let count = sim.pending.len() as u64;
                if out.len() < 8 {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                out[..8].copy_from_slice(&count.to_le_bytes());
                Ok(8)
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("capture_state").unwrap_or(false) {
                    return Ok(0);
                }
                let res = capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method0(py, "capture_state"),
                )?;
                let bytes: Vec<u8> =
                    capture_py_port_err(&self.last_py_err, ERR_PORT_FAILURE, res.extract(py))?;
                if bytes.len() > out.len() {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                out[..bytes.len()].copy_from_slice(&bytes);
                Ok(bytes.len())
            }),
        }
    }

    fn validate_state(&self, state: &[u8]) -> Result<(), PortError> {
        let kind = self
            .kind
            .try_borrow()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &*kind {
            PyExecKind::Null => Ok(()),
            PyExecKind::Native(_) => {
                if state.len() >= 8 {
                    Ok(())
                } else {
                    Err(PortError(ERR_PORT_FAILURE))
                }
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("validate_state").unwrap_or(false) {
                    return Ok(());
                }
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(py, "validate_state", (PyBytes::new(py, state),)),
                )
                .map(|_| ())
            }),
        }
    }

    fn restore_state(&mut self, state: &[u8]) -> Result<(), PortError> {
        let mut kind = self
            .kind
            .try_borrow_mut()
            .map_err(|_| PortError(ERR_REENTRANT))?;
        match &mut *kind {
            PyExecKind::Null => Ok(()),
            PyExecKind::Native(sim) => {
                if state.len() < 8 {
                    return Err(PortError(ERR_PORT_FAILURE));
                }
                sim.pending.clear();
                Ok(())
            }
            PyExecKind::PythonObj(obj) => Python::attach(|py| {
                if !obj.bind(py).hasattr("restore_state").unwrap_or(false) {
                    return Ok(());
                }
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(py, "restore_state", (PyBytes::new(py, state),)),
                )
                .map(|_| ())
            }),
        }
    }
}

pub(crate) enum PyTraceKind {
    None,
    NativeDisk(Rc<RefCell<DiskTraceSink>>),
    PythonObj(Py<PyAny>),
}

pub(crate) struct PyTraceSinkAdapter {
    pub(crate) kind: PyTraceKind,
    pub(crate) last_py_err: Rc<RefCell<Option<PyErr>>>,
}

impl TraceSink for PyTraceSinkAdapter {
    fn is_present(&self) -> bool {
        !matches!(self.kind, PyTraceKind::None)
    }

    fn write_header(&mut self, header: &TraceHeader) -> Result<(), PortError> {
        match &self.kind {
            PyTraceKind::None => Err(PortError(ERR_PORT_FAILURE)),
            PyTraceKind::NativeDisk(inner) => inner
                .try_borrow_mut()
                .map_err(|_| PortError(ERR_REENTRANT))?
                .write_header(header),
            PyTraceKind::PythonObj(obj) => Python::attach(|py| {
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(
                        py,
                        "write_header",
                        (PyBytes::new(py, &header.to_le_bytes()),),
                    ),
                )
                .map(|_| ())
            }),
        }
    }

    fn write(&mut self, record: &TraceRecord) -> Result<(), PortError> {
        match &self.kind {
            PyTraceKind::None => Err(PortError(ERR_PORT_FAILURE)),
            PyTraceKind::NativeDisk(inner) => inner
                .try_borrow_mut()
                .map_err(|_| PortError(ERR_REENTRANT))?
                .write(record),
            PyTraceKind::PythonObj(obj) => Python::attach(|py| {
                capture_py_port_err(
                    &self.last_py_err,
                    ERR_PORT_FAILURE,
                    obj.call_method1(py, "write", (PyBytes::new(py, &record.to_le_bytes()),)),
                )
                .map(|_| ())
            }),
        }
    }
}

pub(crate) struct PySnapPortAdapter {
    pub(crate) obj: Py<PyAny>,
    pub(crate) last_py_err: Rc<RefCell<Option<PyErr>>>,
}

impl SnapshotPort for PySnapPortAdapter {
    fn store(
        &mut self,
        blob: &[u8],
        logical_time_ns: i64,
        event_count: u64,
    ) -> Result<(), PortError> {
        Python::attach(|py| {
            capture_py_port_err(
                &self.last_py_err,
                ERR_SNAPSHOT_IO,
                self.obj.call_method1(
                    py,
                    "store",
                    (PyBytes::new(py, blob), logical_time_ns, event_count),
                ),
            )
            .map(|_| ())
        })
    }
}

/// `adapters/` 原子ディスク永続化スナップショットポートの Python ラッパ。
#[pyclass(name = "DiskSnapshotPort", module = "event_kernel._core", unsendable)]
pub struct PyDiskSnapshotPort {
    pub(crate) inner: DiskSnapshotStore,
}

#[pymethods]
impl PyDiskSnapshotPort {
    #[new]
    fn new(py: Python<'_>, dir: &str, run_id: &str) -> PyResult<Self> {
        let store =
            DiskSnapshotStore::open(dir, run_id).map_err(|rc| map_error_code(py, rc, 0, None))?;
        Ok(Self { inner: store })
    }

    fn cleaned_tmp_files(&self) -> usize {
        self.inner.cleaned_tmp_files()
    }

    fn snapshot_path(&self, logical_time_ns: i64, event_count: u64) -> String {
        self.inner
            .snapshot_path(logical_time_ns, event_count)
            .to_string_lossy()
            .into_owned()
    }

    fn store(
        &mut self,
        py: Python<'_>,
        blob: &[u8],
        logical_time_ns: i64,
        event_count: u64,
    ) -> PyResult<()> {
        self.inner
            .store(blob, logical_time_ns, event_count)
            .map_err(|e| map_error_code(py, e.0, 0, None))
    }

    fn load<'py>(
        &self,
        py: Python<'py>,
        logical_time_ns: i64,
        event_count: u64,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self
            .inner
            .load(logical_time_ns, event_count)
            .map_err(|rc| map_error_code(py, rc, 0, None))?;
        Ok(PyBytes::new(py, &bytes))
    }
}

/// `adapters/` 追記専用トレースシンクの Python ラッパ。
#[pyclass(name = "DiskTraceSink", module = "event_kernel._core", unsendable)]
pub struct PyDiskTraceSink {
    pub(crate) inner: Rc<RefCell<DiskTraceSink>>,
    path: String,
}

#[pymethods]
impl PyDiskTraceSink {
    #[new]
    fn new(py: Python<'_>, dir: &str, run_id: &str) -> PyResult<Self> {
        let sink =
            DiskTraceSink::create(dir, run_id).map_err(|rc| map_error_code(py, rc, 0, None))?;
        let path = sink.path().to_string_lossy().into_owned();
        Ok(Self {
            inner: Rc::new(RefCell::new(sink)),
            path,
        })
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn write_header(&self, py: Python<'_>, header_bytes: &[u8]) -> PyResult<()> {
        if header_bytes.len() != TraceHeader::SIZE {
            return Err(map_error_code(py, ERR_PORT_FAILURE, 0, None));
        }
        let hdr = TraceHeader::from_le_bytes_validated(header_bytes)
            .ok_or_else(|| map_error_code(py, ERR_PORT_FAILURE, 0, None))?;
        self.inner
            .try_borrow_mut()
            .map_err(|_| map_error_code(py, ERR_REENTRANT, 0, None))?
            .write_header(&hdr)
            .map_err(|e| map_error_code(py, e.0, 0, None))
    }

    fn write(&self, py: Python<'_>, record_bytes: &[u8]) -> PyResult<()> {
        if record_bytes.len() != TraceRecord::SIZE {
            return Err(map_error_code(py, ERR_PORT_FAILURE, 0, None));
        }
        let rec = TraceRecord::from_le_bytes(record_bytes)
            .ok_or_else(|| map_error_code(py, ERR_PORT_FAILURE, 0, None))?;
        self.inner
            .try_borrow_mut()
            .map_err(|_| map_error_code(py, ERR_REENTRANT, 0, None))?
            .write(&rec)
            .map_err(|e| map_error_code(py, e.0, 0, None))
    }

    fn sync(&self, py: Python<'_>) -> PyResult<()> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| map_error_code(py, ERR_REENTRANT, 0, None))?
            .sync()
            .map_err(|rc| map_error_code(py, rc, 0, None))
    }
}
