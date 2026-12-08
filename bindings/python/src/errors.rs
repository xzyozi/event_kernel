//! PyO3 例外定義およびエラーコード変換（EK-IF-001 / #36）。

use std::cell::RefCell;
use std::rc::Rc;

use ek_core::{
    ERR_CAPACITY_EXCEEDED, ERR_CAUSALITY_VIOLATION, ERR_INVALID_ARGUMENT, ERR_PANIC, ERR_POISONED,
    ERR_PORT_FAILURE, ERR_QUEUE_FULL, ERR_REENTRANT, ERR_RESULT_OVERFLOW, ERR_SEQUENCE_VIOLATION,
    ERR_SNAPSHOT_INVALID, ERR_SNAPSHOT_IO, ERR_SNAPSHOT_MISMATCH, ERR_SNAPSHOT_UNSUPPORTED,
    ERR_STRATEGY_FAILURE, PortError, StrategyStatus, ViewToken,
};
use pyo3::exceptions::{PyException, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBool};

pyo3::create_exception!(_core, KernelError, PyException);
pyo3::create_exception!(_core, KernelFatalError, KernelError);
pyo3::create_exception!(_core, KernelCapacityError, KernelError);
pyo3::create_exception!(_core, ActionQueueFullError, KernelError);
pyo3::create_exception!(_core, KernelPoisonedError, KernelError);
pyo3::create_exception!(_core, ReentrantError, KernelError);
pyo3::create_exception!(_core, SnapshotUnsupportedError, KernelError);
pyo3::create_exception!(_core, SnapshotIoError, KernelError);
pyo3::create_exception!(_core, SnapshotRestoreError, KernelError);
pyo3::create_exception!(_core, CausalityViolationError, KernelFatalError);
pyo3::create_exception!(_core, SequenceViolationError, KernelFatalError);
pyo3::create_exception!(_core, PortFailureError, KernelFatalError);
pyo3::create_exception!(_core, ResultOverflowError, KernelFatalError);
pyo3::create_exception!(_core, StrategyFailureError, KernelFatalError);
pyo3::create_exception!(_core, KernelPanicError, KernelFatalError);

pub(crate) fn with_cause(py: Python<'_>, err: PyErr, cause: Option<PyErr>) -> PyErr {
    if let Some(orig) = cause {
        err.set_cause(py, Some(orig));
    }
    err
}

pub(crate) fn map_error_code(
    py: Python<'_>,
    code: i32,
    detail: i32,
    cause: Option<PyErr>,
) -> PyErr {
    match code {
        ERR_INVALID_ARGUMENT => PyValueError::new_err(format!("ERR_INVALID_ARGUMENT ({code})")),
        ERR_CAPACITY_EXCEEDED => {
            KernelCapacityError::new_err(format!("ERR_CAPACITY_EXCEEDED ({code})"))
        }
        ERR_QUEUE_FULL => ActionQueueFullError::new_err(format!("ERR_QUEUE_FULL ({code})")),
        ERR_CAUSALITY_VIOLATION => {
            CausalityViolationError::new_err(format!("ERR_CAUSALITY_VIOLATION ({code})"))
        }
        ERR_SEQUENCE_VIOLATION => {
            SequenceViolationError::new_err(format!("ERR_SEQUENCE_VIOLATION ({code})"))
        }
        ERR_POISONED => KernelPoisonedError::new_err(format!("ERR_POISONED ({code})")),
        ERR_REENTRANT => ReentrantError::new_err(format!("ERR_REENTRANT ({code})")),
        ERR_SNAPSHOT_UNSUPPORTED => {
            SnapshotUnsupportedError::new_err(format!("ERR_SNAPSHOT_UNSUPPORTED ({code})"))
        }
        ERR_SNAPSHOT_IO => with_cause(
            py,
            SnapshotIoError::new_err(format!("ERR_SNAPSHOT_IO ({code})")),
            cause,
        ),
        ERR_SNAPSHOT_INVALID | ERR_SNAPSHOT_MISMATCH => with_cause(
            py,
            SnapshotRestoreError::new_err(format!("ERR_SNAPSHOT_RESTORE ({code})")),
            cause,
        ),
        ERR_PORT_FAILURE => with_cause(
            py,
            PortFailureError::new_err(format!("ERR_PORT_FAILURE ({code}, detail={detail})")),
            cause,
        ),
        ERR_RESULT_OVERFLOW => {
            ResultOverflowError::new_err(format!("ERR_RESULT_OVERFLOW ({code})"))
        }
        ERR_STRATEGY_FAILURE => with_cause(
            py,
            StrategyFailureError::new_err(format!(
                "ERR_STRATEGY_FAILURE ({code}, detail={detail})"
            )),
            cause,
        ),
        ERR_PANIC => KernelPanicError::new_err(format!("ERR_PANIC ({code})")),
        other => KernelError::new_err(format!("Kernel error ({other}, detail={detail})")),
    }
}

/// Python ポート呼出の失敗時に元の例外を保存し `PortError` へ変換する補助関数。
pub(crate) fn capture_py_port_err<T>(
    last_py_err: &Rc<RefCell<Option<PyErr>>>,
    code: i32,
    res: PyResult<T>,
) -> Result<T, PortError> {
    res.map_err(|e| {
        *last_py_err.borrow_mut() = Some(e);
        PortError(code)
    })
}

/// Python 戦略コールバック戻り値を厳格な非負整数（`u32`、`bool` 不可）として抽出する（#36）。
pub(crate) fn extract_strategy_status(py: Python<'_>, ret: Py<PyAny>) -> PyResult<StrategyStatus> {
    let bound = ret.bind(py);
    if bound.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err(
            "Strategy callback must return non-negative int (bool is not allowed)",
        ));
    }
    bound.extract::<u32>()
}

/// ビューの有効期限（コールバック外アクセス時 `RuntimeError`）をチェックする。
pub(crate) fn ensure_valid(token: &ViewToken) -> PyResult<()> {
    if token.is_valid() {
        Ok(())
    } else {
        Err(PyRuntimeError::new_err(
            "View accessed after callback exited; retained views are invalidated by ViewGuard",
        ))
    }
}
