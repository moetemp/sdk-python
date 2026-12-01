use prost::Message;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{IntoPyDict, PyBytes, PyType};
use temporalio_streams::proto::StreamErrorReason;
use temporalio_streams::record::StoreLimits;

fn stream_error_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static STREAM_ERROR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    STREAM_ERROR.import(py, "temporalio.exceptions", "StreamError")
}

fn store_limits(
    (max_record_bytes, max_batch_bytes, max_batch_records): (usize, usize, usize),
) -> PyResult<StoreLimits> {
    StoreLimits::default()
        .with_max_record_bytes(max_record_bytes)
        .and_then(|limits| limits.with_max_batch_bytes(max_batch_bytes))
        .and_then(|limits| limits.with_max_batch_records(max_batch_records))
        .map_err(|err| PyValueError::new_err(err.message))
}

// Client and Workflow appends must enforce the same limits.
#[pyfunction]
pub fn check_stream_append(
    limits: (usize, usize, usize),
    request: &Bound<'_, PyBytes>,
) -> PyResult<()> {
    let request = Message::decode(request.as_bytes())
        .map_err(|err| PyValueError::new_err(format!("Invalid proto: {err}")))?;
    store_limits(limits)?
        .validate_append(&request)
        .map_err(|err| stream_error(err.reason.into(), err.message))
}

fn stream_error(reason: StreamErrorReason, message: String) -> PyErr {
    Python::attach(|py| {
        let error = || {
            let reason = [("reason", reason as i32)].into_py_dict(py)?;
            stream_error_type(py)?.call((message,), Some(&reason))
        };
        error().map_or_else(|err| err, PyErr::from_value)
    })
}
