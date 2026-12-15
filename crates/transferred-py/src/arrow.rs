//! Internal bridge: wraps an Arrow C stream as a `transferred-core` `Source`.

use std::pin::Pin;
use std::task::{Context, Poll};

use arrow::ffi_stream::RecordBatchStreamReader;
use arrow::pyarrow::FromPyArrow as _;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::Stream;
use pyo3::prelude::*;
use transferred_core::{BatchStream, Source, TransferredError, TransferredResult};

use crate::transfer::PySource;

/// Internal `PyO3` wrapper around an Arrow C stream, built by `Transfer` from a `DataFrame` or rows.
#[pyclass(
    name = "_ArrowSource",
    module = "transferred._native",
    extends = PySource,
    subclass,
    unsendable
)]
pub(crate) struct PyArrowSource;

#[pymethods]
impl PyArrowSource {
    #[new]
    fn new(reader: &Bound<PyAny>) -> PyResult<PyClassInitializer<Self>> {
        Ok(PySource::init(
            Self,
            ArrowSource {
                reader: RecordBatchStreamReader::from_pyarrow_bound(reader)?,
            },
        ))
    }
}

/// Rust-side source over a pyarrow `RecordBatchReader` that gives us `Send`.
pub(crate) struct ArrowSource {
    reader: RecordBatchStreamReader,
}

#[async_trait]
impl Source for ArrowSource {
    async fn stream_partitions(self: Box<Self>) -> TransferredResult<Vec<BatchStream>> {
        let stream = ArrowReaderStream {
            reader: self.reader,
        };
        Ok(vec![Box::pin(stream)])
    }
}

/// Adapts the reader to an async `Stream`.
struct ArrowReaderStream {
    reader: RecordBatchStreamReader,
}

impl Stream for ArrowReaderStream {
    type Item = TransferredResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context) -> Poll<Option<Self::Item>> {
        let next = Python::attach(|_py| self.reader.next());
        Poll::Ready(match next {
            None => None,
            Some(Ok(batch)) => Some(Ok(batch)),
            Some(Err(err)) => Some(Err(TransferredError::Arrow(err))),
        })
    }
}
