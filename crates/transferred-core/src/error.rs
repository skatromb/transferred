use std::error::Error as StdError;
use std::{io, result};

use arrow::error::ArrowError;
use thiserror::Error;

/// Any error a connector can raise, boxed.
pub type AnyError = Box<dyn StdError + Send + Sync>;

/// Convenience alias for results returned by `transferred` operations.
pub type Result<Success> = result::Result<Success, TransferredError>;

/// Root error type. Every fallible operation in `transferred` returns `Result<T, TransferredError>`.
/// Maps to Python `transferred.TransferredError` at the FFI boundary.
#[derive(Debug, Error)]
pub enum TransferredError {
    /// A source connector failed to read or produce data.
    #[error("source error")]
    Source(#[source] AnyError),

    /// A destination connector failed to write or finalize output.
    #[error("destination error")]
    Destination(#[source] AnyError),

    /// Source produced zero batches (Python `EmptySourceError`).
    #[error("empty source: produced no batches")]
    EmptySource,

    /// Data type conversion or validation error.
    #[error("data type error")]
    DataType(#[source] AnyError),

    /// Underlying I/O failure (filesystem, network).
    #[error("io error")]
    #[expect(clippy::min_ident_chars, reason = "Error is generic over `io`")]
    Io(#[from] io::Error),

    /// Arrow compute or schema error surfaced from the data layer.
    #[error("arrow error")]
    Arrow(#[from] ArrowError),
}

impl TransferredError {
    /// Constructs a `TransferredError::Source` from any error.
    pub fn in_source(err: impl Into<AnyError>) -> Self {
        Self::Source(err.into())
    }

    /// Constructs a `TransferredError::Destination` from any message.
    pub fn in_destination(err: impl Into<AnyError>) -> Self {
        Self::Destination(err.into())
    }

    /// Constructs a `TransferredError::DataType` from any error.
    pub fn in_data_type(err: impl Into<AnyError>) -> Self {
        Self::DataType(err.into())
    }
}
