//! `transferred-core` — connector-agnostic types: traits, error type, run report.
#![doc(html_logo_url = "https://raw.githubusercontent.com/skatromb/transferred/main/logo.png")]
#![cfg_attr(not(test), warn(unused_crate_dependencies))]

mod error;
mod report;
mod transfer;
pub mod types;

pub(crate) use arrow_schema::{DataType as ArrowType, Field as ArrowField};
pub use error::{AnyError, Result, TransferredError};
pub use report::RunReport;
pub use transfer::{BatchStream, BoxedDestination, BoxedSource, Destination, Source, Transfer};
