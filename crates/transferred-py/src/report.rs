//! `RunReport` Python class.

#![expect(
    clippy::multiple_inherent_impl,
    reason = "Rust-only methods stay out of `#[pymethods]`"
)]

use std::fmt::Write as _;
use std::time::Duration;

use humansize::{BINARY, format_size};
use pyo3::prelude::*;
use thousands::Separable as _;
use transferred_core::RunReport;

/// One unit step in `format_duration`: its length in milliseconds and display suffix.
type DurationUnit = (u64, &'static str);

/// Milliseconds per unit in `format_duration`, largest first.
const DURATION_UNITS: [DurationUnit; 5] = [
    (86_400_000, "d"),
    (3_600_000, "h"),
    (60_000, "m"),
    (1_000, "s"),
    (1, "ms"),
];

/// Post-run statistics returned by `Transfer.run()`.
///
/// Attributes:
///     `rows`: Total rows written.
///     `bytes_written`: Total bytes written to the destination.
///     `written_objects`: Identifiers of what was written (paths, URIs, tables).
///     `duration_seconds`: Wall-clock duration of the transfer, in seconds.
///
/// Example:
///     ```py
///     >>> report = Transfer(source=..., destination=...).run()
///     >>> print(report)
///     RunReport:
///       rows: 12,481,902
///       written: 1.40 GiB
///       duration: 4s 218ms
///       written objects:
///         out/part-00001.parquet
///         out/part-00002.parquet
///     ```
#[pyclass(name = "RunReport", module = "transferred._native", frozen)]
pub(crate) struct PyRunReport {
    inner: RunReport,
}

impl PyRunReport {
    pub(crate) const fn new(inner: RunReport) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyRunReport {
    /// Total rows written.
    #[getter]
    const fn rows(&self) -> u64 {
        self.inner.rows
    }

    /// Total bytes written to the destination.
    #[getter]
    const fn bytes_written(&self) -> u64 {
        self.inner.bytes_written
    }

    /// Identifiers of what the destination wrote (file paths, URIs, tables).
    #[getter]
    fn written_objects(&self) -> Vec<String> {
        self.inner.written_objects.clone()
    }

    /// Wall-clock duration of the transfer, in seconds.
    #[getter]
    const fn duration_seconds(&self) -> f64 {
        self.inner.duration.as_secs_f64()
    }

    fn __repr__(&self) -> String {
        format!(
            "RunReport(rows={}, bytes_written={}, written_objects={:?}, duration_seconds={:.3})",
            self.inner.rows,
            self.inner.bytes_written,
            self.inner.written_objects,
            self.inner.duration.as_secs_f64()
        )
    }

    fn __str__(&self) -> String {
        let duration = format_duration(self.inner.duration);
        let written_objects: String =
            self.inner
                .written_objects
                .iter()
                .fold(String::new(), |mut string, written| {
                    let _ = write!(string, "\n    {written}");
                    string
                });

        format!(
            "RunReport:\n  rows: {}\n  written: {}\n  duration: {duration}\n  written objects:{}",
            self.inner.rows.separate_with_commas(),
            format_size(self.inner.bytes_written, BINARY),
            written_objects,
        )
    }
}

/// Formats a duration down to whole milliseconds, e.g. `4s 218ms` or `0s`.
fn format_duration(duration: Duration) -> String {
    let mut remaining = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    if remaining == 0 {
        return "0s".to_owned();
    }

    let mut parts = Vec::new();
    for (unit_ms, suffix) in DURATION_UNITS {
        let count = remaining.checked_div(unit_ms).unwrap_or(0);
        if count > 0 {
            parts.push(format!("{count}{suffix}"));
            remaining = remaining.checked_rem(unit_ms).unwrap_or(0);
        }
    }

    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn str_formats_duration_to_milliseconds() {
        let report = PyRunReport::new(RunReport {
            rows: 1_234,
            bytes_written: 2_048,
            written_objects: vec!["out/part-00001.parquet".to_owned()],
            duration: Duration::from_micros(4_218_999),
        });

        assert_eq!(
            report.__str__(),
            "RunReport:\n  rows: 1,234\n  written: 2 KiB\n  duration: 4s 218ms\n  written objects:\n    out/part-00001.parquet"
        );
    }

    #[test]
    fn str_formats_sub_millisecond_duration_as_zero_seconds() {
        let report = PyRunReport::new(RunReport {
            duration: Duration::from_micros(500),
            ..RunReport::default()
        });

        assert!(report.__str__().contains("\n  duration: 0s\n"));
    }

    #[test]
    fn format_duration_breaks_out_days_hours_minutes_seconds_and_millis() {
        assert_eq!(format_duration(Duration::ZERO), "0s");
        assert_eq!(
            format_duration(Duration::from_millis(3_661_005)),
            "1h 1m 1s 5ms"
        );
        assert_eq!(format_duration(Duration::from_hours(25)), "1d 1h");
    }
}
