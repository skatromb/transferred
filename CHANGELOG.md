# Changelog

All notable changes to transferred are documented in this file.

## Unreleased

- Support Python 3.12+ (3.12 and 3.13 build from sdist) and publish Python 3.15 wheels across all platforms ([#217](https://github.com/skatromb/transferred/pull/217))
- Make `FilesDestination` raise `IoError` instead of removing an existing file at `path`, and make `single_file` keyword-only ([#215](https://github.com/skatromb/transferred/pull/215))
- Move `Format` from `transferred.formats` to top-level `transferred` and subclass native PyO3 base classes directly ([#213](https://github.com/skatromb/transferred/pull/213), [#214](https://github.com/skatromb/transferred/pull/214))
- Drop direct `chrono` and `humantime` dependencies; reject Postgres `±infinity` date and timestamp sentinels ([#285](https://github.com/skatromb/transferred/pull/285))
- Rename `transferred_core::Result` to `TransferredResult` ([#295](https://github.com/skatromb/transferred/pull/295))
- Fix type errors when passing `pa.Table` or `pa.RecordBatch` to `Transfer` with `pyarrow-stubs` 26 ([#303](https://github.com/skatromb/transferred/pull/303))

## 0.1.4

- Drop `ArrowSource` and `transferred.arrow` in favour of passing DataFrames directly to `Transfer` ([#197](https://github.com/skatromb/transferred/pull/197))
- Drop Pydantic v1 support and raise `EmptySourceError` on empty iterables ([#141](https://github.com/skatromb/transferred/pull/141))
- Support `sslmode=verify-full` in key=value Postgres DSNs ([#177](https://github.com/skatromb/transferred/pull/177))
- Pass JSON through both Postgres legs without a `serde_json` round trip and speed up Postgres row decoding ([#120](https://github.com/skatromb/transferred/pull/120), [#193](https://github.com/skatromb/transferred/pull/193))
- Move `transferred_postgres::Wkb` to `transferred_postgres::geoarrow` using `geoarrow-schema` (bare `geography` now sets `"crs":null`) ([#174](https://github.com/skatromb/transferred/pull/174))

## 0.1.3

- Decode Postgres binary rows directly into Arrow builders, reducing read-leg CPU and wall time ([#117](https://github.com/skatromb/transferred/pull/117))

## 0.1.2

- Hand-roll the Postgres binary `COPY` encoder and enable thin LTO, reducing write-leg CPU and wall time ([#103](https://github.com/skatromb/transferred/pull/103))

## 0.1.1

- Accept any `__arrow_c_stream__` object (Polars/Pandas DataFrame, DuckDB result, PyArrow Table/RecordBatch/RecordBatchReader) directly in `Transfer` without wrapping
- Drop the `pyarrow` import requirement on the Arrow C Stream path

## 0.1.0

- Add `PostgresSource` and `PostgresDestination` (`transferred-postgres`) with binary `COPY`, atomic table swap, TLS (`rustls`), PostGIS `geometry`/`geography`, ranges, enums, `citext`, `numeric`, and `arrow.opaque` fallback
- Forward Rust `tracing` logs to Python `logging` under `transferred.*`

## 0.0.3

- Replace `transferred-parquet` (`ParquetSource`/`ParquetDestination`) with format-agnostic `transferred-files` (`FilesSource`/`FilesDestination` and `Parquet` format)
- Add glob and multi-file input, directory output with `single_file=True`, `RunReport.written_objects`, and `EmptySourceError`

## 0.0.2

- Accept Python iterables of dicts, dataclasses, and Pydantic models directly in `Transfer` (`transferred[iterable]`)
- Add `ArrowSource` (`transferred[arrow]`) and humanized `RunReport.__str__`

## 0.0.1

- Initial release: `transferred-core`, `transferred-parquet`, and Python `transferred` bindings for Parquet-to-Parquet streaming transfers
