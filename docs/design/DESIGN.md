# `transferred` — Design

Package name `transferred` on crates.io and PyPI. Workspace splits into per-connector crates (`transferred-core`, `transferred-files`, `transferred-postgres`, `transferred-bigquery`) and Python bindings (`transferred-py`); the perf harness lives in `perf/`. `transferred-files` owns both local-filesystem I/O and file-format codecs (`Parquet`; future formats stay in-crate until splitting earns its keep). All crates share one workspace version.

## Why

Existing ETL tools each hit at least one dealbreaker:

- **Airbyte** — clunky UX, heavy operationally.
- **Pandas** — memory overhead, single-threaded by default.
- **Polars** — fast and lean, but Parquet support has gaps that bite in practice.
- **dlt** — mixes the issues above.

Goal: a small, fast, opinionated Rust tool that moves tables without that baggage.

## Scope

Extract and load of table-shaped datasets between systems. Transformations belong downstream (dbt, warehouse SQL, Polars).

Goals:

- **Simple Python API.** One transfer fits on a screen.
- **Lean execution.** Rust core, Apache Arrow end-to-end, no per-row Python overhead.
- **Reliable formats.** Parquet read/write via `arrow-rs` (`parquet`), tracking and closing real-world gaps.
- **Predictable operations.** Atomic full-load replace; incremental loads follow [INCREMENTAL.md](INCREMENTAL.md).

Non-goals: transformations, streaming/CDC, scheduling/orchestration, web UI, CLI.

## Versioning

Initial development (`0.x`): breaking changes require a minor bump; patches stay non-breaking. No deprecation cycles or compatibility shims. Strict [SemVer](https://semver.org/) after `1.0`.

## Python API

```python
from transferred import Transfer, PostgresSource, FilesDestination, BigQueryDestination

Transfer(
    source=PostgresSource(dsn="postgres://...", table="public.orders"),
    destination=FilesDestination(path="./out/orders"),  # defaults to Parquet()
).run()

Transfer(
    source=PostgresSource(dsn="postgres://...", table="public.orders"),
    destination=BigQueryDestination(project="my-proj", dataset="raw", table="orders"),
).run()
```

**Source dispatch** (in [transfer.py](../../crates/transferred-py/python/transferred/transfer.py)):

| `source=` input | Handling |
| --- | --- |
| `Source` instance | Used directly. |
| Object with `__arrow_c_stream__` | Passed via Arrow C Data Interface (pyarrow, polars, pandas ≥2.2, duckdb); `transferred` itself does not import pyarrow (pandas may use it internally). |
| Other `Iterable` (`dict`, `dataclass`, Pydantic v2) | Batched into Arrow on the Python side via optional `transferred[arrow]` extra ([iterable.py](../../crates/transferred-py/python/transferred/iterable.py)). |
| Anything else | `TypeError`. |

- **Source bounds:** `table=` today; `columns=` allowlist (0.3) and `query=` (planned, mutually exclusive with `table=`).
- **No user-facing schema knob.** Source schema is ground truth; exclude columns with `columns=` or cast in `query=`.
- **Run report:** `.run()` returns `RunReport` (`rows`, `bytes_written`, `written_objects`, `duration_seconds`).
- **No row-level Python callbacks.** FFI is crossed once per transfer (or once per batch for Arrow/iterable inputs).

## Architecture

```
+----------+    Vec<BatchStream>    +-------------+
|  Source  |  ===================>  | Destination |
|  reader  |  Arrow RecordBatch     |   writer    |
+----------+                        +-------------+
     |                                     ^
     v                                     |
 source schema  --------------------->  types::Schema:
   (inferred)                           validate all columns,
                                        normalize Arrow layout
```

- Single Rust process; Python module is a PyO3 extension.
- `Source::stream_partitions(self: Box<Self>) -> TransferredResult<Vec<BatchStream>>` and `Destination::write_partitions(self: Box<Self>, partitions: Vec<BatchStream>) -> TransferredResult<RunReport>`. Consuming `Box<Self>` enforces single-shot use at compile time.
- Async end-to-end on Tokio. Pulling `.next().await` provides natural backpressure without internal queues.
- **Destinations vs formats.** Row-protocol destinations (`PostgresDestination`, `BigQueryDestination`) have no `format=` parameter. File destinations (`FilesDestination`, future `S3Destination` / `GCSDestination` as separate typed classes) take a `format=` codec defaulting to `Parquet()` — no extension sniffing and no byte-copy bypass of Arrow validation.
- **`FilesDestination` output:** `path` is always a directory, written into a temp directory and swapped in via remove + rename (not strictly atomic if rename fails after removing the prior directory).

| `single_file` | Output |
| --- | --- |
| `False` (default) | `part-NNNNN.<ext>` per source partition |
| `True` | `<dir>.<ext>` combining all partitions |

## Memory model

Memory scales with batch shape, not table size.

- **Serial pipeline:** one `RecordBatch` in flight plus the destination's write buffer (for Parquet, `parquet-rs` defaults to 1,048,576 rows per row group).
- **Parallel partitions (future):** bounded concurrency `K = min(parallelism, available_parallelism())`; peak memory `≈ K × (batch_bytes + writer_buffer)`.
- **Python iterables:** chunked in [iterable.py](../../crates/transferred-py/python/transferred/iterable.py); callers passing an already-materialized `list` or `pa.Table` own that memory.
- **Concurrent runs:** each `Transfer.run()` owns its own budget; isolate concurrent transfers in separate processes.

## Runtime contract

- **Atomic replace (database destinations).** Staging is always cleaned up and targets are never left half-written:
  - **Postgres:** `COPY ... FROM STDIN` into a staging table, then transactional `DROP target; RENAME staging`. Indexes, grants, and ownership are not preserved.
  - **BigQuery:** Storage Write API (`pending` mode) into a timestamped staging table, then `CREATE OR REPLACE TABLE target AS SELECT * FROM staging` and `DROP TABLE staging` (no GCS staging). A query is used instead of a copy job or rename because freshly committed Storage Write rows sit in [write-optimized storage](https://docs.cloud.google.com/bigquery/docs/write-api-rest), which copy jobs and clones do not read and renames refuse; staging carries a timestamp because recreating a just-dropped table name stays invisible to the write stream. Labels, description, and table-level IAM on the target do not survive replace.
- **Errors.** Transfer and connector failures surface as `TransferredError` subclasses; argument validation and missing optional extras raise standard Python errors (`TypeError`, `ImportError`, `RuntimeError`).
- **Credentials.** GCP via `google-cloud-auth` (ADC, `GOOGLE_APPLICATION_CREDENTIALS`, gcloud, workload identity). Postgres via DSN.
- **Logging.** Rust `log` bridged into Python `logging` via `pyo3-log`.
- **Concurrency & runtimes.** `run()` releases the GIL and runs a Tokio runtime per call. Supports Python 3.12+; wheels target `cp314`/`cp315` standard and free-threaded (`t`).

## Type contract

Arrow (`RecordBatch`) is internal; no Arrow type name appears in the Python API. `transferred-core::types` defines one closed, flat `ColumnType` enum, extended only when a connector ships a new type:

`Bool`, `Int8`, `Int16`, `Int32`, `Int64`, `Float32`, `Float64`, `Decimal(Decimal128)`, `Date`, `Timestamp(TimeZone)`, `Interval`, `Binary`, `Text`, `Json`, `Uuid`, `Geo(Geo)`, `Range(Range)`, `Opaque(Opaque)`.

Rules:

- **Source-owned, upfront validation.** Sources construct nullable fields via `ColumnType::field(name)`. Typed destinations parse the incoming Arrow schema through `types::Schema`, match `ColumnType` exhaustively (no `_ =>`), and report all unsupported columns together before writing any rows.
- **No avoidable runtime failures on valid source data.** When a source schema permits values a destination's native type cannot hold (e.g. general Postgres ranges with `empty` or closed bounds vs BigQuery half-open `RANGE`), the destination chooses a lossless representation upfront from the schema (such as `STRUCT`) instead of failing mid-load. Row-level failures (aborting and rolling back staging) are reserved for extreme values with no safe alternative (Postgres `±infinity` dates/timestamps, `Decimal128`/`Interval` overflow, unsafe casts).
- **Layout normalization.** External Arrow inputs (`Utf8View`, `LargeUtf8`, `BinaryView`, `LargeBinary`, untagged `FixedSizeBinary`, `UInt8..UInt64`, `Float16`, `Dictionary`, `RunEndEncoded`, `Second`/`Millisecond` timestamps) are cast losslessly per batch via `Schema::normalize` (`CastOptions { safe: false }`). Already-canonical batches pass through untouched.
- **Unknown Arrow extensions.** External Parquet/DataFrame extensions emit `WARN` and classify by their storage `DataType`.
- **Format destinations.** `FilesDestination` (Parquet) writes `RecordBatch`es verbatim, preserving extension metadata.

**Extension types owned by `transferred-core`:**

| `ColumnType` | Arrow storage + extension | Notes |
| --- | --- | --- |
| `Json` | `Utf8` + `arrow.json` | Canonical extension. |
| `Uuid` | `FixedSizeBinary(16)` + `arrow.uuid` | Canonical extension, RFC 4122 big-endian bytes. |
| `Geo(Geo)` | `Binary` + `geoarrow.wkb` | WKB/EWKB bytes; `edges` (`Planar`/`Spherical`) and optional `epsg: Option<i32>`. |
| `Range(Range)` | `Struct{lower, upper, lower_inc, upper_inc, empty}` + `transferred.range` | Over `RangeElement` (`Int32`, `Int64`, `Decimal(Decimal128)`, `Date`, `Timestamp(TimeZone)`); `bounds` (`HalfOpen` or `General`) travels in extension metadata. |
| `Opaque(Opaque)` | `Binary` + `arrow.opaque` | `{type_name, vendor_name}` + `WARN` at source for unmapped types. Destinations write bytes or fail. |

**Range mapping across connectors:**

| Source `Range` | Postgres destination | BigQuery destination |
| --- | --- | --- |
| `HalfOpen` (`Date` / `Timestamp`) | Native `*range` | Native `RANGE<DATE\|DATETIME\|TIMESTAMP>` |
| `General` (any `RangeElement`) | Native `*range` | 5-field `STRUCT` (`RECORD`) |
| `HalfOpen` (`Int32` / `Int64` / `Decimal`) | Native `*range` | 5-field `STRUCT` (`RECORD`) |

**Postgres source coverage:**

| Postgres type | `ColumnType` | Notes |
| --- | --- | --- |
| `bool` | `Bool` | Native. |
| `int2` / `int4` / `int8` | `Int16` / `Int32` / `Int64` | Incoming `Int8` widens to `int2` on write. |
| `float4` / `float8` | `Float32` / `Float64` | Native. |
| `numeric(p,s)` | `Decimal(Decimal128)` | Decoded via `rust_decimal` (96-bit limit, ~7.9e19 at scale 9). Bare `numeric` → `(38, 9)` + `WARN`, rounding past 9 fractional digits (lossy; same for `numrange`). |
| `text` / `varchar` / `bpchar` / `name` / `enum` / `citext` | `Text` | Enum variant set and `citext` case-folding are not carried. |
| `bytea` | `Binary` | Native. |
| `date` | `Date` | `±infinity` fails on row. |
| `timestamp` / `timestamptz` | `Timestamp(Naive / Utc)` | `±infinity` fails on row. |
| `interval` | `Interval` | `MonthDayNano`; time part fails past ~292 years in nanoseconds (months and days pass through). |
| `uuid` | `Uuid` | Canonical extension. |
| `json` / `jsonb` | `Json` | Canonical extension. |
| `geometry` / `geography` | `Geo` | EWKB passed through; column EPSG from typmod. |
| `int4range` / `int8range` / `numrange` / `daterange` / `tsrange` / `tstzrange` | `Range` (`General`) | Bounds null when infinite; `empty` separates empty from SQL NULL. |
| `hstore`, `ltree`, composites, custom | `Opaque` | Raw wire bytes + `WARN`. |

## Tech stack

| Concern | Choice | Reason |
| --- | --- | --- |
| Core | Rust | Performance, type safety, no GC. |
| Python binding | PyO3 + maturin (`cp314`/`cp315` + `t`) | Standard packaging; free-threaded included. |
| Internal format | Apache Arrow (`arrow-rs`) | Zero-copy to BQ, Parquet, Polars. |
| Async runtime | Tokio | Required by cloud SDKs and async I/O. |
| Postgres | `tokio-postgres` + binary `COPY` | Fastest extract/load path. |
| BigQuery | `google-cloud-bigquery` + `google-cloud-bigquery-v2` | Direct Storage Write/Read, no GCS staging. |
| GCP auth | `google-cloud-auth` | ADC, service-account JSON, gcloud, workload identity. |
| Object storage | `object_store` | Unified S3/GCS/Azure API. |
| Parquet | `parquet` (`arrow-rs`) | Same Arrow family. |
| Errors | `thiserror` → `TransferredError` | Single root exception, typed subclasses. |
| Logging | `log` + `pyo3-log` | Unified Python logging config. |
| License | MIT | Standard in analytical Python/Rust stack. |

## Strategy

Roadmap lives in [PLAN.md](../../PLAN.md); shipped versions live in [DONE.md](../../DONE.md).
