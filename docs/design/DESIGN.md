# `transferred` — Design

Package name `transferred` on both crates.io and PyPI. Workspace is split into per-connector crates (`transferred-core`, `transferred-files`, `transferred-postgres`, `transferred-bigquery`) plus a Python binding crate and `transferred-perf` (unpublished perf harness). `transferred-files` is the local-filesystem connector — it owns the `Files` source + destination _and_ the file-format codecs (Parquet now; Csv/Avro later, in-crate). Formats split into their own crates only if that earns its keep. Workspace version is shared across all crates; untie only if release cadence diverges.

## Why

Existing ETL tools each hit at least one dealbreaker:

- **Airbyte** — clunky UX, heavy operationally.
- **Pandas** — memory overhead, single-threaded by default.
- **Polars** — fast and lean, but Parquet support has gaps that bite in practice.
- **dlt** — mixes the issues above.

I want the tool I'd actually use. Small, fast, opinionated. Built in Rust because I like Rust and it pays off here.

## What

A simple and pleasant tool that moves a table-shaped dataset from one system to another. Not T for Transformation, only extract and load.
Transformations are someone else's job (dbt, warehouse SQL, Polars after landing).

Properties it must have:

- **Simple Python API.** A transfer fits on a screen.
- **Lean.** No per-row Python overhead. Arrow end-to-end.
- **Mature on formats.** Parquet read/write covers what Polars currently misses (gaps catalogued as we hit them).
- **Boring where it matters.** Full-load only. No streaming. No DAG orchestrator. No web UI.
- **Incremental loads in later releases**
- **Picks specific columns in later releases**

Explicit non-goals:

- No transformations.
- No streaming / CDC.
- No scheduling — keep that for Airflow/Dagster/cron.
- No CLI — Python entrypoint only.

## How

### Versioning

While the project is in its initial development, breaking changes are allowed but require a minor bump; patch bumps stay non-breaking. No deprecation cycles, no compat shims. Full API review precedes the stable release; strict SemVer after.

### API surface (Python, code-first)

```python
from transferred import Transfer, PostgresSource, FilesDestination, BigQueryDestination
from transferred.formats import Parquet

# Local directory destination — no cloud creds needed.
# `format=` defaults to `Parquet()`.
Transfer(
    source=PostgresSource(dsn="postgres://...", table="public.orders"),
    destination=FilesDestination(path="./out/orders"),
).run()

# BigQuery destination.
Transfer(
    source=PostgresSource(dsn="postgres://...", table="public.orders"),
    destination=BigQueryDestination(project="my-proj", dataset="raw", table="orders"),
).run()
```

**Source auto-coercion.** `source=` accepts anything iterable, not only `Source` instances. Python-side dispatcher normalises:

```python
# Generator of dicts
def fetch_orders():
    for page in api.paginate("/orders"):
        yield from page["results"]

Transfer(source=fetch_orders(), destination=FilesDestination("out")).run()

# List of dicts
Transfer(source=[{"id": 1}, {"id": 2}], destination=FilesDestination("out")).run()

# Dataclasses — converted via dataclasses.asdict per chunk
Transfer(source=order_iter, destination=FilesDestination("out")).run()
```

Module layout for the iterable + Arrow path:

- `transferred.transfer.DataFrame` — protocol for anything exposing `__arrow_c_stream__`. The Arrow seam into Rust: `arrow-pyarrow`'s `FromPyArrow` reads the capsule into the native `_ArrowSource`, so `pa.Table`, `pa.RecordBatch`, `pa.RecordBatchReader` and non-pyarrow producers (polars, pandas, duckdb) all arrive the same way and pyarrow itself is never imported here.
- `transferred.iterable._iterable_to_reader` — batches an iterable of `dict` / `@dataclass` / `pydantic.BaseModel` into a `pa.RecordBatchReader` (see Memory model).
- `transferred.transfer.Transfer` — Python wrapper around `_native.Transfer`. Coerces DataFrames and iterables on construction.

Dispatcher rules in `Transfer.__new__`:

- `Source` instance (e.g. `FilesSource`) → used directly.
- `DataFrame` → wrapped in `_ArrowSource`. Checked before `Iterable`, since a reader iterates its batches.
- Any other `Iterable` → batched via `_iterable_to_reader` into `pa.RecordBatch` of `_BATCH_SIZE` (4096), one FFI crossing per batch, schema inferred from first batch.
- Anything else → `TypeError`.

Row shapes accepted by the iterable path: `dict`, `dataclass`, `pydantic.BaseModel` (v2 — recognised by `model_dump`, so pydantic is never imported to convert a row). All normalized to `dict[str, Any]` on the Python side via a once-sniffed converter; pyarrow then builds the `RecordBatch`. `namedtuple` / `attrs` / `msgspec.Struct` deferred — trivial to add when requested.

Source accepts `table=` OR `query=` (mutually exclusive):

```python
PostgresSource(dsn="...", query="SELECT id, total FROM orders WHERE region = 'EU'")
PostgresSource(dsn="...", table="public.orders", columns=["id", "total"])
```

**Schema direction — source-owned, destination-validated.** Source schema is ground truth: connectors infer it natively (PG `RowDescription`, Parquet file metadata, Arrow batch schema, …) and preserve it end-to-end. Destination validates every column of the inferred schema at once against its accepted type set and fails loudly before writing rows, listing all incompatible columns and their types. Arrow is internal, never spelled in Python.

There is no user-facing schema knob and none is designed. Exclude a column the destination cannot take with `columns=` on the source, or cast it explicitly in `query=`.

`.run()` returns a `RunReport`:

```python
report = transfer.run()
report.rows             # 12_481_902
report.bytes_written    # 1_503_948_211
report.written_objects  # ["out/part-00001.parquet", ...] — paths/URIs/tables written
report.duration_seconds # 4.218
```

No staging inventory. Staging artifacts are an implementation detail of each destination's
atomicity primitive and are always cleaned up; a `keep_staging=` escape hatch stays out until
someone needs to debug a real failure with it.

No row-level Python callbacks. The FFI boundary is crossed once per transfer (per-batch for a DataFrame or rows), not per row.

### File destinations and formats

File-shaped destinations are decoupled from file formats. A destination describes **where** bytes land; a format codec describes **how** they are encoded.

- `FormatRead` (decode → Arrow) and `FormatWrite` (encode ← Arrow) traits — split, not one symmetric trait, so a read-only or write-only codec doesn't have to stub the other half. Both traits and the `Parquet` codec live in `transferred-files`. Implementations carry encoder knobs:
    - `Parquet(compression="zstd")` — keeps the parquet-rs default row-group size (1,048,576 rows; `DEFAULT_MAX_ROW_GROUP_ROW_COUNT`). Row-group sizing is a write-side memory lever but isn't exposed yet — revisit once a byte-based cap (`set_max_row_group_bytes`) earns its keep.
    - `Avro(...)`
    - `Json(...)`
    - `Csv(...)`
- File-shaped destinations carry a `format`, defaulting to `Parquet()`:
    - `FilesDestination(path, format=Parquet(), single_file=False)` — local filesystem. `path` is always a directory (see below).
    - `S3Destination(bucket, key, format=Parquet())`, `GCSDestination(bucket, key, format=Parquet())` — cloud, `object_store`-backed, each carrying its own typed auth params. Separate classes, not a `FilesDestination(backend=)` enum: per-backend auth surfaces (S3 region/keys/endpoint vs GCS service-account) differ, and `object_store`'s own unified surface is either Rust builders or a stringly-typed options bag — neither a clean typed Python API.
- Row-protocol destinations have no `format` knob — the wire protocol is the encoding:
    - `BigQueryDestination(project, dataset, table)` — Storage Write API.
    - `PostgresDestination(dsn, table)` — `COPY ... FROM STDIN`.

**`FilesDestination` output shape.** `path` is always a directory, overwritten if it exists;
written atomically via a tmp dir + rename. Written file paths come back in the run report.

| `single_file`     | output                                                                      |
| ----------------- | --------------------------------------------------------------------------- |
| `False` (default) | one `part-NNNNN.<ext>` per source partition                                 |
| `True`            | all partitions flattened into one `<dir>.<ext>` (named after the directory) |

A flag, not extension inference — no path-shape ambiguity (dotted dirs, type
conflicts). The directory has no extension, so format is never inferred from it.

**Format resolution.** `format=` defaults to `Parquet()` on both `FilesSource` and
`FilesDestination` — no inheritance from the source, no extension sniffing. Inferring a
format is only meaningful once a second codec exists; until then it is a branch with one
outcome.

Byte-copy short-circuit (won't do): even when source and destination resolve to the same format, the engine always decodes through Arrow. Skipping the decode would bypass schema validation, and the perf win does not justify a second code path.

```python
from transferred import FilesDestination, S3Destination
from transferred.formats import Csv

FilesDestination("out")                          # one part-NNNNN.parquet per source partition
FilesDestination("out", single_file=True)        # all partitions flattened into out.parquet
FilesDestination("out", format=Csv())            # same shape, different codec
S3Destination(bucket="dwh", key="orders/")       # cloud, same defaults
```

### Architecture

```
+----------+    Vec<BatchStream>    +-------------+
|  Source  |  ===================>  | Destination |
|  reader  |  Arrow RecordBatch     |   writer    |
+----------+                        +-------------+
     |                                     ^
     v                                     |
 source schema  --------------------->  CanonicalSchema:
   (inferred)                           validate all columns,
                                        normalize Arrow layout
```

- Single Rust process. `transferred` Python module is a PyO3 extension.
- `Source` trait: `stream_partitions(self: Box<Self>) -> Result<Vec<BatchStream>>`. Each `BatchStream` = one partition's async `Stream<Item = Result<RecordBatch>>`. Non-partitionable sources return a one-element `Vec`.
- `Destination` trait: `write_partitions(self: Box<Self>, partitions: Vec<BatchStream>) -> Result<RunReport>`. Both traits are single-shot — consuming `Box<Self>` makes that a type error rather than a runtime one. Single-file destinations serialize partitions; partition-aware destinations (e.g., partitioned Parquet directory, BQ multi-stream) run them concurrently.
- Async end-to-end: native async I/O via `AsyncArrowWriter` and `ParquetRecordBatchStream`. No `spawn_blocking`, no internal mpsc channels.
- Backpressure happens naturally — `.next().await` on the source stream blocks until the writer is ready.

**Schema resolution flow.** Source-owned; destination validates. Arrow is internal.

1. Source produces batches whose Arrow schema comes from `transferred-core`'s `ColumnType::field` (or passes external Arrow through from Parquet/DataFrames). All columns are nullable.
2. Typed destinations parse the first batch's schema through `CanonicalSchema`, checking every column before writing rows. All incompatible columns are reported together in one error.
3. Non-canonical physical Arrow layouts from external inputs (`Utf8View`, `LargeUtf8`, `BinaryView`, `LargeBinary`, untagged `FixedSizeBinary`, `UInt8..UInt64`, `Float16`, `Dictionary`, `RunEndEncoded`, `Second`/`Millisecond` timestamps) are cast per batch to their lossless `ColumnType` counterpart (`CastOptions { safe: false }`, so an unrepresentable value errors rather than turning `NULL`). Already-canonical batches pass through untouched.
4. Destination loads into staging and swaps atomically, replacing any existing target outright. An out-of-range row value aborts the load and rolls staging back; no half-written state survives.

### Memory model

Goal: keep per-worker memory consumption predictable — bounded by batch shape, not by table size — without surprising OOMs. No configured cap yet; see the deferred byte-aware budget below.

Current model (serial, single partition):

- One batch in flight at any time. `source.next().await` yields one `RecordBatch`; `writer.write(&batch).await` consumes it; loop.
- No buffering between source and destination.
- Async readers don't prefetch; async writers buffer one row group internally (configure `WriterProperties::set_max_row_group_row_count` to keep this bounded — default 1,048,576 rows). `set_max_row_group_bytes` offers a byte-based cap, the natural cross-connector memory lever once ≥2 connectors exist.
- Peak per-pipeline memory ≈ `1 × batch_bytes + writer_row_group_buffer`.

Parallel partitions (deferred to partition feature):

- Per partition: same 1-batch-in-flight + writer buffer.
- Concurrency cap K via `stream::iter(partitions).buffered(K)`.
- Worst-case memory ≈ `K × (batch_bytes + writer_row_group_buffer)`.
- Default K = `min(parallelism_config, available_parallelism())`.
- Tune row group size down when K > 1.

Deferred (both):

- Byte-aware budget. Memory is bounded by batch shape × K, with no semaphore. If real workloads show skew (huge variable-width columns) blowing out the bound, `transferred-core` gets one and partitions acquire permits sized by `RecordBatch::get_array_memory_size()`.
- Concurrent transfers in one process. Each transfer assumes it owns the worker's budget, so several `Transfer.run()` calls compound memory. Run them in separate processes if isolation matters.

Python-side memory (iterable path via `_iterable_to_reader`):

- Generator sources stream one row at a time. `_iterable_to_reader` collects `_BATCH_SIZE` rows (4096) into a tuple via `itertools.batched`, calls `pa.RecordBatch.from_pylist(chunk)`, drops the tuple, hands the batch to Rust via Arrow C Data Interface. One FFI crossing per batch.
- Peak Python-side memory per batch ≈ `_BATCH_SIZE × avg_row_bytes × 2` (chunk + Arrow buffers briefly co-resident).
- List sources: caller is responsible for what they materialise — engine cannot help if the user pre-builds a 10 GiB list. Same for a `pa.Table`; `Transfer`'s docstring asks for a reader once the data outgrows RAM.
- `memory_budget_mb=` knob (deferred): translated to row count via running average row size, adjusts batch_size adaptively.

**Conversion seam — design intent.** Row-shape normalization (dict / dataclass / pydantic → `dict[str, Any]`) and dict → Arrow batch building both happen on the **Python side**. Rust only ever sees `arrow::RecordBatch` arriving across the C Data Interface, single hot path.

Rationale:

- Both paths cross the CPython FFI **once per cell** — every read of a `PyLongObject` / `PyUnicodeObject` is a CPython API call whichever language owns the loop. The gap is a constant factor (pyarrow ~2x), not an order of magnitude.
- So the decisive factor is **code volume**: ~200 lines of unsafe-ish PyO3 conversion, null handling, schema inference and nested types, against one `pa.RecordBatch.from_pylist()` call into a battle-tested implementation that the rest of the ecosystem already speaks.
- Cost accepted: pyarrow is an **optional dep** via the `transferred[arrow]` extra (`transferred[iterable]` aliased, ~30 MB wheel), so a base install stays lean for Rust-native connectors. Missing pyarrow at iterable conversion raises `ImportError` with an install hint; a DataFrame needs no pyarrow of its own.

Fast path for callers who already have Arrow: pass the DataFrame itself, which skips the iterable conversion and goes straight to the C Data Interface.

### Runtime contract

- **Atomic loads.** Each backend uses its own native atomic primitive.
    - BQ: Storage Write API in `pending` mode against a staging table named per load, then `CREATE OR REPLACE TABLE target AS SELECT * FROM staging`, then `DROP TABLE staging`. That one statement is where atomicity comes from. It is a query rather than the cheaper copy job because rows the Storage Write API has just committed sit in [write-optimized storage](https://docs.cloud.google.com/bigquery/docs/write-api-rest), which a copy job does not read — it returns zero rows, a clone the same, and a rename is refused with `has streaming data`. Flushing takes minutes, up to 90 in rare cases, and cannot be asked for. A `SELECT` is the only reader that sees them, so a load pays for one scan of what it wrote and the target is recreated — labels, description and table-level IAM do not survive. Staging carries a timestamp because a table created under a just-dropped name stays invisible to the Storage Write API, which refuses the write stream with `NotFound`. It is created through `tables.insert` with a typed field list rather than DDL, which is where `partition_by`/`cluster_by` land too, so the only SQL a load builds is the swap and the drop. Schema enforcement is server-side: AppendRows rejects a batch whose Arrow field does not match the column, naming both. No GCS staging, no Parquet encoding, no `staging_bucket` knob on the public API.
    - Postgres: staging table built from the source-derived schema, `COPY ... FROM STDIN`, then `BEGIN; DROP target; RENAME staging; COMMIT;` under transactional DDL. The swap runs through `Client::transaction()`, whose `Drop` rolls back — otherwise a failed statement strands the session in an aborted transaction and silently swallows staging cleanup. No client-side schema compare: source schema wins and the target is replaced outright, so there is nothing to compare against. Indexes, grants and ownership are not preserved.
      Transfers never leave the destination half-written. `mode="append"` and `mode="upsert"` are out of scope while the project is in initial development.
- **Source filter surface.** `table=` and `query=` bound the extract. No partial filter DSL on top — keeps the API one knob wide.
- **Errors.** Every failure surfaces as a `TransferredError` subclass, whichever connector raised it.
- **Credentials.** All GCP auth delegates to `google-cloud-auth`: Application Default Credentials, `GOOGLE_APPLICATION_CREDENTIALS` service-account JSON, gcloud user creds, workload identity. Postgres uses standard DSN-embedded creds or libpq env vars.
- **Run report.** `RunReport` returned by `.run()` is the canonical post-run record. Logs are for trace; `RunReport` is for programs.
- **Logging.** Rust uses `log`. `pyo3-log` forwards records into Python's `logging` so users get one config story (`logging.getLogger("transferred").setLevel(...)`).
- **Batching.** Reader batch size is its own default (Parquet ≈ 1024 rows). No bytes target enforced; in-flight memory bounded by 1 batch per partition (see Memory model).
- **Concurrency.** Async end-to-end on a tokio runtime the Rust side builds per `run()` — current-thread while a transfer is one serial pipeline; multi-thread arrives with concurrent partitions. Separate transfers run in separate processes. `run()` detaches from the GIL for its whole duration. Supported interpreters: Python 3.12+, with wheels for 3.14 and 3.15, standard and free-threaded (`cp314`, `cp314t`, `cp315`, `cp315t`) — see Tech stack.

### Incremental loads

See [INCREMENTAL.md](INCREMENTAL.md)

### Type mapping

Arrow (`RecordBatch`) is the internal transport; no Arrow type name is spelled in the Python API. Cross-destination type identity is not a goal either — `STRING` in BQ, `text` in PG and `Utf8` in Arrow remain independent vocabularies.

`transferred-core::types` defines one closed, flat `ColumnType` enum covering every logical type `transferred` models: `Bool`, `Int(IntWidth)`, `Float(FloatWidth)`, `Decimal(Decimal)`, `Utf8`, `Binary`, `Date`, `Timestamp(TimeZone)`, `Interval`, `Json`, `Uuid`, `Geo(Geo)`, `Range(RangeElement)`, and `Opaque(Opaque)`. Variants are added only when a connector ships them.

- **Sources** build fields via `ColumnType::field(name)` (always nullable) and pack structured extensions through core helpers (`Range`, `Geo`, `Opaque`). Arrow-speaking sources (BQ Storage Read) validate pass-through columns with `ColumnType` and wrap semantic ones (`JSON`, `GEOGRAPHY`, `RANGE`).
- **Format destinations** (`FilesDestination` with Parquet) hand `RecordBatch`es straight to the writer, preserving layouts and extension metadata verbatim.
- **Typed destinations** (`PostgresDestination`, `BigQueryDestination`) parse schemas through `CanonicalSchema` and `match` `ColumnType` without `_ =>` (`clippy::wildcard_enum_match_arm`). Every variant is explicitly mapped, consciously demoted to its storage type (`Opaque` → bytes; integer/decimal `Range` → 5-field `Struct` where native `RANGE` is absent), or explicitly refused.
- **Unknown Arrow extensions** on external Parquet/DataFrame inputs emit a `WARN` and classify by their underlying storage `DataType` instead of failing the load.
- **No lossy runtime coercion or `NULL` substitution.** Unsupported types fail at schema check (all offending columns listed together); out-of-range values fail on the offending row and roll back staging.

**Extension types owned by `transferred-core`:**

| `ColumnType`          | Arrow storage + extension                                                 | Notes                                                                                                                           |
| --------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `Json`                | `Utf8` + `arrow.json`                                                     | Canonical extension.                                                                                                            |
| `Uuid`                | `FixedSizeBinary(16)` + `arrow.uuid`                                      | Canonical extension, RFC 4122 big-endian bytes.                                                                                 |
| `Geo(Geo)`            | `Binary` + `geoarrow.wkb`                                                 | Community extension. WKB/EWKB bytes; planar vs spherical edges and optional `EPSG:<code>` authority CRS.                        |
| `Range(RangeElement)` | `Struct{lower, upper, lower_inc, upper_inc, empty}` + `transferred.range` | Private extension over `Int32`, `Int64`, `Decimal(Decimal)`, `Date`, `Timestamp(TimeZone)`. Core owns builders and `RangeArray`. |
| `Opaque(Opaque)`      | `Binary` + `arrow.opaque`                                                 | Canonical extension (`{type_name, vendor_name}`) + `WARN` for unmapped source types. Destinations write bytes or fail.          |

**Concrete coverage (Postgres source):**

| Source type (Postgres)           | `ColumnType` / Arrow representation                                   | Notes                                                                                |
| -------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `bool`                           | `Bool` (`Boolean`)                                                    | Native.                                                                              |
| `int2`/`int4`/`int8`             | `Int(Bits16/Bits32/Bits64)` (`Int16`/`Int32`/`Int64`)                 | Native. Incoming `Bits8` widens to `int2` on PG write.                               |
| `float4`/`float8`                | `Float(Bits32/Bits64)` (`Float32`/`Float64`)                          | Native.                                                                              |
| `numeric(p,s)`                   | `Decimal::Bits128 { precision, scale }` (`Decimal128(p,s)`)           | Native. Bare `numeric` → `(38, 9)` (BQ `NUMERIC`) + `WARN`.                          |
| `text`/`varchar`/`enum`/`citext` | `Utf8`                                                                | Native. Enum variant set and `citext` case-folding are not carried.                  |
| `bytea`                          | `Binary`                                                              | Native.                                                                              |
| `date`                           | `Date` (`Date32`)                                                     | Native.                                                                              |
| `timestamp`/`timestamptz`        | `Timestamp(Naive/Utc)` (`Timestamp(Microsecond, None / Some("UTC"))`) | Native.                                                                              |
| `interval`                       | `Interval` (`Interval(MonthDayNano)`)                                 | Native, exact match.                                                                 |
| `uuid`                           | `Uuid` (`FixedSizeBinary(16)` + `arrow.uuid`)                         | Canonical extension.                                                                 |
| `json`/`jsonb`                   | `Json` (`Utf8` + `arrow.json`)                                        | Canonical extension.                                                                 |
| `geometry`/`geography` (PostGIS) | `Geo` (`Binary` + `geoarrow.wkb` + CRS)                               | Community extension. EWKB passed through; column CRS from typmod.                    |
| `tsrange`/`int4range`/...        | `Range(RangeElement)` (`Struct{5 fields}` + `transferred.range`)      | Private extension. Bounds null when infinite; `empty` separates empty from SQL NULL. |
| `hstore`, `ltree`, composites    | `Opaque` (`Binary` + `arrow.opaque`)                                  | Raw wire bytes + `WARN`.                                                             |

### Tech stack

| Concern         | Choice                                                  | Reason                                                           |
| --------------- | ------------------------------------------------------- | ---------------------------------------------------------------- |
| Core            | Rust                                                    | Performance, types, no GC.                                       |
| Python binding  | PyO3 + maturin, `cp314`/`cp315` + `t` variants          | Standard for adoption; free-threaded included.                   |
| Internal format | Apache Arrow (`arrow-rs`)                               | Zero-copy to BQ, Parquet, Polars.                                |
| Async runtime   | Tokio                                                   | Required by most cloud SDKs.                                     |
| Postgres        | `tokio-postgres` + binary `COPY`                        | `COPY` is the fastest extract path.                              |
| BigQuery        | `google-cloud-bigquery` + `google-cloud-bigquery-v2`    | Storage Write/Read direct, no Parquet/GCS staging. Google's own. |
| GCP auth        | `google-cloud-auth`                                     | ADC, service-account JSON, gcloud, workload identity.            |
| Object storage  | `object_store` crate                                    | Unified S3/GCS/Azure API.                                        |
| Parquet         | `parquet` (arrow-rs)                                    | Same family as Arrow. Audit gaps vs Polars.                      |
| Errors          | `thiserror`, surfaced as `transferred.TransferredError` | One root exception, typed subclasses.                            |
| Logging         | `log` bridged into Python `logging` by `pyo3-log`       | One config story for users.                                      |
| License         | MIT                                                     | Liberal. Matches the rest of the analytical Python/Rust stack.   |

### Known risks

- **Parquet feature gaps.** Mitigation: keep a running list of formats Polars failed on; verify each against `arrow-rs` before claiming coverage. Upstream patches if we have to.
- **Tricky types silently broken.** Mitigation: typed destinations match `ColumnType` without wildcards, refusing any type they cannot represent and naming all offending columns upfront rather than silently coercing.
- **Free-threaded ecosystem maturity.** Mitigation: `transferred` itself only depends on PyO3 + arrow-rs across the FFI seam. Users on free-threaded Python are responsible for their own dependency stack.

## Strategy

Versioned roadmap and milestone scope live in [PLAN.md](../../PLAN.md), shipped versions in [DONE.md](../../DONE.md). DESIGN.md covers architecture and contracts only.
