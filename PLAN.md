# `transferred` — Plan

What is left to build. Shipped versions move to [DONE.md](./DONE.md); architecture and contracts are in [DESIGN.md](./docs/design/DESIGN.md).

Legend: `[x]` done · `[~]` in progress · `[ ]` pending.

## Interlude — Canonical column types

Goal: one closed, self-contained type vocabulary in `transferred-core`, so a connector author learns supported types, extension packing, and conscious storage fallbacks from `transferred-core::types` rather than reading `transferred-postgres`.

**Scope:**

- `transferred-core::types`: flat `ColumnType` enum (`Bool`, `Int(IntWidth)`, `Float(FloatWidth)`, `Decimal(Decimal)`, `Utf8`, `Binary`, `Date`, `Timestamp(TimeZone)`, `Interval`, `Json`, `Uuid`, `Geo(Geo)`, `Range(RangeElement)`, `Opaque(Opaque)`), grown only when a connector ships a new type. All fields nullable (`ColumnType::field(name)`).
- `CanonicalSchema` for typed destinations: validates every column at once (reporting all incompatible columns in one error), logs `WARN` and unwraps unknown external Arrow extensions to their storage type, and losslessly casts non-canonical Arrow layouts (`Utf8View`, `LargeUtf8`, `BinaryView`, `LargeBinary`, untagged `FixedSizeBinary`, `UInt8..UInt64`, `Float16`, `Dictionary`, `RunEndEncoded`, `Second`/`Millisecond` timestamps) with `CastOptions { safe: false }`. Already-canonical batches return untouched.
- Move `Geo` (`geoarrow.wkb`) and `Range` (`transferred.pg_range` → `transferred.range`) from `transferred-postgres` into `transferred-core`. `Range` owns `RangeElement`, row-wise `Range::append`, columnar `Range::from_half_open`, `RangeArray` reader, and `RangeElement::struct_fields` for destinations storing numeric ranges as structs.
- Shared test corpus in `transferred-core`: canonical `RecordBatch`es covering every `ColumnType` variant and edge case (nulls, pre-1970 temporals, empty/unbounded/null ranges, planar/spherical geo with and without EPSG, opaque).
- Retrofit `transferred-postgres` source and destination onto `ColumnType`, `CanonicalSchema`, `Range`, and `Geo`, collecting all schema errors per table instead of failing on the first column.

**Tasks:**

- [ ] `ColumnType`, `IntWidth`, `FloatWidth`, `Decimal`, `TimeZone`, `Geo`, `Opaque`, and `Range` (`transferred.range` + builders + `RangeArray`) in `transferred-core::types`.
- [ ] `CanonicalSchema` layout normalization + multi-column error reporting in `transferred-core::types`.
- [ ] Conformance test corpus in `transferred-core` + round-trip unit tests.
- [ ] Retrofit `transferred-postgres` onto `transferred-core::types`, deleting `transferred-postgres::{pg_range, geoarrow}`.

## 0.2.0 — BigQuery destination

Goal: atomic full load PG → BQ. Direct type mapping on `transferred-core::types`, no coercion engine.

**Scope:**

- `transferred-bigquery` destination: Storage Write API in `pending` mode against a per-load staging table → `CREATE OR REPLACE TABLE target AS SELECT * FROM staging` → `DROP TABLE staging`. No GCS staging. Why a query and not a copy job is in DESIGN's runtime contract.
- Client: the official `google-cloud-bigquery` 0.18 (GA), with `google-cloud-bigquery-v2` 1.0 for table and dataset metadata. It carries no `arrow` of its own to collide with ours, and the BQ source reads through the same crate.
- Destination table-creation options bag (additive over the source-derived DDL): BQ `partition_by=`/`cluster_by=`, both set-at-create and cost-relevant. A PG `primary_key=` waits for incremental loads, which is the only thing that reads one.
- Auth via `google-cloud-auth` (ADC, service-account JSON, gcloud, workload identity).
- Direct `ColumnType` ↔ BQ mapping via `CanonicalSchema`: `GEOGRAPHY` exists only in WGS84 — `Geo` with `Epsg(4326)` (spherical, or planar without Z/M) maps to BQ `GEOGRAPHY`; missing CRS, non-4326 EPSG, or non-authority CRS (PROJJSON/WKT2) errors. Unsupported types error upfront across all columns, no tiered coercion.
- `Range(Date | Timestamp(_))` maps to BQ `RANGE<DATE|DATETIME|TIMESTAMP>` (failing on `empty` or continuous bounds outside `[lower, upper)`); `Range(Int32 | Int64 | Decimal(_))` has no native BQ `RANGE` and lands explicitly as a 5-field `RECORD` struct via `RangeElement::struct_fields`.
- Extend `ColumnType` with `Decimal::Bits256` (`BIGNUMERIC`), `Struct`, and `List` as their BQ mappings land.
- `Timestamp(TimeZone::Naive)` → BQ `DATETIME`, never `TIMESTAMP`. Both Arrow `None` and PG `timestamp` mean wall-clock without a zone, and `TIMESTAMP` is an instant, so reaching for it would invent a zone for the commonest column type in a PG schema. An instant needs the zone named, which nothing in the API can say yet.
- `TableFieldSchema.timestamp_precision` lets a BQ column hold picoseconds, which no Arrow unit reaches. Reading one truncates to `Nanosecond`.

**Tasks:**

- [~] Storage Write client. `write.arrow(schema).pending(table)` opens the stream, `append(batch).send()` hands back one future per batch, `finalize()` then `commit()` close it. Row-level failures arrive as errors already, both `row_errors` and the `Response::Error` that rides inside a successful response.
- [ ] Arrow over the wire as IPC bytes, framed by `ipc.rs`. The crate depends on no `arrow`, so no version of it ever meets ours — Google's own integration tests frame the bytes the same way.
- [ ] Staging table through `TableService::insert_table`, no DDL. Arrays are `mode = REPEATED`, structs are `RECORD` plus nested `fields`, precision and scale are their own fields, and `partition_by`/`cluster_by` land as `TimePartitioning`/`Clustering`. The table name travels as data, so nothing here is spelled into SQL.
- [ ] Swap and drop-staging as query jobs, located from the dataset through `DatasetService::get_dataset`. Both name a table inside SQL text, so `check_identifier` still guards them.
- [ ] Auth. `google-cloud-auth` honours `GOOGLE_APPLICATION_CREDENTIALS` but has no `_JSON` twin, so CI reads the variable itself and builds the credential from the key with `service_account::Builder`.
- [~] `ColumnType` ↔ BQ mapping via `CanonicalSchema` (exhaustive match, internal only). The schema comes from the source, so no BQ type is ever named in Python. So far: primitives, `JSON`, `NUMERIC` and `BIGNUMERIC`; remaining: `GEOGRAPHY`, `RANGE`, `uuid` and structs.
    - Type names are ours: `TableFieldSchema::type` is a bare `String` in the generated client, so nothing checks the spelling before the server does.
    - What BQ accepts from an Arrow batch was measured, not assumed: `Decimal128` matches a `NUMERIC` column and `Decimal256` a `BIGNUMERIC`, each refusing the other; `TIMESTAMP` and `DATETIME` take microseconds only, naming the unit when they refuse; `Int16` and `Float32` widen on their own.
    - Precision/scale are separate `TableFieldSchema` fields, `ARRAY` is `mode=REPEATED`, `STRUCT` carries `fields` — the type name says nothing about any of them.
    - PG `point` → `Struct{x, y}` of `Float64`. It arrives as `arrow.opaque` today, and has no CRS for `GEOGRAPHY`.
- [~] BQ env-gated integration test — `make check-integration`, credentials via `make gcp-login`.

## 0.3 — Column allowlist

- `PostgresSource(columns=[...])`: only listed columns load, as `COPY table (cols) TO STDOUT`. A listed column missing upstream fails the run.
- Allowlist rather than a denylist: a denylist lets a new upstream column (PII) through.

## Try hypothesis

## Make nice postgres connection class

Postgres gets connection details now like this: "postgres://user:pass@localhost:5432/db". I want it to be a dataclass or something
```python
PostgresConnection:
    host: str
    user: str
    password: str | None = None
    db: str | None = None
    port: Port? | str? = 5432
```

## Interlude — per-destination run report

Runs once the BQ destination lands, while the API is still ours to change.

- `RunReport` becomes per-destination, with the type riding on the destination: `Destination[R]`, then `FilesDestination(Destination[FilesReport])`, and `Transfer[R]` infers `R` from the argument it is handed. `run()` returns `FilesReport` with its paths or `BigQueryReport` with its table and job, and `written_objects` goes away. The generic lives in the hand-written Python wrapper, so the generated `_native` stubs stay as they are.
- In Rust the report is an associated type on `Destination`, and the closed list of destinations lives in `transferred-py`, which constructs every connector anyway. A forgotten destination fails to compile, and so does one whose report has no Python conversion.

```rust
// transferred-core, naming no destination
pub trait Destination {
    type Written;
    async fn write_partitions(self, partitions: Vec<BatchStream>) -> Result<RunReport<Self::Written>>;
}
```

```rust
// transferred-py, the one place a closed list belongs
enum AnyDestination {
    Files(FilesDestination),
    Postgres(PostgresDestination),
    BigQuery(BigQueryDestination),
}

match destination {
    AnyDestination::Files(d) => report_class(Transfer::new(source, d).run().await?),
    AnyDestination::Postgres(d) => report_class(Transfer::new(source, d).run().await?),
    AnyDestination::BigQuery(d) => report_class(Transfer::new(source, d).run().await?),
}
```

- `Transfer` becomes `Transfer<D>`. The source stays `Box<dyn Source>`, having no report to type, so the parameter does not spread; `self: Box<Self>` drops back to `self`.
- DESIGN's API surface and run-report contract follow, before 0.4 starts.

## Interlude — single-stream Source contract

Collapse `Source::stream_partitions` → one `BatchStream`; `Destination::write_partitions` takes the same. Breaking on both traits, so it runs before 0.5 hands us more connectors.

- Partition identity leaves the contract: no destination reads it, and part-file splitting is better done by size on the destination than by whatever shape the source had.
- Parallelism stays, but stops leaking: a source merges its parallel readers into the one stream (`select_all`, or spawned tasks feeding a bounded mpsc); a destination that wants parallel writes fans the stream out to a pool of writers over a bounded channel. Work-stealing beats partition-pinned writers on skew.
- Batches are pointer-sized to move (`RecordBatch` is `Arc`s over buffers) and coarse (~MBs), so the merge point runs at ~10³ msg/s against a channel ceiling in the millions — never the bottleneck.
- DESIGN follows: `Source`/`Destination` signatures, and the memory model's "no internal mpsc channels" narrows to the serial path — reader merges and writer pools use bounded channels, capacity counted into the memory bound.

## 0.4 — S3 + GCS

- S3 destination (Parquet) via `object_store`.
- GCS destination (Parquet) — nearly free once S3 works.

## 0.5 — BigQuery source

Storage Read API, on the `Read` client of `google-cloud-bigquery`.

- The source is `create_read_session` plus the streaming `ReadRows`, with the Arrow IPC bytes coming back through `ipc.rs` the way they went out.
- Round-trip integration tests (PG ↔ BQ) land with the source, which is what reads a loaded table back.
- Measure the Arrow each BQ type arrives as from `ReadRows` (`GEOGRAPHY`, `JSON`, `DATETIME`, `BIGNUMERIC`, `ARRAY`, `STRUCT`), as 0.2.0 measured writes.

## 0.6 — Incremental Postgres -> BQ

Model decided — see [INCREMENTAL.md](./docs/design/INCREMENTAL.md), D1–D10.

- Source type changed between runs: widen the BQ column (`ALTER COLUMN SET DATA TYPE`) where BQ allows, else fall back to full refresh. Never cast into the old type.

## 0.7 — Export into existing Postgres tables

Goal: BQ → PG into tables whose schema someone else owns (migrations, Rails). Never create or alter them.

- Existing target's schema wins: staging is `CREATE TABLE … (LIKE target INCLUDING ALL)`. An absent target is still created from the source.
- Check before COPY: each source column exists in the target with a writable type. A target column the source lacks needs a default. Refuse otherwise, naming the column.
- Encoder picked by (`ColumnType`, target column type): `Decimal::Bits256` → `numeric`, `List` → array, `Struct` → `json`/`jsonb`, `Geo` with `Epsg(4326)` → `geography(_, 4326)`.
- `mode="replace"` (default, atomic swap) and `mode="upsert"`: COPY into staging, then one `INSERT … SELECT … ON CONFLICT (pk) DO UPDATE` in one transaction. Key read from the target's primary key; none → refuse.
- RDS IAM auth: caller puts the token in the DSN as password. Valid 15 min, checked at connect only.
- `sslrootcert=` DSN parameter — pin a CA file instead of the platform store, for `verify-full` against RDS or Cloud SQL. Needs stripping the key before `tokio_postgres::Config` sees it.

## 1.0 — Stable API

- Decide `#[non_exhaustive]` per public type, then drop the `exhaustive_structs`/`exhaustive_enums` allows. It costs struct literals across crates (`RunReport`), exhaustive matches in `transferred-py` (`TransferredError`) and unit-struct construction (`Range`).
- Decide public Rust visibility (`pub` vs `#[doc(hidden)]`) of `transferred-core::types` items.

## Backlog

- Postgres source `query=` — an arbitrary SELECT in place of `table=`, compiled to the same COPY.
- Cross-connector `batch_size` / byte-based memory budget (`set_max_row_group_bytes` + reader batch). Design against ≥2 connectors (PG in 0.1.0, BQ in 0.2.0); don't pin to one connector's shape.
- Airflow / Dagster / whatever is popular operators
- Retries for the transient errors. BQ writes already retry on the SDK's own defaults.
- CLI
- Multiple destinations `Transfer`s
- Try to run code in a [dev container](https://zed.dev/blog/dev-containers)

## Never ~~say never~~

- Transformations beyond what type mapping forces.
- YAML/TOML config.
- Streaming and CDC (but who knows... v2.0?)
