//! Dogfood: in-memory batches → `FilesDestination` → `FilesSource` → in-memory collector,
//! both legs orchestrated by `Transfer`. Wide schema of round-trip-safe Arrow types.

#![cfg(test)]
#![expect(clippy::arithmetic_side_effects, reason = "tests code")]

use std::iter;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, FixedSizeBinaryArray, Float64Array,
    Int32Array, Int64Array, ListArray, StringArray, TimestampMicrosecondArray, UInt16Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute;
use arrow::record_batch::RecordBatch;
use arrow_schema::extension::{ExtensionType as _, Json, Opaque, Uuid};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use futures::{TryStreamExt as _, stream};
use tempfile::tempdir;
use transferred_core::{BatchStream, Destination, RunReport, Source, Transfer, TransferredResult};
use transferred_files::{Compression, FilesDestination, FilesSource, GlobOrPaths, Parquet};

#[tokio::test]
async fn parquet_dogfood() {
    // Arrange
    let dir = tempdir().unwrap();
    let path = dir.path().join("out");
    let schema = input_schema();
    let input = vec![input_batch(&schema, 5, 0), input_batch(&schema, 3, 100)];
    let total_rows = u64::try_from(input.iter().map(RecordBatch::num_rows).sum::<usize>()).unwrap();

    // Act
    let write_report = write_parquet(input.clone(), &path).await;
    let (read_report, read) = read_parquet(&write_report).await;

    // Assert
    assert!(path.is_dir());
    assert_eq!(write_report.written_objects.len(), 1);
    assert_eq!(write_report.rows, total_rows);
    assert!(write_report.bytes_written > 0);
    assert_eq!(read_report.rows, total_rows);

    let read_schema = read[0].schema();
    assert_eq!(read_schema.fields(), schema.fields());
    assert_extensions_present(&read_schema);

    let concat_in = compute::concat_batches(&schema, &input).unwrap();
    let concat_read = compute::concat_batches(&read_schema, read.iter()).unwrap();
    assert_eq!(concat_in, concat_read);
}

/// Checks extension metadata survived, which a field equality also passes when absent on both sides.
fn assert_extensions_present(schema: &Schema) {
    // Names spelled out, not taken from `Uuid::NAME`: a wrong constant would agree with itself.
    assert_eq!(extension_name(schema, "uuid"), Some("arrow.uuid"));
    assert_eq!(extension_name(schema, "json"), Some("arrow.json"));
    assert_eq!(extension_name(schema, "opaque"), Some(Opaque::NAME));
    assert_eq!(
        extension_metadata(schema, "opaque"),
        Some(r#"{"type_name":"macaddr","vendor_name":"PostgreSQL"}"#)
    );
}

/// Dumps in-memory batches to zstd Parquet parts under `path`.
async fn write_parquet(input: Vec<RecordBatch>, path: &Path) -> RunReport {
    Transfer::new(
        Box::new(MemorySource(input)),
        Box::new(FilesDestination::new(
            path.to_path_buf(),
            Arc::new(Parquet::new(Compression::Zstd)),
            false,
        )),
    )
    .run()
    .await
    .unwrap()
}

/// Reads the parts a write reported back into memory, alongside the read's own report.
async fn read_parquet(written: &RunReport) -> (RunReport, Vec<RecordBatch>) {
    let parts = written.written_objects.iter().map(PathBuf::from).collect();
    let (sender, receiver) = mpsc::channel();

    let report = Transfer::new(
        Box::new(FilesSource::new(
            GlobOrPaths::Paths(parts),
            Arc::new(Parquet::default()),
        )),
        Box::new(MemoryDestination(sender)),
    )
    .run()
    .await
    .unwrap();

    (report, receiver.iter().collect())
}

#[expect(clippy::too_many_lines, reason = "lists every round-tripped type")]
fn input_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("i32", DataType::Int32, false),
        Field::new("i64", DataType::Int64, true),
        Field::new("u16", DataType::UInt16, false),
        Field::new("f64", DataType::Float64, true),
        Field::new("bool", DataType::Boolean, true),
        Field::new("utf8", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("date", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "list",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        ),
        // Extension types live in field metadata; the round-trip must carry it through Parquet.
        Field::new("uuid", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid),
        Field::new("json", DataType::Utf8, true).with_extension_type(Json::default()),
        // `uuid` and `json` serialize no metadata of their own, so only this field proves the
        // second reserved key survives — the one every CRS-carrying geo type rides in.
        Field::new("opaque", DataType::Binary, true)
            .with_extension_type(Opaque::new("macaddr", "PostgreSQL")),
    ]))
}

fn input_batch(schema: &Arc<Schema>, rows: u8, offset: u8) -> RecordBatch {
    let columns = [plain_columns(rows, offset), extension_columns(rows, offset)].concat();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Columns of the schema's built-in Arrow types, nulls sprinkled at different strides.
#[expect(clippy::too_many_lines, reason = "lists every built-in type")]
fn plain_columns(rows: u8, offset: u8) -> Vec<ArrayRef> {
    let timestamps = TimestampMicrosecondArray::from_iter_values(
        (0..rows).map(|row| 1_700_000_000_000_000 + i64::from(row) * 1_000_000),
    )
    .with_timezone("UTC");
    let lists = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::from_lengths(iter::repeat_n(2, rows.into())),
        Arc::new(Int32Array::from_iter_values(0..i32::from(rows) * 2)),
        None,
    );

    vec![
        Arc::new(Int32Array::from_iter_values(
            (0..rows).map(|row| i32::from(row + offset)),
        )),
        sparse::<Int64Array, _>(rows, 3, |row| i64::from(row + offset)),
        Arc::new(UInt16Array::from_iter_values((0..rows).map(u16::from))),
        sparse::<Float64Array, _>(rows, 2, |row| f64::from(row) * 1.25),
        sparse::<BooleanArray, _>(rows, 3, |row| row % 2 == 0),
        sparse::<StringArray, _>(rows, 4, |row| format!("s{}", row + offset)),
        sparse::<BinaryArray, _>(rows, 2, |row| [row, row + 1, row + 2]),
        sparse::<Date32Array, _>(rows, 5, |row| 19_000 + i32::from(row)),
        Arc::new(timestamps),
        Arc::new(lists),
    ]
}

/// Columns whose type lives in field metadata, which the Parquet round-trip must carry through.
fn extension_columns(rows: u8, offset: u8) -> Vec<ArrayRef> {
    let uuids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        (0..rows).map(|row| (row % 3 != 0).then_some([row; 16])),
        16,
    )
    .unwrap();

    vec![
        Arc::new(uuids),
        sparse::<StringArray, _>(rows, 2, |row| format!(r#"{{"i": {}}}"#, row + offset)),
        // Six macaddr bytes, as an unmapped Postgres type reaches Arrow.
        sparse::<BinaryArray, _>(rows, 2, |_| b"\x08\x00\x2b\x01\x02\x03"),
    ]
}

/// `rows` values from `value`, null on every multiple of `stride`, row 0 included.
fn sparse<Column, Value>(rows: u8, stride: u8, value: impl Fn(u8) -> Value) -> ArrayRef
where
    Column: Array + FromIterator<Option<Value>> + 'static,
{
    Arc::new(
        (0..rows)
            .map(|row| (row % stride != 0).then(|| value(row)))
            .collect::<Column>(),
    )
}

/// Canonical Arrow extension name a field carries in its metadata, if any.
fn extension_name<'schema>(schema: &'schema Schema, field: &str) -> Option<&'schema str> {
    schema.field_with_name(field).unwrap().extension_type_name()
}

/// Serialized parameters of a field's extension type, the second reserved key, if any.
fn extension_metadata<'schema>(schema: &'schema Schema, field: &str) -> Option<&'schema str> {
    schema
        .field_with_name(field)
        .unwrap()
        .extension_type_metadata()
}

/// Yields fixed batches as a single partition.
struct MemorySource(Vec<RecordBatch>);

#[async_trait]
impl Source for MemorySource {
    async fn stream_partitions(self: Box<Self>) -> TransferredResult<Vec<BatchStream>> {
        let stream = stream::iter(self.0.into_iter().map(Ok));
        Ok(vec![Box::pin(stream)])
    }
}

/// Sends every batch down a channel; the run drops the sender, which ends the receiver's iterator.
struct MemoryDestination(mpsc::Sender<RecordBatch>);

#[async_trait]
impl Destination for MemoryDestination {
    async fn write_partitions(
        self: Box<Self>,
        partitions: Vec<BatchStream>,
    ) -> TransferredResult<RunReport> {
        let mut rows: u64 = 0;
        for mut partition in partitions {
            while let Some(batch) = partition.try_next().await? {
                rows += u64::try_from(batch.num_rows()).expect("row count fits u64");
                self.0.send(batch).expect("receiver outlives the run");
            }
        }
        Ok(RunReport {
            rows,
            bytes_written: 0,
            written_objects: vec![],
            duration: Duration::ZERO,
        })
    }
}
