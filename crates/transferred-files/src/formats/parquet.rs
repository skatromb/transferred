//! Parquet codec — `FormatRead` + `FormatWrite` over the arrow-rs `parquet` crate.

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use transferred_core::{BatchStream, TransferredError, TransferredResult};
// Leading `::` selects the extern `parquet` crate, not this `formats::parquet` module.
use ::parquet::arrow::AsyncArrowWriter;
use ::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use ::parquet::file::properties::WriterProperties;

use super::{FileReader, FileWriter, FormatRead, FormatWrite};
use parquet::basic::{Compression as ParquetCompression, ZstdLevel};

/// Compression codec for Parquet column chunks. Default = `Zstd`.
#[derive(Debug, Clone, Copy, Default)]
pub enum Compression {
    /// Zstandard, default level.
    #[default]
    Zstd,
    /// Snappy.
    Snappy,
    /// No compression.
    Uncompressed,
}

impl From<Compression> for ParquetCompression {
    fn from(compression: Compression) -> Self {
        match compression {
            Compression::Zstd => Self::ZSTD(ZstdLevel::default()),
            Compression::Snappy => Self::SNAPPY,
            Compression::Uncompressed => Self::UNCOMPRESSED,
        }
    }
}

/// Parquet file format. Carries encoder knobs; decoding needs none.
#[derive(Debug, Clone, Copy, Default)]
pub struct Parquet {
    /// Compression codec for column chunks.
    pub compression: Compression,
}

impl Parquet {
    /// Builds a Parquet codec.
    pub const fn new(compression: Compression) -> Self {
        Self { compression }
    }

    /// Writer settings: this codec's compression, parquet-rs defaults for the rest.
    fn properties(self) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(self.compression.into())
            .build()
    }
}

#[async_trait]
impl FormatRead for Parquet {
    async fn read(&self, reader: Box<dyn FileReader>) -> TransferredResult<BatchStream> {
        let stream = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|err| TransferredError::in_source(format!("parquet reader init: {err}")))?
            .build()
            .map_err(|err| TransferredError::in_source(format!("parquet reader build: {err}")))?
            .map(|batch| {
                batch.map_err(|err| TransferredError::in_source(format!("parquet read: {err}")))
            });
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl FormatWrite for Parquet {
    fn file_extension(&self) -> &'static str {
        "parquet"
    }

    async fn write(
        &self,
        writer: Box<dyn FileWriter>,
        mut batches: BatchStream,
    ) -> TransferredResult<u64> {
        let first = batches
            .try_next()
            .await?
            .ok_or_else(|| TransferredError::EmptySource)?;

        let mut arrow_writer =
            AsyncArrowWriter::try_new(writer, first.schema(), Some(self.properties()))
                .map_err(TransferredError::in_destination)?;

        let mut all_batches = stream::iter([Ok(first)]).chain(batches);
        while let Some(batch) = all_batches.try_next().await? {
            arrow_writer
                .write(&batch)
                .await
                .map_err(TransferredError::in_destination)?;
        }

        let metadata = arrow_writer
            .close()
            .await
            .map_err(TransferredError::in_destination)?;
        u64::try_from(metadata.file_metadata().num_rows()).map_err(TransferredError::in_destination)
    }
}
