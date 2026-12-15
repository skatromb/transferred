use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use futures::{StreamExt as _, stream};
use log::warn;
use tokio::fs::{self, File};
use transferred_core::{BatchStream, Destination, RunReport, TransferredError, TransferredResult};

use crate::formats::FormatWrite;

/// Writes `part-NNNNN.{extension}` files to a directory, or one `{dir}.{extension}` when `single_file`.
///
/// Write is atomic via tmp dir + rename. Written paths land in `RunReport.written_objects`.
#[derive(Clone)]
pub struct FilesDestination {
    path: PathBuf,
    format: Arc<dyn FormatWrite>,
    single_file: bool,
}

#[async_trait]
impl Destination for FilesDestination {
    async fn write_partitions(
        self: Box<Self>,
        partitions: Vec<BatchStream>,
    ) -> TransferredResult<RunReport> {
        let start = Instant::now();
        let tmp_dir = make_tmp(&self.path);
        fs::create_dir_all(&tmp_dir).await?;

        let written: TransferredResult<_> = async {
            let written = self.write_files(&tmp_dir, partitions).await?;
            self.atomic_replace(&tmp_dir).await?;
            Ok(written)
        }
        .await;
        if written.is_err() {
            cleanup(&tmp_dir).await;
        }

        report(&written?, start).await
    }
}

impl FilesDestination {
    /// Builds a destination. No I/O performed.
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "It's Python's keyword only argument `single_file=`"
    )]
    pub fn new(path: PathBuf, format: Arc<dyn FormatWrite>, single_file: bool) -> Self {
        Self {
            path,
            format,
            single_file,
        }
    }

    /// Picks a filename: `{dir}.{ext}` if `single_file`, else `part-NNNNN.{ext}`.
    fn output_filename(&self, part: usize) -> String {
        let ext = self.format.file_extension();
        let base_name = self.path.file_name().map_or_else(
            || "data".to_owned(),
            |name| name.to_string_lossy().into_owned(),
        );

        if self.single_file {
            format!("{base_name}.{ext}")
        } else {
            format!("part-{part:05}.{ext}")
        }
    }

    /// Creates and writes files into `tmp_dir`; returns the final paths and row counts.
    async fn write_files(
        &self,
        tmp_dir: &Path,
        partitions: Vec<BatchStream>,
    ) -> TransferredResult<Vec<Written>> {
        let mut written = Vec::new();
        for stream in self.file_streams(partitions) {
            let mut batches = stream.peekable();
            if Pin::new(&mut batches).peek().await.is_none() {
                continue; // skip empty partitions — no stray part file
            }

            let name = self.output_filename(written.len().saturating_add(1));
            let file = File::create(tmp_dir.join(&name)).await?;

            let rows = self.format.write(Box::new(file), Box::pin(batches)).await?;
            written.push(Written {
                path: self.path.join(&name),
                rows,
            });
        }

        if written.is_empty() {
            return Err(TransferredError::EmptySource);
        }

        Ok(written)
    }

    /// Groups partitions into one stream per output file: all into one if `single_file`.
    fn file_streams(&self, partitions: Vec<BatchStream>) -> Vec<BatchStream> {
        if self.single_file {
            vec![Box::pin(stream::iter(partitions).flatten())]
        } else {
            partitions
        }
    }

    /// Atomically overwrites `path` dir with `tmp_dir`, removing any existing output first.
    async fn atomic_replace(&self, tmp_dir: &Path) -> TransferredResult<()> {
        if let Err(err) = fs::remove_dir_all(&self.path).await
            && err.kind() != ErrorKind::NotFound
        {
            return Err(err.into());
        }

        fs::rename(tmp_dir, &self.path).await?;

        Ok(())
    }
}

/// A file the destination produced.
struct Written {
    path: PathBuf,
    rows: u64,
}

/// Sums up the files a run wrote: rows, bytes on disk, and their paths.
async fn report(written: &[Written], start: Instant) -> TransferredResult<RunReport> {
    let mut bytes_written: u64 = 0;
    for file in written {
        bytes_written = bytes_written.saturating_add(fs::metadata(&file.path).await?.len());
    }

    Ok(RunReport {
        rows: written.iter().map(|file| file.rows).sum(),
        bytes_written,
        written_objects: written
            .iter()
            .map(|file| file.path.display().to_string())
            .collect(),
        duration: start.elapsed(),
    })
}

/// Removes a leftover tmp directory, logging non-`NotFound` failures.
async fn cleanup(tmp_dir: &Path) {
    if let Err(err) = fs::remove_dir_all(tmp_dir).await
        && err.kind() != ErrorKind::NotFound
    {
        warn!(target: "files::destination", "failed to remove tmp dir {}: {err}", tmp_dir.display());
    }
}

/// Creates `{name}.tmp` near the `final_path`, for staging files.
fn make_tmp(final_path: &Path) -> PathBuf {
    let mut name = final_path.file_name().map_or_default(OsStr::to_os_string);
    name.push(".tmp");

    final_path.with_file_name(name)
}
