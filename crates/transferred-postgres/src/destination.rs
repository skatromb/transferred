//! Postgres destination. Arrow `RecordBatch` → binary COPY into a staging table, then atomic swap.

mod arrow_to_pg;
mod copy_in;

use std::time::Instant;

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use log::warn;
use tokio_postgres::Client;
use transferred_core::{BatchStream, Destination, RunReport, TransferredError, TransferredResult};

use postgres_protocol::escape::escape_identifier;

use self::arrow_to_pg::Encoder;
use self::copy_in::CopyIn;
use crate::connection::connect;

/// Suffix marking the staging table a load fills before the swap; a leftover one is safe to drop.
pub const STAGING_SUFFIX: &str = "__transferred_staging";

/// PG truncates identifiers past `NAMEDATALEN - 1`, which would let staging collide with its target.
/// See <https://www.postgresql.org/docs/17/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS>.
const MAX_IDENTIFIER_BYTES: usize = 63;

/// A `Destination` that replaces a Postgres table, loading into staging and swapping in one transaction.
pub struct PostgresDestination {
    /// Postgres connection string.
    pub dsn: String,
    /// Table to replace. Created if absent; qualify it to pick a schema.
    pub table: String,
}

impl PostgresDestination {
    /// Constructs a `PostgresDestination`. No I/O performed.
    pub const fn new(dsn: String, table: String) -> Self {
        Self { dsn, table }
    }
}

#[async_trait]
impl Destination for PostgresDestination {
    async fn write_partitions(
        self: Box<Self>,
        partitions: Vec<BatchStream>,
    ) -> TransferredResult<RunReport> {
        let start = Instant::now();
        let client = connect(&self.dsn)
            .await
            .map_err(TransferredError::in_destination)?;
        let mut loader = Loader::new(client, &self.table).await?;
        let rows = loader.replace(partitions).await?;

        Ok(RunReport {
            rows,
            bytes_written: 0,
            written_objects: vec![loader.target],
            duration: start.elapsed(),
        })
    }
}

/// Loads into a target table through its staging table, over one connection.
struct Loader {
    /// Connection every statement of the load runs on.
    client: Client,
    /// Quoted, schema-qualified target, ready to interpolate into SQL.
    target: String,
    /// Quoted, schema-qualified staging table.
    staging: String,
    /// Quoted bare target name the staging table is renamed to, which `ALTER TABLE` wants unqualified.
    target_name: String,
}

impl Loader {
    /// Splits `table` into identifier parts using PG's own parser, then requotes both names.
    async fn new(client: Client, table: &str) -> TransferredResult<Self> {
        let parts: Vec<String> = client
            .query_one("select parse_ident($1)", &[&table])
            .await
            .map_err(TransferredError::in_destination)?
            .get(0);

        let (name, schema) = parts
            .split_last()
            .ok_or_else(|| TransferredError::in_destination("target table name is empty"))?;

        Ok(Self {
            client,
            target: qualify(schema, name),
            staging: qualify(schema, &staging_name(name)?),
            target_name: escape_identifier(name),
        })
    }

    /// Loads into staging and swaps it in, dropping staging if either step fails.
    async fn replace(&mut self, partitions: Vec<BatchStream>) -> TransferredResult<u64> {
        let attempt = async {
            let rows = self.load(partitions).await?;
            self.swap().await?;
            Ok(rows)
        }
        .await;

        if attempt.is_err() {
            self.drop_staging().await;
        }
        attempt
    }

    /// Creates the staging table from the first batch's schema, then COPYs every batch into it.
    async fn load(&self, partitions: Vec<BatchStream>) -> TransferredResult<u64> {
        let mut batches = stream::iter(partitions).flatten().boxed();
        let Some(first) = batches.try_next().await? else {
            return Err(TransferredError::EmptySource);
        };

        let encoder = Encoder::new(first.schema())?;
        self.create_staging(&encoder.declarations()).await?;
        self.copy(&encoder, stream::iter([Ok(first)]).chain(batches).boxed())
            .await
    }

    /// Streams every batch into the staging table through one COPY.
    async fn copy(&self, encoder: &Encoder, mut batches: BatchStream) -> TransferredResult<u64> {
        let mut copy = CopyIn::open(&self.client, &self.staging).await?;
        while let Some(batch) = batches.try_next().await? {
            copy.write_batch(encoder, &batch).await?;
        }

        copy.finish().await
    }

    /// Replaces the target with the staging table in one transaction, so the swap is all-or-nothing.
    async fn swap(&mut self) -> TransferredResult<()> {
        let sql = self.swap_sql();
        let transaction = self
            .client
            .transaction()
            .await
            .map_err(TransferredError::in_destination)?;

        transaction
            .batch_execute(&sql)
            .await
            .map_err(TransferredError::in_destination)?;

        transaction
            .commit()
            .await
            .map_err(TransferredError::in_destination)
    }

    /// Drops the target and renames staging into its place.
    fn swap_sql(&self) -> String {
        format!(
            "drop table if exists {target}; alter table {staging} rename to {target_name};",
            target = self.target,
            staging = self.staging,
            target_name = self.target_name,
        )
    }

    /// Creates the staging table, replacing whatever an interrupted load left behind.
    async fn create_staging(&self, declarations: &str) -> TransferredResult<()> {
        self.client
            .batch_execute(&format!(
                "drop table if exists {staging}; create table {staging} ({declarations})",
                staging = self.staging,
            ))
            .await
            .map_err(TransferredError::in_destination)
    }

    /// Removes a leftover staging table, logging failures rather than masking the error that got us here.
    async fn drop_staging(&self) {
        let sql = format!("drop table if exists {}", self.staging);
        if let Err(error) = self.client.batch_execute(&sql).await {
            warn!(target: "postgres::destination", "failed to drop staging table {}: {error}", self.staging);
        }
    }
}

/// Names the staging table for `name`, refusing one Postgres would truncate into its target.
fn staging_name(name: &str) -> TransferredResult<String> {
    let staging = format!("{name}{STAGING_SUFFIX}");
    if staging.len() > MAX_IDENTIFIER_BYTES {
        return Err(TransferredError::in_destination(format!(
            "staging table name `{staging}` exceeds the \
             {MAX_IDENTIFIER_BYTES}-byte Postgres identifier limit"
        )));
    }

    Ok(staging)
}

/// Joins identifier parts into one quoted, dotted table reference.
fn qualify(schema: &[String], name: &str) -> String {
    schema
        .iter()
        .map(String::as_str)
        .chain([name])
        .map(escape_identifier)
        .collect::<Vec<_>>()
        .join(".")
}
