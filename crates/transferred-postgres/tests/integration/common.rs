//! Throwaway Postgres container, seeded by `pg_seed.sql`, shared by the integration tests.

use std::error::Error as _;
use std::mem;
use std::process::Command;
use std::sync::Mutex;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, ContainerRequest, ImageExt as _};
use tokio::sync::OnceCell;
use transferred_core::{BoxedSource, TransferredError, TransferredResult};
use transferred_postgres::PostgresSource;

/// Ids of the containers this run started, for [`reap`] to remove.
static RUNNING: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Runs after `main` off the `atexit` chain — the teardown libtest lacks, since `static`s never drop.
#[dtor::dtor]
unsafe fn reap() {
    let ids = mem::take(&mut *RUNNING.lock().expect("reaper lock"));
    if ids.is_empty() {
        return;
    }

    // Shelling out, because Rust destroys the main thread's locals before atexit runs and tokio
    // cannot start without them.
    drop(
        Command::new("docker")
            .args(["rm", "--force", "--volumes"])
            .args(ids)
            .output(),
    );
}

/// Image every fixture runs: Postgres with `PostGIS`, published for arm64 as well as amd64.
const IMAGE: &str = "imresamu/postgis";
/// Postgres 18 with `PostGIS` 3.6.
const IMAGE_TAG: &str = "18-3.6";

/// Boots `request` on this suite's image and registers it for reaping.
pub(crate) async fn start_pg_container(
    request: impl Into<ContainerRequest<Postgres>>,
) -> ContainerAsync<Postgres> {
    let container = request
        .with_name(IMAGE)
        .with_tag(IMAGE_TAG)
        .start()
        .await
        .expect("start postgres");
    RUNNING
        .lock()
        .expect("reaper lock")
        .push(container.id().to_owned());

    container
}

/// DSN that reaches `container` from the host.
pub(crate) async fn dsn(container: &ContainerAsync<Postgres>) -> String {
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("map postgres port");

    format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres")
}

/// Postgres container, started once per test binary and seeded on first boot.
static POSTGRES: OnceCell<ContainerAsync<Postgres>> = OnceCell::const_new();

/// Starts this binary's seeded Postgres, once, and hands back its connection string.
pub(crate) async fn start_seeded_postgres() -> String {
    let container = POSTGRES
        .get_or_init(|| {
            start_pg_container(
                Postgres::default().with_init_sql(include_bytes!("../pg_seed.sql").to_vec()),
            )
        })
        .await;

    dsn(container).await
}

/// Connects to this binary's Postgres container, driving the connection in the background.
pub(crate) async fn client() -> tokio_postgres::Client {
    let dsn = start_seeded_postgres().await;

    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    drop(tokio::spawn(connection));
    client
}

/// Runs one statement against this binary's container.
pub(crate) async fn exec(sql: &str) {
    client().await.batch_execute(sql).await.expect("exec");
}

/// Whether `table` exists, optionally schema-qualified. `to_regclass` yields null instead of erroring.
pub(crate) async fn table_exists(table: &str) -> bool {
    let name: Option<String> = client()
        .await
        .query_one("select to_regclass($1)::text", &[&table])
        .await
        .expect("resolve table")
        .get(0);
    name.is_some()
}

/// Reads a whole table as one `RecordBatch`.
pub(crate) async fn read_table(table: &str) -> RecordBatch {
    let dsn = start_seeded_postgres().await;

    collect(Box::new(PostgresSource::new(dsn, table.to_owned()))).await
}

/// Drains every partition of `source` into one `RecordBatch`.
pub(crate) async fn collect(source: BoxedSource) -> RecordBatch {
    try_collect(source).await.expect("collect batches")
}

/// Drains every partition of `source` into one `RecordBatch`, handing back failures.
pub(crate) async fn try_collect(source: BoxedSource) -> TransferredResult<RecordBatch> {
    let partitions = source.stream_partitions().await?;

    // `flatten` keeps partitions sequential, so row order stays deterministic.
    let batches: Vec<RecordBatch> = stream::iter(partitions).flatten().try_collect().await?;

    let schema = batches.first().expect("at least one batch").schema();
    Ok(concat_batches(&schema, &batches)?)
}

/// Asserts `copy` holds `original` unchanged, and the run counted every row of it.
pub(crate) fn assert_copied(original: &RecordBatch, rows: u64, copy: &RecordBatch) {
    assert_eq!(usize::try_from(rows), Ok(original.num_rows()));
    assert_eq!(copy, original);
}

/// Text of the connector error underneath a `TransferredError`.
pub(crate) fn detail(error: &TransferredError) -> String {
    error.source().map_or_default(ToString::to_string)
}
