//! Manual gateway benchmark. Run only this ignored test with `--exact --nocapture`.
use super::{SqlTrace, with_postgres_schema};
use crate::support::{
    decompress::KuboScript,
    pinning::{
        PinningHarness, PinningHarnessConfig, TEST_CID, start_pinning_harness_with_database,
    },
    sigv4::sigv4_request,
};
use futures_util::{StreamExt, stream};
use sea_orm::{ConnectionTrait, DatabaseConnection, Statement, TransactionTrait};
use std::time::{Duration, Instant};

const CONCURRENCY: usize = 8;
const WARMUP: usize = 32;
const REQUESTS: usize = 512;
const PAYLOAD: usize = 4096;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual SQLite single-bucket PUT benchmark"]
async fn signed_put() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("put.sqlite").display()
    );
    let mut options = sea_orm::ConnectOptions::new(url);
    options.max_connections(4);
    ipfs_s3_gateway::store::apply_sqlite_busy_timeout(&mut options);
    let mut db = sea_orm::Database::connect(options).await.unwrap();
    let trace = SqlTrace::default();
    trace.attach(&mut db);
    let pool = db.clone();
    measure(db, trace).await;
    pool.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual single-bucket PUT benchmark; requires an isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn signed_put_postgres() {
    with_postgres_schema(measure).await;
}

async fn measure(db: DatabaseConnection, trace: SqlTrace) {
    let backend = db.get_database_backend();
    let txn = db.begin().await.unwrap();
    txn.query_one(Statement::from_string(backend, "SELECT 1"))
        .await
        .unwrap();
    txn.commit().await.unwrap();
    eprintln!(
        "{backend:?} callback calibration (BEGIN; SELECT 1; COMMIT): {:?}",
        trace.drain()
    );

    let mut config = PinningHarnessConfig::request_one();
    config.pinata_script.clear();
    config.kubo_script =
        KuboScript::repeated_add(TEST_CID, WARMUP + 1 + REQUESTS, Default::default());
    let harness = start_pinning_harness_with_database(config, db).await;
    let client = reqwest::Client::new();
    let batch = |range: std::ops::Range<usize>| {
        stream::iter(range)
            .map(|id| put(&client, &harness, id))
            .buffer_unordered(CONCURRENCY)
            .collect::<Vec<_>>()
    };
    let warm = batch(0..WARMUP).await;
    let warm_fail = warm.iter().filter(|r| r.is_err()).count();
    trace.drain();

    // Concurrent callbacks interleave requests. One isolated warm PUT preserves exact SQL order.
    put(&client, &harness, WARMUP)
        .await
        .expect("isolated warm PUT");
    let probe = trace.drain();
    eprintln!("{backend:?} isolated_success_sql={}", probe.len());
    for (idx, sql) in probe.iter().enumerate() {
        eprintln!("  {:02} {sql}", idx + 1);
    }

    let start = Instant::now();
    let samples = batch(WARMUP + 1..WARMUP + 1 + REQUESTS).await;
    let elapsed = start.elapsed();
    let sql = trace.drain().len();
    let (mut latencies, mut errors) = (Vec::new(), Vec::new());
    for sample in samples {
        match sample {
            Ok(duration) => latencies.push(duration),
            Err(e) => errors.push(e),
        }
    }
    latencies.sort_unstable();
    let success = latencies.len();
    let p95 = if success == 0 {
        String::from("n/a")
    } else {
        format!(
            "{:.2}",
            latencies[(success * 95).div_ceil(100) - 1].as_secs_f64() * 1000.
        )
    };
    let per_success = if errors.is_empty() {
        format!("{:.2}", sql as f64 / success as f64)
    } else {
        String::from("n/a (mixed outcomes)")
    };
    eprintln!(
        "{backend:?} bytes={PAYLOAD} concurrency={CONCURRENCY} warmup={WARMUP} warmup_failures={warm_fail} requests={REQUESTS} success={success} failures={} elapsed_s={:.3} success_per_s={:.2} success_p95_ms={p95} cohort_sql={sql} sql_per_success={per_success}",
        errors.len(),
        elapsed.as_secs_f64(),
        success as f64 / elapsed.as_secs_f64()
    );
    if let Some(error) = errors.first() {
        eprintln!("first failure: {error}");
    }
    harness.shutdown().await;
}

async fn put(
    client: &reqwest::Client,
    harness: &PinningHarness,
    id: usize,
) -> Result<Duration, String> {
    let start = Instant::now();
    let response = sigv4_request(
        client,
        reqwest::Method::PUT,
        &harness.endpoint,
        &harness.bucket,
        &format!("put-{id:06}"),
        &[],
        vec![0x61; PAYLOAD],
        Default::default(),
        "test",
    )
    .send()
    .await
    .map_err(|e| e.to_string())?;
    let status = response.status();
    let body = response.bytes().await.map_err(|e| e.to_string())?;
    if status != http::StatusCode::OK {
        return Err(format!("{status}: {}", String::from_utf8_lossy(&body)));
    }
    Ok(start.elapsed())
}
