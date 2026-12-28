use std::collections::{BTreeSet, HashSet};

use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, TransactionTrait};

use crate::{error::AppResult, kubo::KuboClient};

mod events;
mod holders;
pub(crate) use events::{
    confirm_repin, legacy_input_cid, reacquire, release_from, release_import,
    release_zip_execution, zip_output_bucket,
};
#[cfg(test)]
mod tests;

const PAGE: usize = 64;
const RETAINED_DELAY: i64 = 300;
const MAX_RETRIES: i32 = 8;

#[derive(Default, Debug)]
pub(crate) struct BatchOutcome {
    pub attempted: usize,
    pub acknowledged: usize,
    pub unknown: usize,
}

pub(crate) async fn enqueue(db: &impl ConnectionTrait, bucket: &str, cid: &str) -> AppResult<()> {
    release_from(
        db,
        "SELECT CAST($1 AS TEXT) AS bucket, CAST($2 AS TEXT) AS cid",
        vec![bucket.into(), cid.into()],
    )
    .await
}

pub(crate) async fn any_enabled(db: &DatabaseConnection) -> AppResult<bool> {
    exists(db, "SELECT 1 FROM hot_unpin_buckets LIMIT 1").await
}

pub(crate) async fn has_unknown(db: &DatabaseConnection) -> AppResult<bool> {
    exists(db, "SELECT 1 FROM hot_unpin_receipts LIMIT 1").await
}

pub(crate) async fn may_be_running(db: &DatabaseConnection) -> AppResult<bool> {
    exists(
        db,
        "SELECT 1 FROM hot_unpin_receipts WHERE state='dispatched' LIMIT 1",
    )
    .await
}

async fn exists(db: &DatabaseConnection, sql: &str) -> AppResult<bool> {
    Ok(db
        .query_one(Statement::from_string(db.get_database_backend(), sql))
        .await?
        .is_some())
}

const DUE: &str = "FROM hot_unpin_candidates c LEFT JOIN hot_unpin_receipts r ON r.cid=c.cid WHERE c.available_at <= $1 AND (r.cid IS NULL OR r.state='retry')";

pub(crate) async fn has_due(db: &DatabaseConnection) -> AppResult<bool> {
    Ok(db
        .query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            format!("SELECT 1 {DUE} LIMIT 1"),
            [chrono::Utc::now().timestamp().into()],
        ))
        .await?
        .is_some())
}

fn aliases(value: &str) -> BTreeSet<String> {
    let mut spellings = BTreeSet::from([value.to_owned()]);
    if let Ok(cid) = value.parse::<cid::Cid>() {
        spellings.insert(cid::Cid::new_v1(cid.codec(), *cid.hash()).to_string());
        if cid.codec() == 0x70
            && let Ok(v0) = cid::Cid::new_v0(*cid.hash())
        {
            spellings.insert(v0.to_string());
        }
    }
    spellings
}

fn cid_set(backend: DatabaseBackend) -> &'static str {
    if backend == DatabaseBackend::Postgres {
        "SELECT value FROM jsonb_array_elements_text($1::text::jsonb)"
    } else {
        "SELECT value FROM json_each($1)"
    }
}

async fn batch_sql(db: &impl ConnectionTrait, sql: &str, cids: &[String]) -> AppResult<()> {
    if !cids.is_empty() {
        db.execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            sql.replace("@CIDS@", cid_set(db.get_database_backend())),
            [serde_json::to_string(cids).expect("CID array").into()],
        ))
        .await?;
    }
    Ok(())
}

/// Only the repository maintenance executor calls this while all gateway writers are parked.
/// A dispatched marker is committed before the RPC, so losing the response cannot permit GC.
pub(crate) async fn run_page(
    db: &DatabaseConnection,
    kubo: &KuboClient,
) -> AppResult<BatchOutcome> {
    let now = chrono::Utc::now().timestamp();
    let rows = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            format!("SELECT c.cid,r.state {DUE} ORDER BY c.available_at,c.cid LIMIT {PAGE}"),
            [now.into()],
        ))
        .await?;
    let mut page: Vec<(String, bool)> = rows
        .iter()
        .map(|row| {
            Ok::<_, sea_orm::DbErr>((
                row.try_get("", "cid")?,
                row.try_get::<Option<String>>("", "state")?.is_some(),
            ))
        })
        .collect::<Result<_, _>>()?;
    let mut seen = HashSet::new();
    page.retain(|(cid, _)| seen.insert(cid.clone()));
    // Kubo stops at the first failed arg without describing the successful prefix.
    // Retry an ambiguous member alone: only then does ErrNotPinned identify a CID.
    if let Some((_, first_retry)) = page.first() {
        if *first_retry {
            page.truncate(1);
        } else {
            page.retain(|(_, retry)| !retry);
        }
    }
    if page.is_empty() {
        return Ok(BatchOutcome::default());
    }
    let spellings: Vec<_> = page
        .iter()
        .flat_map(|(cid, _)| aliases(cid))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let held = holders::held(db, &spellings).await?;
    let mut retained = Vec::new();
    let mut restore = Vec::new();
    let mut remove = Vec::new();
    let mut invalid = Vec::new();
    for (cid, retry) in page {
        if cid.parse::<cid::Cid>().is_err() {
            invalid.push(cid);
        } else if aliases(&cid).iter().any(|alias| held.contains(alias)) {
            if retry {
                restore.push(cid.clone());
            }
            retained.push(cid);
        } else {
            remove.push(cid);
        }
    }
    let tx = db.begin().await?;
    batch_sql(
        &tx,
        &format!(
            "UPDATE hot_unpin_candidates SET available_at={} WHERE cid IN (@CIDS@)",
            now + RETAINED_DELAY
        ),
        &retained,
    )
    .await?;
    batch_sql(
        &tx,
        "DELETE FROM hot_unpin_candidates WHERE cid IN (@CIDS@)",
        &invalid,
    )
    .await?;
    batch_sql(
        &tx,
        "UPDATE hot_unpin_receipts SET state='restoring' WHERE cid IN (@CIDS@)",
        &restore,
    )
    .await?;
    batch_sql(&tx,"UPDATE primary_pins SET state='pending', attempts=0,generation=generation+1,available_at=0 WHERE cid IN (@CIDS@)",&restore).await?;
    let remove = dispatch(&tx, &remove).await?;
    tx.commit().await?;
    if remove.is_empty() {
        return Ok(BatchOutcome::default());
    }
    let ack = crate::kubo::unpin_batch::remove(kubo, &remove).await?;
    settle(db, &remove, ack, now).await
}

async fn dispatch(tx: &impl ConnectionTrait, remove: &[String]) -> AppResult<Vec<String>> {
    if remove.is_empty() {
        return Ok(Vec::new());
    }
    let backend = tx.get_database_backend();
    // Opt-out cascades its authorized candidates. Recheck in the dispatch statement
    // because SQL administration does not use the S3 writer admission gate.
    let sql = format!(
        "INSERT INTO hot_unpin_receipts(cid,state) SELECT value,'dispatched' FROM ({}) AS wanted WHERE EXISTS (SELECT 1 FROM hot_unpin_candidates c WHERE c.cid=wanted.value) ON CONFLICT(cid) DO UPDATE SET state='dispatched', attempts=hot_unpin_receipts.attempts+1 RETURNING cid",
        cid_set(backend)
    );
    let rows = tx
        .query_all(Statement::from_sql_and_values(
            backend,
            sql,
            [serde_json::to_string(remove).expect("CID array").into()],
        ))
        .await?;
    let remove = rows
        .iter()
        .map(|row| row.try_get::<String>("", "cid"))
        .collect::<Result<Vec<_>, _>>()?;
    let all = remove
        .iter()
        .flat_map(|cid| aliases(cid))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    batch_sql(tx,"INSERT INTO primary_pins(cid,state) SELECT value,'released' FROM (@CIDS@) AS wanted WHERE TRUE ON CONFLICT(cid) DO UPDATE SET state='released', generation=primary_pins.generation+1,attempts=0,available_at=0",&all).await?;
    batch_sql(tx,"UPDATE physical_residencies SET verification_state='pending', verification_receipt=NULL,verified_at=NULL,node_identity=NULL,updated_at=CURRENT_TIMESTAMP WHERE tier='hot' AND cid IN (@CIDS@)",&all).await?;
    Ok(remove)
}

async fn settle(
    db: &DatabaseConnection,
    remove: &[String],
    ack: HashSet<String>,
    now: i64,
) -> AppResult<BatchOutcome> {
    let (done, unknown): (Vec<_>, Vec<_>) =
        remove.iter().cloned().partition(|cid| ack.contains(cid));
    let tx = db.begin().await?;
    batch_sql(
        &tx,
        "DELETE FROM hot_unpin_candidates WHERE cid IN (@CIDS@)",
        &done,
    )
    .await?;
    batch_sql(
        &tx,
        "DELETE FROM hot_unpin_receipts WHERE cid IN (@CIDS@)",
        &done,
    )
    .await?;
    batch_sql(&tx,&format!("UPDATE hot_unpin_receipts SET state=CASE WHEN attempts>={MAX_RETRIES} THEN 'failed' ELSE 'retry' END WHERE cid IN (@CIDS@)"),&unknown).await?;
    batch_sql(
        &tx,
        &format!(
            "UPDATE hot_unpin_candidates SET available_at={} WHERE cid IN (@CIDS@)",
            now + 5
        ),
        &unknown,
    )
    .await?;
    tx.commit().await?;
    Ok(BatchOutcome {
        attempted: remove.len(),
        acknowledged: done.len(),
        unknown: unknown.len(),
    })
}
