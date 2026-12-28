use sea_orm::{ConnectionTrait, DatabaseBackend, Statement, Value};

use crate::error::AppResult;

/// `released` selects (bucket, cid) from the holders lost by this mutation.
/// A later release wakes a deferred candidate, but cannot resolve an uncertain RPC.
pub(crate) async fn release_from(
    tx: &impl ConnectionTrait,
    released: &str,
    values: Vec<Value>,
) -> AppResult<()> {
    tx.execute(Statement::from_sql_and_values(
        tx.get_database_backend(),
        format!(
            "INSERT INTO hot_unpin_candidates(bucket,cid)
            SELECT DISTINCT b.bucket,lost.cid FROM ({released}) lost
            JOIN hot_unpin_buckets b ON b.bucket=lost.bucket WHERE lost.cid<>''
            ORDER BY b.bucket,lost.cid ON CONFLICT(bucket,cid) DO UPDATE SET available_at=0
            WHERE hot_unpin_candidates.available_at<>0 AND NOT EXISTS
            (SELECT 1 FROM hot_unpin_receipts r WHERE r.cid=excluded.cid)"
        ),
        values,
    ))
    .await?;
    Ok(())
}

pub(crate) async fn reacquire(tx: &impl ConnectionTrait, cids: &[&str]) -> AppResult<()> {
    let backend = tx.get_database_backend();
    let (source, value): (&str, Value) = match cids {
        [] => return Ok(()),
        [cid] => ("$1", (*cid).into()),
        many => (
            super::cid_set(backend),
            serde_json::to_string(many)
                .expect("CID strings serialize")
                .into(),
        ),
    };
    tx.execute(Statement::from_sql_and_values(backend, format!(
        "UPDATE primary_pins SET state='pending', attempts=0, available_at=0, generation=generation+1
         WHERE cid IN ({source}) AND state IN ('released','failed')"), [value])).await?;
    Ok(())
}

/// Output ownership for staged ZIP entries; legacy captures use the archive bucket.
pub(crate) fn zip_output_bucket(backend: DatabaseBackend) -> &'static str {
    if backend == DatabaseBackend::Postgres {
        "COALESCE(CASE WHEN pg_input_is_valid(b.captured_options,'jsonb') THEN
          COALESCE(b.captured_options::jsonb #>> '{zip_intent,destination,bucket}',
                   b.captured_options::jsonb #>> '{destination,bucket}') END,b.bucket)"
    } else {
        "COALESCE(CASE WHEN json_valid(b.captured_options) THEN
          COALESCE(json_extract(b.captured_options,'$.zip_intent.destination.bucket'),
                   json_extract(b.captured_options,'$.destination.bucket')) END,b.bucket)"
    }
}

pub(crate) async fn release_zip_execution(
    tx: &impl ConnectionTrait,
    id: &str,
    fenced: bool,
) -> AppResult<()> {
    let output = zip_output_bucket(tx.get_database_backend());
    release_from(tx, &format!(
        "SELECT b.bucket,b.input_art_cid AS cid FROM zip_batches b WHERE b.execution_id=$1
         UNION ALL SELECT {output},m.cid FROM zip_batches b JOIN zip_manifest_entries m ON m.execution_id=b.execution_id
         WHERE b.execution_id=$1 AND ($2 OR m.version_row_id IS NULL)"),
        vec![id.into(), fenced.into()]).await
}

pub(crate) fn legacy_input_cid(backend: DatabaseBackend) -> &'static str {
    if backend == DatabaseBackend::Postgres {
        "COALESCE(CASE WHEN pg_input_is_valid(b.legacy_input_proof_json,'jsonb') THEN b.legacy_input_proof_json::jsonb ->> 'cid' END,
         CASE WHEN pg_input_is_valid(b.captured_options,'jsonb') THEN b.captured_options::jsonb #>> '{legacy_input_metadata,cid}' END)"
    } else {
        "COALESCE(CASE WHEN json_valid(b.legacy_input_proof_json) THEN json_extract(b.legacy_input_proof_json,'$.cid') END,
         CASE WHEN json_valid(b.captured_options) THEN json_extract(b.captured_options,'$.legacy_input_metadata.cid') END)"
    }
}

pub(crate) async fn release_import(tx: &impl ConnectionTrait, id: &str) -> AppResult<()> {
    let input = legacy_input_cid(tx.get_database_backend());
    let output = zip_output_bucket(tx.get_database_backend());
    release_from(tx, &format!(
        "WITH staged AS (SELECT j.bucket,b.id,{input} AS input_cid,{output} AS output_bucket FROM import_jobs j
         JOIN zip_batches b ON b.id=j.id AND b.bucket=j.bucket AND b.archive_key=j.key
         WHERE j.id=$1 AND b.execution_id IS NULL AND b.token=b.id AND b.source='import' AND b.state='open')
         SELECT bucket,final_cid AS cid FROM import_jobs WHERE id=$1
         UNION ALL SELECT bucket,input_cid FROM staged
         UNION ALL SELECT s.output_bucket,m.cid FROM staged s JOIN zip_manifest_entries m ON m.batch_id=s.id"),
        vec![id.into()]).await
}

/// A confirmed pin settles a retry or restoration, never a possibly-running remove.
pub(crate) async fn confirm_repin(tx: &impl ConnectionTrait, cid: &str) -> AppResult<()> {
    tx.execute(Statement::from_sql_and_values(
        tx.get_database_backend(),
        "DELETE FROM hot_unpin_receipts WHERE cid=$1 AND state IN ('restoring','retry','failed')",
        [cid.into()],
    ))
    .await?;
    Ok(())
}
