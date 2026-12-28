use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};

use super::{AbortExactIncompleteUploadResult, abort_exact_incomplete_upload_in_transaction};
use crate::{
    error::{AppError, AppResult},
    lifecycle::model::MultipartUploadTargetIdentity,
    store::{database_clock::database_now, hot_unpin, import::ownership, zip::ROOT_UPLOAD_ABORTED},
};

/// Only explicit and lifecycle Abort cancel work. Complete also deletes the upload,
/// using the plain exact-delete primitive. The caller holds the bucket lock.
pub(crate) async fn cancel_exact_incomplete_upload_in_transaction(
    tx: &impl ConnectionTrait,
    target: &MultipartUploadTargetIdentity,
) -> AppResult<AbortExactIncompleteUploadResult> {
    let backend = tx.get_database_backend();
    let output = hot_unpin::zip_output_bucket(backend);
    // Deleting the upload clears active_upload_id via the FK.
    let intake = tx
        .query_one(Statement::from_sql_and_values(
            backend,
            format!(
                "SELECT i.owner,i.token,{output} AS output_bucket FROM zip_v2_mpu_intakes i
             JOIN zip_v2_executions b ON b.id=i.execution_id AND b.source='mpu' AND b.owner=i.owner
               AND b.token=i.token AND b.bucket=i.bucket AND b.source_key=i.archive_key
             WHERE i.active_upload_id=$1 AND i.execution_id=i.original_upload_id
               AND i.bucket=$2 AND i.archive_key=$3 AND b.state IN ('pending','admitted','fenced')"
            ),
            [
                target.upload_id.as_str().into(),
                target.bucket.as_str().into(),
                target.key.as_str().into(),
            ],
        ))
        .await?;
    let result = abort_exact_incomplete_upload_in_transaction(tx, target).await?;
    let (AbortExactIncompleteUploadResult::Applied, Some(intake)) = (result, intake) else {
        return Ok(result);
    };
    let now = database_now(tx).await?;
    let id = target.upload_id.as_str();
    let fenced = tx
        .execute(Statement::from_sql_and_values(
            backend,
            "UPDATE zip_batches SET v2_state='fenced',v2_terminal_result='fenced',v2_updated_at=$1
         WHERE id=$2 AND v2_state IN ('pending','admitted')",
            [now.into(), id.into()],
        ))
        .await?;
    if fenced.rows_affected() == 1 {
        hot_unpin::release_zip_execution(tx, id, true).await?;
    }

    // Root workers also take the batch row lock independently of the bucket.
    let lock = if backend == DatabaseBackend::Postgres {
        "FOR UPDATE"
    } else {
        ""
    };
    let owner: String = intake.try_get("", "owner")?;
    let token: String = intake.try_get("", "token")?;
    let output_bucket: String = intake.try_get("", "output_bucket")?;
    let mirror = tx
        .query_one(Statement::from_sql_and_values(
            backend,
            format!(
                "SELECT input_identity,root_cid FROM zip_batches
         WHERE id=$1 AND root_attached AND state='open' AND source='mpu' AND fingerprint='pending'
           AND bucket=$2 AND archive_key=$3 AND owner=$4 AND token=$5 {lock}"
            ),
            [
                id.into(),
                target.bucket.as_str().into(),
                target.key.as_str().into(),
                owner.into(),
                token.into(),
            ],
        ))
        .await?;
    if let Some(mirror) = mirror {
        tx.execute(Statement::from_sql_and_values(
            backend,
            "UPDATE zip_batches SET root_status='failed',root_error_code=$1,root_cid=NULL,updated_at=$2
             WHERE id=$3",
            [ROOT_UPLOAD_ABORTED.into(), now.into(), id.into()],
        ))
        .await?;
        if let Some(cid) = mirror.try_get::<Option<String>>("", "root_cid")? {
            hot_unpin::enqueue(tx, &output_bucket, &cid).await?;
        }
        let identity: String = mirror.try_get("", "input_identity")?;
        if identity != "pending" {
            let generation = identity
                .strip_prefix("zip-v2-source-gen:")
                .and_then(|v| v.parse().ok())
                .filter(|n| *n > 0)
                .ok_or(AppError::StaleContentMutation)?;
            let source = ownership::StandardMutationGuard {
                bucket: target.bucket.clone(),
                key: target.key.clone(),
                mutation_id: format!("zip-v2-source:{id}"),
                expected_generation: generation,
                mutation_prefix: None,
            };
            ownership::release_standard_mutation_in_transaction(tx, &source, now).await?;
        }
    }

    // A later owner may already have taken individual outputs. Match the recorded
    // token and generation on both tables, including leases that have expired.
    tx.execute(Statement::from_sql_and_values(backend,
        "UPDATE import_destinations SET mutation_id=NULL,mutation_prefix=NULL,updated_at=$1
         WHERE bucket=$2 AND owner_job_id IS NULL AND (key,mutation_id,generation) IN
           (SELECT object_key,mutation_id,expected_generation FROM zip_v2_targets WHERE batch_id=$3)",
        [now.into(), output_bucket.as_str().into(), id.into()],
    )).await?;
    tx.execute(Statement::from_sql_and_values(backend,
        "DELETE FROM standard_mutation_leases WHERE bucket=$1 AND (key,mutation_id,generation) IN
           (SELECT object_key,mutation_id,expected_generation FROM zip_v2_targets WHERE batch_id=$2)",
        [output_bucket.into(), id.into()],
    )).await?;
    Ok(result)
}
