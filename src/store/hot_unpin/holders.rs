use std::collections::HashSet;

use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement};

use crate::{
    error::{AppError, AppResult},
    store::zip::recovery::MAX_REVISIONS,
};

#[cfg(test)]
#[path = "holders_tests.rs"]
mod tests;

pub(super) async fn held(
    db: &DatabaseConnection,
    spellings: &[String],
) -> AppResult<HashSet<String>> {
    if spellings.is_empty() {
        return Ok(HashSet::new());
    }
    let backend = db.get_database_backend();
    let (wanted, now_micros, live_lease, cid_descriptor, legacy_input_cid, root_enabled) =
        match backend {
            DatabaseBackend::Sqlite => (
                "SELECT DISTINCT value FROM json_each(?1)",
                "(unixepoch('now','subsec') * 1000000)",
                "julianday(l.lease_until)>julianday('now')",
                "json_array('cid', w.cid)",
                "COALESCE(CASE WHEN json_valid(b.legacy_input_proof_json) THEN json_extract(b.legacy_input_proof_json,'$.cid') END,
                    CASE WHEN json_valid(b.captured_options) THEN json_extract(b.captured_options,'$.legacy_input_metadata.cid') END)",
                "CASE WHEN json_valid(b.captured_options) THEN
                    (json_extract(b.captured_options,'$.root_enabled')=1
                      AND (json_type(b.captured_options,'$.publish_extracted') IS NULL OR json_extract(b.captured_options,'$.publish_extracted')=1))
                    OR json_extract(b.captured_options,'$.root_capture.configured')=1
                    OR json_extract(b.captured_options,'$.root_capture.tagged')=1
                    OR (json_extract(b.captured_options,'$.options.root_enabled')=1 AND json_extract(b.captured_options,'$.options.publish_extracted')=1)
                 ELSE TRUE END",
            ),
            DatabaseBackend::Postgres => (
                "SELECT DISTINCT value FROM jsonb_array_elements_text($1::text::jsonb) AS input(value)",
                "(extract(epoch FROM statement_timestamp()) * 1000000)",
                "l.lease_until>clock_timestamp()",
                "('[\"cid\",' || to_json(w.cid)::text || ']')",
                "COALESCE(CASE WHEN pg_input_is_valid(b.legacy_input_proof_json, 'jsonb') THEN b.legacy_input_proof_json::jsonb ->> 'cid' END,
                    CASE WHEN pg_input_is_valid(b.captured_options, 'jsonb') THEN b.captured_options::jsonb #>> '{legacy_input_metadata,cid}' END)",
                "CASE WHEN pg_input_is_valid(b.captured_options, 'jsonb') THEN
                    (b.captured_options::jsonb ->> 'root_enabled' = 'true'
                      AND (b.captured_options::jsonb -> 'publish_extracted' IS NULL OR b.captured_options::jsonb -> 'publish_extracted' = 'true'::jsonb))
                    OR b.captured_options::jsonb #>> '{root_capture,configured}' = 'true'
                    OR b.captured_options::jsonb #>> '{root_capture,tagged}' = 'true'
                    OR (b.captured_options::jsonb #>> '{options,root_enabled}' = 'true' AND b.captured_options::jsonb #>> '{options,publish_extracted}' = 'true')
                 ELSE TRUE END",
            ),
            _ => return Err(AppError::Internal("hot unpin requires SQLite or PostgreSQL".into())),
        };

    // Candidate-first EXISTS probes stop at the first live holder and keep shared CIDs from
    // multiplying the result. One bound JSON array also avoids SQLite's bind-variable limit.
    let sql = format!(
        "WITH wanted(cid) AS ({wanted})
        SELECT w.cid FROM wanted w
        WHERE EXISTS (
            SELECT 1 FROM objects o WHERE o.cid=w.cid AND (
                (o.is_latest AND NOT EXISTS (SELECT 1 FROM object_versions v WHERE v.object_id=o.id))
                OR EXISTS (
                    SELECT 1 FROM object_versions v WHERE v.object_id=o.id AND NOT EXISTS (
                        SELECT 1 FROM version_residencies r JOIN physical_residencies p
                            ON p.tier=r.primary_tier AND p.cid=r.cid
                        WHERE r.version_row_id=v.id AND r.primary_tier='cold'
                            AND p.verification_state='verified'
                    )
                )
            )
        ) OR EXISTS (
            SELECT 1 FROM residency_references r WHERE r.tier='hot' AND r.cid=w.cid
        ) OR EXISTS (
            SELECT 1 FROM lifecycle_transitions t WHERE t.source_tier='hot' AND t.source_cid=w.cid
                AND t.settlement_kind IS NULL
        ) OR EXISTS (
            SELECT 1 FROM pin_refs r WHERE r.cid=w.cid AND r.expires_at>{now_micros}
        ) OR EXISTS (
            SELECT 1 FROM pin_resources p JOIN pin_refs r ON r.provider=p.provider AND r.cid=p.cid
            WHERE p.source_cid=w.cid AND r.expires_at>{now_micros}
        ) OR EXISTS (
            SELECT 1 FROM objects o JOIN pin_refs r ON r.owner_object_id=o.id
            WHERE o.cid=w.cid AND r.expires_at>{now_micros}
        ) OR EXISTS (
            SELECT 1 FROM multipart_parts p WHERE p.cid=w.cid
        ) OR EXISTS (
            SELECT 1 FROM import_job_requests r JOIN import_jobs j ON j.id=r.job_id
            WHERE r.source_value=w.cid AND j.source_type='cid' AND j.state IN ('queued','running')
        ) OR w.cid IN (
            SELECT {legacy_input_cid} FROM import_jobs j
                JOIN zip_batches b ON b.id=j.id AND b.bucket=j.bucket AND b.archive_key=j.key
                JOIN import_job_requests r ON r.job_id=j.id
            WHERE j.state IN ('queued','running') AND b.state='open' AND b.source='import'
                AND b.token=b.id AND NOT b.source_published AND r.decompress_prefix IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM zip_mpu_replays r JOIN zip_batches b ON b.id=r.batch_id
                JOIN multipart_uploads u ON u.upload_id=b.id AND u.bucket=b.bucket AND u.key=b.archive_key
            WHERE r.prepared_archive_cid=w.cid AND r.archive_cid IS NULL
                AND b.state='open' AND b.source='mpu' AND b.token=b.id AND b.input_identity=b.id
        ) OR EXISTS (
            SELECT 1 FROM zip_v2_import_requests r JOIN zip_v2_executions e ON e.id=r.batch_id
            WHERE r.source_descriptor={cid_descriptor} AND r.job_state='pending' AND e.source='import'
                AND e.state='pending' AND e.input_art_cid IS NULL
        ) OR EXISTS (
            SELECT 1 FROM zip_v2_executions e
            WHERE e.input_art_cid=w.cid AND e.state IN ('pending','admitted')
        ) OR EXISTS (
            SELECT 1 FROM zip_v2_manifest m JOIN zip_v2_executions e ON e.id=m.batch_id
            WHERE m.cid=w.cid AND e.state='admitted'
        ) OR EXISTS (
            SELECT 1 FROM zip_manifest_entries m JOIN zip_batches b ON b.id=m.batch_id
            WHERE m.cid=w.cid AND b.manifest_prepared AND (
                (b.state='open' AND m.version_row_id IS NULL AND NOT EXISTS (
                    SELECT 1 FROM zip_v2_executions e WHERE e.id=b.id
                ) AND (
                    (b.source='direct' AND EXISTS (
                        SELECT 1 FROM standard_mutation_leases l
                        WHERE l.bucket=b.bucket AND l.key=b.archive_key AND l.mutation_id=b.id AND {live_lease}
                    )) OR (b.source='mpu' AND EXISTS (
                        SELECT 1 FROM multipart_uploads u
                        WHERE u.upload_id=b.id AND u.bucket=b.bucket AND u.key=b.archive_key
                    )) OR (b.source='import' AND EXISTS (
                        SELECT 1 FROM import_jobs j WHERE j.id=b.id AND j.bucket=b.bucket AND j.key=b.archive_key
                            AND j.state IN ('queued','running')
                    ))
                )) OR (b.state='published' AND m.version_row_id IS NOT NULL
                    AND b.root_status='failed' AND b.root_revision<={MAX_REVISIONS} AND ({root_enabled})
                    AND b.root_error_code NOT IN ('path_conflict','invalid_manifest','disabled','empty',
                        'directory_block_too_large','directory_hash_collision','needs_attention'))
            )
        ) OR EXISTS (
            SELECT 1 FROM zip_root_references r
            WHERE r.cid=w.cid AND r.tier='hot' AND r.logical_released_at IS NULL
        ) OR EXISTS (
            SELECT 1 FROM directory_roots d WHERE d.cid=w.cid
        )"
    );
    let candidates = serde_json::to_string(spellings).expect("CID strings serialize");
    db.query_all(Statement::from_sql_and_values(
        backend,
        sql,
        [candidates.into()],
    ))
    .await?
    .into_iter()
    .map(|row| Ok(row.try_get("", "cid")?))
    .collect()
}
