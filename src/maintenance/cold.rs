use std::time::Duration;

use http_body_util::BodyExt as _;
use sea_orm::{ConnectionTrait, DatabaseConnection, Statement};
use serde::Deserialize;

use crate::{
    error::{AppError, AppResult},
    kubo::{KuboClient, NdjsonBuffer, verification::bounded_control_json},
};

const PROTECTED: &str = "
SELECT
    EXISTS (SELECT 1 FROM multipart_uploads)
 OR EXISTS (SELECT 1 FROM primary_pins WHERE state NOT IN ('pinned','released'))
 OR EXISTS (SELECT 1 FROM import_jobs WHERE state IN ('queued', 'running'))
 OR EXISTS (
    SELECT 1 FROM zip_v2_executions e
    WHERE e.state IN ('pending', 'admitted')
      AND (e.input_art_cid IS NOT NULL
           OR EXISTS (SELECT 1 FROM zip_v2_manifest m WHERE m.batch_id=e.id AND m.cid IS NOT NULL)
           OR EXISTS (SELECT 1 FROM zip_v2_import_requests i WHERE i.batch_id=e.id AND i.job_state='pending'))
 )
 OR EXISTS (
    SELECT 1 FROM zip_batches b
    WHERE b.state='open' AND b.source='direct'
       AND EXISTS (SELECT 1 FROM standard_mutation_leases l
                   WHERE l.bucket=b.bucket AND l.key=b.archive_key AND l.mutation_id=b.id AND @LEASE_LIVE@)
      AND b.root_error_code IS DISTINCT FROM 'upload_aborted'
      AND (
           EXISTS (SELECT 1 FROM zip_manifest_entries m WHERE m.batch_id=b.id AND m.cid IS NOT NULL))
 )
 OR EXISTS (
    SELECT 1 FROM zip_batches b
    WHERE b.state='published' AND b.root_status IN ('pending', 'failed') AND b.manifest_prepared=TRUE
      AND (b.root_status='pending' OR (
        b.root_revision <= $1 AND b.root_error_code NOT IN (
          'path_conflict', 'invalid_manifest', 'disabled', 'empty', 'upload_aborted',
          'directory_block_too_large', 'directory_hash_collision', 'needs_attention'
        )
      ))
      AND EXISTS (SELECT 1 FROM zip_manifest_entries m WHERE m.batch_id=b.id AND m.cid IS NOT NULL)
 )
 OR EXISTS (
    SELECT 1 FROM zip_root_references r
    WHERE r.tier='hot' AND r.logical_released_at IS NULL AND r.verification_receipt IS NULL
      AND NOT EXISTS (SELECT 1 FROM zip_root_references p
          WHERE p.batch_id=r.batch_id AND p.tier=r.tier AND p.node_identity=r.node_identity
            AND p.cid=r.cid AND p.logical_released_at IS NULL AND p.verification_receipt IS NOT NULL)
 )
 OR EXISTS (
    SELECT 1 FROM zip_batches b
    WHERE b.root_cid IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM zip_root_references r
          WHERE r.batch_id=b.id AND r.cid=b.root_cid
            AND (r.verification_receipt IS NOT NULL OR r.logical_released_at IS NOT NULL))
 )
 AS protected";

// Historical synchronous publications can have no local verification receipt. Repair a
// bounded page through the normal pin worker, without keeping the repo closed across pins.
const QUEUE_UNCONFIRMED: &str = "
INSERT INTO primary_pins(cid)
    SELECT DISTINCT cid FROM (
        SELECT cid FROM version_residencies WHERE primary_tier='hot'
        UNION ALL
        SELECT cid FROM residency_references WHERE tier='hot'
        UNION ALL
        SELECT source_cid FROM lifecycle_transitions WHERE source_tier='hot' AND settlement_kind IS NULL
        UNION ALL
        SELECT COALESCE(p.source_cid,p.cid) FROM pin_resources p JOIN pin_refs r
          ON r.provider=p.provider AND r.cid=p.cid WHERE r.expires_at>$1
        UNION ALL
        SELECT o.cid FROM objects o JOIN pin_refs r ON r.owner_object_id=o.id WHERE r.expires_at>$1
        UNION ALL
        SELECT o.cid FROM objects o
        LEFT JOIN object_versions v ON v.bucket=o.bucket AND v.key=o.key AND v.object_id=o.id
        LEFT JOIN version_residencies r ON r.version_row_id=v.id
        WHERE r.version_row_id IS NULL AND (v.id IS NOT NULL OR o.is_latest=TRUE)
    ) AS live
    WHERE NOT EXISTS (SELECT 1 FROM physical_residencies p
                      WHERE p.tier='hot' AND p.cid=live.cid AND p.verification_state='verified')
      AND NOT EXISTS (SELECT 1 FROM primary_pins q WHERE q.cid=live.cid AND q.state<>'released')
    LIMIT 64 ON CONFLICT(cid) DO UPDATE SET state='pending', attempts=0, available_at=0 WHERE primary_pins.state='released'";

pub(super) async fn queue_unconfirmed(db: &DatabaseConnection) -> AppResult<bool> {
    let now = crate::store::database_clock::database_now(db)
        .await?
        .timestamp_micros();
    Ok(db
        .execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            QUEUE_UNCONFIRMED,
            [now.into()],
        ))
        .await?
        .rows_affected()
        != 0)
}

pub(super) async fn protected(db: &DatabaseConnection) -> AppResult<bool> {
    let lease_live = match db.get_database_backend() {
        sea_orm::DatabaseBackend::Sqlite => "julianday(l.lease_until)>julianday('now')",
        sea_orm::DatabaseBackend::Postgres => "l.lease_until>clock_timestamp()",
        _ => {
            return Err(AppError::Internal(
                "unsupported maintenance database".into(),
            ));
        }
    };
    let row = db
        .query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            PROTECTED.replace("@LEASE_LIVE@", lease_live),
            [crate::store::zip::recovery::MAX_REVISIONS.into()],
        ))
        .await?
        .ok_or_else(|| AppError::Internal("GC protection query returned no result".into()))?;
    Ok(row.try_get("", "protected")?)
}

pub(super) async fn pressured(kubo: &KuboClient, percent: u8) -> AppResult<bool> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct RepoSize {
        repo_size: u64,
        storage_max: u64,
    }

    let stat: RepoSize = bounded_control_json(
        kubo.http().post(format!(
            "{}/api/v0/repo/stat?size-only=true",
            kubo.base_url()
        )),
        "repo size",
    )
    .await?;
    match stat.storage_max {
        0 => Err(AppError::kubo_rpc_detail(
            "Kubo repo storage maximum is zero",
        )),
        u64::MAX => Ok(false), // Kubo's sentinel for unlimited storage.
        max => Ok(u128::from(stat.repo_size) * 100 >= u128::from(max) * u128::from(percent)),
    }
}

pub(super) async fn collect(kubo: &KuboClient) -> AppResult<()> {
    #[derive(Deserialize)]
    struct Removed {
        #[serde(rename = "Key")]
        key: Link,
        #[serde(rename = "Error", default)]
        error: String,
    }
    #[derive(Deserialize)]
    struct Link {
        #[serde(rename = "/")]
        cid: String,
    }

    // A redirect or retry can dispatch a second destructive POST in one window.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(30))
        // A large mark phase can run quietly for minutes before the first removal.
        .build()?;
    let failed = || AppError::kubo_rpc_detail("Kubo repo GC did not complete successfully");
    let response = client
        .post(format!(
            "{}/api/v0/repo/gc?stream-errors=true",
            kubo.base_url()
        ))
        .header(reqwest::header::TE, "trailers")
        .send()
        .await
        .map_err(|_| failed())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(AppError::kubo_rpc_status(response.status()));
    }
    let headers = response.headers();
    if headers.contains_key("x-stream-error") {
        return Err(failed());
    }
    if matches!(
        response.version(),
        http::Version::HTTP_10 | http::Version::HTTP_11
    ) && !headers.contains_key(http::header::CONTENT_LENGTH)
        && !headers
            .get(http::header::TRANSFER_ENCODING)
            .is_some_and(|encoding| encoding.as_bytes().eq_ignore_ascii_case(b"chunked"))
    {
        // A close-delimited HTTP/1 body cannot distinguish EOF from a lost stream.
        return Err(failed());
    }

    let mut body: reqwest::Body = response.into();
    let mut records = NdjsonBuffer::new();
    let mut terminated = true;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| failed())?;
        match frame.into_data() {
            Ok(data) => {
                if let Some(last) = data.last() {
                    terminated = *last == b'\n';
                }
                records.push(data)?;
                while let Some(record) = records.next_record()? {
                    let result: Removed = serde_json::from_slice(&record).map_err(|_| failed())?;
                    if !result.error.is_empty() || result.key.cid.is_empty() {
                        return Err(failed());
                    }
                }
            }
            Err(frame) => {
                if frame
                    .into_trailers()
                    .is_ok_and(|t| t.contains_key("x-stream-error"))
                {
                    return Err(failed());
                }
            }
        }
    }
    // Kubo emits each result with a newline. No removed blocks is an empty body.
    if !terminated {
        return Err(failed());
    }
    Ok(())
}
