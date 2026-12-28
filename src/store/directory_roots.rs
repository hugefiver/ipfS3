use sea_orm::{ConnectionTrait, DatabaseConnection, Statement, TransactionTrait};

use crate::{
    error::{AppError, AppResult},
    store::{hot_unpin, import::ownership::lock_bucket_for_ownership, manifest::File},
};

pub(crate) mod details;

pub(crate) async fn load(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    version: &str,
) -> AppResult<(String, Option<Vec<File>>)> {
    let sql = if details::installed(db).await? {
        "SELECT r.cid, d.manifest FROM directory_roots r LEFT JOIN directory_snapshot_details d
         ON (r.bucket,r.prefix,r.version,r.cid)=(d.bucket,d.prefix,d.version,d.cid)
         WHERE r.bucket=$1 AND r.prefix=$2 AND r.version=$3"
    } else {
        "SELECT cid, CAST(NULL AS TEXT) AS manifest FROM directory_roots
         WHERE bucket=$1 AND prefix=$2 AND version=$3"
    };
    let row = db
        .query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            sql,
            [bucket.into(), prefix.into(), version.into()],
        ))
        .await?
        .ok_or_else(|| AppError::NoSuchKey(prefix.into()))?;
    let files = row
        .try_get::<Option<String>>("", "manifest")?
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| AppError::Database(e.to_string()))?;
    Ok((row.try_get("", "cid")?, files))
}

/// Reserve the latest slot before reading its manifest. A later save or release
/// invalidates this ticket even if it publishes the same CID (or no CID at all).
pub(crate) async fn reserve_latest(
    db: &DatabaseConnection,
    bucket: &str,
    prefix: &str,
) -> AppResult<String> {
    let token = uuid::Uuid::new_v4().to_string();
    claim_slot(db, bucket, prefix, &token).await?;
    Ok(token)
}

async fn claim_slot(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    token: &str,
) -> AppResult<()> {
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO directory_root_updates(bucket,prefix,token) VALUES ($1,$2,$3)
         ON CONFLICT(bucket,prefix) DO UPDATE SET token=excluded.token",
        [bucket.into(), prefix.into(), token.into()],
    ))
    .await?;
    Ok(())
}

pub(crate) async fn finish_ticket(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    token: &str,
) -> AppResult<bool> {
    let result = db
        .execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            "DELETE FROM directory_root_updates WHERE bucket=$1 AND prefix=$2 AND token=$3",
            [bucket.into(), prefix.into(), token.into()],
        ))
        .await?;
    Ok(result.rows_affected() != 0)
}

pub(crate) async fn publish(
    db: &DatabaseConnection,
    bucket: &str,
    prefix: &str,
    token: Option<&str>,
    cid: &str,
) -> AppResult<bool> {
    publish_root(db, bucket, prefix, token, cid, None).await
}

async fn publish_root(
    db: &DatabaseConnection,
    bucket: &str,
    prefix: &str,
    token: Option<&str>,
    cid: &str,
    snapshot: Option<details::Capture<'_>>,
) -> AppResult<bool> {
    let tx = db.begin().await?;
    lock_bucket_for_ownership(&tx, bucket).await?;
    if let Some(snapshot) = &snapshot {
        // Installing the FK can lock directory_roots; serialize before inserting into it.
        details::prepare_write(&tx, bucket, snapshot.incarnation).await?;
    }
    if let Some(token) = token
        && !finish_ticket(&tx, bucket, prefix, token).await?
    {
        tx.rollback().await?;
        return Ok(false);
    }
    super::primary_pins::confirm(&tx, cid).await?;
    let version = if token.is_some() { "latest" } else { cid };
    hot_unpin::release_from(
        &tx,
        "SELECT bucket,cid FROM directory_roots WHERE bucket=$1 AND prefix=$2 AND version=$3 AND cid<>$4",
        vec![bucket.into(), prefix.into(), version.into(), cid.into()],
    )
    .await?;
    tx.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO directory_roots(bucket,prefix,version,cid) VALUES ($1,$2,$3,$4)
         ON CONFLICT(bucket,prefix,version) DO UPDATE SET cid=excluded.cid
         WHERE directory_roots.cid <> excluded.cid",
        [bucket.into(), prefix.into(), version.into(), cid.into()],
    ))
    .await?;
    if let Some(snapshot) = snapshot {
        details::capture(&tx, bucket, prefix, cid, snapshot).await?;
    }
    hot_unpin::confirm_repin(&tx, cid).await?;
    // A later release queues the CID again. Leave unresolved removes visible to maintenance.
    tx.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "DELETE FROM hot_unpin_candidates WHERE bucket=$1 AND cid=$2 AND NOT EXISTS
         (SELECT 1 FROM hot_unpin_receipts r WHERE r.cid=hot_unpin_candidates.cid)",
        [bucket.into(), cid.into()],
    ))
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub(crate) async fn release(
    db: &DatabaseConnection,
    bucket: &str,
    prefix: &str,
    version: &str,
) -> AppResult<()> {
    let tx = db.begin().await?;
    lock_bucket_for_ownership(&tx, bucket).await?;
    if version == "latest" {
        // Also lock an empty slot: a concurrent reservation must not slip between
        // canceling the previous ticket and deleting the published latest row.
        claim_slot(&tx, bucket, prefix, "release").await?;
        finish_ticket(&tx, bucket, prefix, "release").await?;
    }
    hot_unpin::release_from(
        &tx,
        "SELECT bucket,cid FROM directory_roots WHERE bucket=$1 AND prefix=$2 AND version=$3",
        vec![bucket.into(), prefix.into(), version.into()],
    )
    .await?;
    tx.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "DELETE FROM directory_roots WHERE bucket=$1 AND prefix=$2 AND version=$3",
        [bucket.into(), prefix.into(), version.into()],
    ))
    .await?;
    tx.commit().await?;
    Ok(())
}
