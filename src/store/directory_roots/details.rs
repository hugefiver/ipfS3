use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, TransactionTrait};
use serde::Serialize;

use crate::{
    error::{AppError, AppResult, WRITE_PRECONDITION_FAILED},
    store::{import::ownership::lock_bucket_for_ownership, manifest::File},
};

pub(super) async fn installed(db: &impl ConnectionTrait) -> AppResult<bool> {
    let backend = db.get_database_backend();
    let sql = if backend == DatabaseBackend::Postgres {
        "SELECT 1 WHERE to_regclass('directory_snapshot_details') IS NOT NULL"
    } else {
        "SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='directory_snapshot_details'"
    };
    Ok(db
        .query_one(Statement::from_string(backend, sql))
        .await?
        .is_some())
}

pub(super) async fn prepare_write(
    db: &impl ConnectionTrait,
    bucket: &str,
    incarnation: &str,
) -> AppResult<()> {
    if db
        .query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT 1 FROM buckets WHERE name=$1 AND incarnation=$2",
            [bucket.into(), incarnation.into()],
        ))
        .await?
        .is_none()
    {
        return Err(AppError::StaleContentMutation);
    }
    if installed(db).await? {
        return Ok(());
    }
    // SQLite already holds write intent. PostgreSQL bucket locks don't cover other buckets.
    if db.get_database_backend() == DatabaseBackend::Postgres {
        db.execute_unprepared("SELECT pg_advisory_xact_lock(1229997651,1395879239)")
            .await?;
    }
    db.execute_unprepared(
        "CREATE TABLE IF NOT EXISTS directory_snapshot_details (
            bucket TEXT NOT NULL, prefix TEXT NOT NULL, version TEXT NOT NULL, cid TEXT NOT NULL,
            name TEXT, note TEXT, saved_at TEXT, manifest TEXT,
            PRIMARY KEY (bucket,prefix,version),
            FOREIGN KEY (bucket,prefix,version) REFERENCES directory_roots(bucket,prefix,version) ON DELETE CASCADE
        )",
    ).await?;
    Ok(())
}

pub(super) struct Capture<'a> {
    pub(super) incarnation: &'a str,
    name: Option<String>,
    note: Option<String>,
    manifest: String,
}

pub(crate) async fn save(
    db: &DatabaseConnection,
    (bucket, incarnation): (&str, &str),
    prefix: &str,
    cid: &str,
    name: Option<String>,
    note: Option<String>,
    files: &[File],
) -> AppResult<()> {
    let snapshot = Capture {
        incarnation,
        name,
        note,
        manifest: serde_json::to_string(files).map_err(|e| AppError::Internal(e.to_string()))?,
    };
    super::publish_root(db, bucket, prefix, None, cid, Some(snapshot)).await?;
    Ok(())
}

pub(super) async fn capture(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    cid: &str,
    snapshot: Capture<'_>,
) -> AppResult<()> {
    // An annotated legacy version has labels but no captured file attributes yet.
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO directory_snapshot_details(bucket,prefix,version,cid,name,note,saved_at,manifest)
         VALUES ($1,$2,$3,$3,$4,$5,$6,$7)
         ON CONFLICT(bucket,prefix,version) DO UPDATE SET
           manifest=excluded.manifest,saved_at=excluded.saved_at
         WHERE directory_snapshot_details.manifest IS NULL",
        [bucket.into(), prefix.into(), cid.into(), snapshot.name.into(), snapshot.note.into(),
         chrono::Utc::now().to_rfc3339().into(), snapshot.manifest.into()],
    )).await?;
    Ok(())
}

pub(crate) async fn annotate(
    db: &DatabaseConnection,
    (bucket, incarnation): (&str, &str),
    prefix: &str,
    version: &str,
    cid: &str,
    name: Option<String>,
    note: Option<String>,
) -> AppResult<()> {
    let tx = db.begin().await?;
    lock_bucket_for_ownership(&tx, bucket).await?;
    prepare_write(&tx, bucket, incarnation).await?;
    let result = tx.execute(Statement::from_sql_and_values(
        tx.get_database_backend(),
        "INSERT INTO directory_snapshot_details(bucket,prefix,version,cid,name,note)
         SELECT $1,$2,$3,$4,$5,$6 FROM directory_roots
         WHERE bucket=$1 AND prefix=$2 AND version=$3 AND cid=$4
         ON CONFLICT(bucket,prefix,version) DO UPDATE SET
           cid=excluded.cid,name=excluded.name,note=excluded.note,
           manifest=CASE WHEN directory_snapshot_details.cid=excluded.cid THEN directory_snapshot_details.manifest END,
           saved_at=CASE WHEN directory_snapshot_details.cid=excluded.cid THEN directory_snapshot_details.saved_at END",
        [bucket.into(), prefix.into(), version.into(), cid.into(), name.into(), note.into()],
    )).await?;
    if result.rows_affected() == 0 {
        return Err(AppError::InvalidArgument(WRITE_PRECONDITION_FAILED.into()));
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct Version {
    pub version: String,
    pub cid: String,
    name: Option<String>,
    note: Option<String>,
    saved_at: Option<String>,
}

pub(crate) async fn list(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    after: &str,
    limit: i64,
) -> AppResult<Vec<Version>> {
    let projection = if installed(db).await? {
        "SELECT r.version,r.cid,d.name,d.note,d.saved_at FROM directory_roots r
         LEFT JOIN directory_snapshot_details d ON (r.bucket,r.prefix,r.version,r.cid)=(d.bucket,d.prefix,d.version,d.cid)"
    } else {
        "SELECT r.version,r.cid,CAST(NULL AS TEXT) AS name,CAST(NULL AS TEXT) AS note,
         CAST(NULL AS TEXT) AS saved_at FROM directory_roots r"
    };
    let rows = db.query_all(Statement::from_sql_and_values(
        db.get_database_backend(),
        format!("{projection} WHERE r.bucket=$1 AND r.prefix=$2 AND r.version>$3 ORDER BY r.version LIMIT $4"),
        [bucket.into(), prefix.into(), after.into(), limit.into()],
    )).await?;
    rows.into_iter()
        .map(|row| {
            Ok(Version {
                version: row.try_get("", "version")?,
                cid: row.try_get("", "cid")?,
                name: row.try_get("", "name")?,
                note: row.try_get("", "note")?,
                saved_at: row.try_get("", "saved_at")?,
            })
        })
        .collect()
}
