use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DatabaseBackend, FromQueryResult, Statement};

use crate::error::{AppError, AppResult};

#[derive(FromQueryResult)]
pub(crate) struct Upload {
    pub key: String,
    pub upload_id: String,
    pub created_at: DateTime<Utc>,
}

pub(crate) enum Cursor {
    Key(String),
    Group(String),
    Upload(Upload),
}

pub(crate) async fn marker(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    key: &str,
    id: &str,
) -> AppResult<Upload> {
    let invalid = || AppError::InvalidArgument("invalid multipart upload marker".into());
    if !key.starts_with(prefix) {
        return Err(invalid());
    }
    Upload::find_by_statement(Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT key, upload_id, created_at FROM multipart_uploads
         WHERE bucket = $1 AND key = $2 AND upload_id = $3",
        [bucket.into(), key.into(), id.into()],
    ))
    .one(db)
    .await?
    .ok_or_else(invalid)
}

pub(crate) async fn scan(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    cursor: Option<&Cursor>,
    limit: usize,
) -> AppResult<Vec<Upload>> {
    let backend = db.get_database_backend();
    // Keep the seek predicate and sort in the same byte order as S3 keys.
    let (key, time, id, marker_time) = if backend == DatabaseBackend::Postgres {
        (
            "key COLLATE \"C\"",
            "created_at",
            "upload_id COLLATE \"C\"",
            "$4",
        )
    } else {
        // SQLite stores both CURRENT_TIMESTAMP and RFC 3339 timestamps.
        ("key", "julianday(created_at)", "upload_id", "julianday($4)")
    };
    let mut sql = format!(
        "SELECT key, upload_id, created_at FROM multipart_uploads
         WHERE bucket = $1 AND substr({key}, 1, length($2)) = $2"
    );
    let mut params = vec![bucket.into(), prefix.into()];
    match cursor {
        None => {}
        Some(Cursor::Key(marker)) => {
            sql.push_str(&format!(" AND {key} > $3"));
            params.push(marker.into());
        }
        Some(Cursor::Group(group)) => {
            // Skip the entire contiguous group, even when it spans many batches.
            sql.push_str(&format!(" AND substr({key}, 1, length($3)) > $3"));
            params.push(group.into());
        }
        Some(Cursor::Upload(upload)) => {
            sql.push_str(&format!(
                " AND ({key}, {time}, {id}) > ($3, {marker_time}, $5)"
            ));
            params.push((&upload.key).into());
            params.push(upload.created_at.into());
            params.push((&upload.upload_id).into());
        }
    }
    sql.push_str(&format!(" ORDER BY {key}, {time}, {id} LIMIT {limit}"));
    Ok(
        Upload::find_by_statement(Statement::from_sql_and_values(backend, sql, params))
            .all(db)
            .await?,
    )
}
