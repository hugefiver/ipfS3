use crate::error::{AppError, AppResult};
use chrono::Utc;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Alias, Expr, Order, Query, UnionType},
};
use serde_json::Value as JsonValue;

use super::entities::{object, object_version};

pub(crate) mod search;
pub(crate) mod tag_search;

pub(super) fn legacy_current() -> sea_orm::Condition {
    sea_orm::Condition::all()
        .add(Expr::cust("objects.is_latest = TRUE"))
        .add(Expr::cust(
            "NOT EXISTS (SELECT 1 FROM object_versions v \
             WHERE v.bucket = objects.bucket AND v.key = objects.key)",
        ))
}

fn current_content() -> sea_orm::Condition {
    sea_orm::Condition::any()
        .add(Expr::cust(
            "EXISTS (SELECT 1 FROM object_versions v \
             WHERE v.bucket = objects.bucket AND v.key = objects.key \
             AND v.is_latest = TRUE AND v.kind = 'object' AND v.object_id = objects.id)",
        ))
        .add(legacy_current())
}

pub(crate) async fn lock_legacy_current_id<C: ConnectionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
) -> AppResult<Option<String>> {
    let query = object::Entity::find()
        .select_only()
        .column(object::Column::Id)
        .filter(object::Column::Bucket.eq(bucket))
        .filter(object::Column::Key.eq(key))
        .filter(legacy_current());
    let query = if db.get_database_backend() == DatabaseBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    Ok(query.into_tuple().one(db).await?)
}

#[cfg(test)]
pub(crate) mod query_meter;

#[derive(Debug, Clone, PartialEq)]
pub struct LatestObjectRow {
    pub id: String,
    pub bucket: String,
    pub key: String,
    pub cid: String,
    pub size: i64,
    pub content_type: Option<String>,
    pub etag: String,
    pub metadata: Option<JsonValue>,
    pub encrypted: bool,
    pub key_wrap: Option<String>,
    pub sse_c_key_fingerprint: Option<String>,
    pub multipart: bool,
    pub created_at: chrono::DateTime<Utc>,
}

pub(crate) async fn write_latest_in_transaction<C: ConnectionTrait>(
    db: &C,
    row: LatestObjectRow,
) -> AppResult<Option<String>> {
    if object_version::Entity::find()
        .select_only()
        .column(object_version::Column::Id)
        .filter(object_version::Column::Bucket.eq(&row.bucket))
        .filter(object_version::Column::Key.eq(&row.key))
        .limit(1)
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some()
    {
        return Err(AppError::InvalidArgument(
            "legacy object write requires a key without versions".to_owned(),
        ));
    }
    let previous_query = object::Entity::find()
        .filter(object::Column::Bucket.eq(&row.bucket))
        .filter(object::Column::Key.eq(&row.key))
        .filter(legacy_current());
    let previous = if db.get_database_backend() == DatabaseBackend::Postgres {
        previous_query.lock_exclusive().one(db).await?
    } else {
        previous_query.one(db).await?
    };

    if let Some(previous) = &previous {
        let updated = object::Entity::update_many()
            .col_expr(object::Column::IsLatest, false.into())
            .filter(object::Column::Id.eq(&previous.id))
            .filter(legacy_current())
            .exec(db)
            .await?;
        if updated.rows_affected != 1 {
            return Err(AppError::Database(
                "latest legacy object changed during replacement".to_owned(),
            ));
        }
        super::hot_unpin::enqueue(db, &previous.bucket, &previous.cid).await?;
    }
    super::hot_unpin::reacquire(db, &[&row.cid]).await?;
    object::Entity::insert(object::ActiveModel {
        id: Set(row.id),
        bucket: Set(row.bucket),
        key: Set(row.key),
        cid: Set(row.cid),
        size: Set(row.size),
        content_type: Set(row.content_type),
        etag: Set(row.etag),
        metadata: Set(row.metadata),
        encrypted: Set(row.encrypted),
        key_wrap: Set(row.key_wrap),
        sse_c_key_fingerprint: Set(row.sse_c_key_fingerprint),
        multipart: Set(row.multipart),
        is_latest: Set(true),
        created_at: Set(row.created_at),
    })
    .exec(db)
    .await?;
    Ok(previous.map(|object| object.id))
}

/// Inserts one immutable object row without changing the current-object projection.
/// The caller owns the surrounding publication transaction and installs the
/// corresponding version/projection only after all lifecycle locks are held.
pub(crate) async fn insert_immutable_in_transaction<C: ConnectionTrait>(
    db: &C,
    row: LatestObjectRow,
) -> AppResult<object::Model> {
    let object = object::Model {
        id: row.id,
        bucket: row.bucket,
        key: row.key,
        cid: row.cid,
        size: row.size,
        content_type: row.content_type,
        etag: row.etag,
        metadata: row.metadata,
        encrypted: row.encrypted,
        key_wrap: row.key_wrap,
        sse_c_key_fingerprint: row.sse_c_key_fingerprint,
        multipart: row.multipart,
        is_latest: false,
        created_at: row.created_at,
    };
    object::Entity::insert(object::ActiveModel::from(object.clone()))
        .exec_without_returning(db)
        .await?;
    Ok(object)
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert<C: ConnectionTrait + TransactionTrait>(
    db: &C,
    id: &str,
    bucket: &str,
    key: &str,
    cid: &str,
    size: i64,
    content_type: Option<&str>,
    etag: &str,
    metadata: Option<JsonValue>,
    encrypted: bool,
    key_wrap: Option<&str>,
    sse_c_key_fingerprint: Option<&str>,
    multipart: bool,
) -> AppResult<()> {
    // Retry on unique-constraint violations caused by concurrent upserts on
    // the same (bucket, key). S3 semantics are last-writer-wins; the partial
    // unique index `idx_objects_latest` may cause one transaction to fail if
    // two concurrent writes race. A small retry window resolves this.
    let row = LatestObjectRow {
        id: id.to_owned(),
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        cid: cid.to_owned(),
        size,
        content_type: content_type.map(str::to_owned),
        etag: etag.to_owned(),
        metadata,
        encrypted,
        key_wrap: key_wrap.map(str::to_owned),
        sse_c_key_fingerprint: sse_c_key_fingerprint.map(str::to_owned),
        multipart,
        created_at: Utc::now(),
    };
    const MAX_RETRIES: usize = 3;
    for attempt in 0..=MAX_RETRIES {
        let result = db
            .transaction(|txn| {
                let row = row.clone();
                Box::pin(async move { write_latest_in_transaction(txn, row).await })
            })
            .await;

        match result {
            Ok(_) => return Ok(()),
            Err(sea_orm::TransactionError::Transaction(db_err)) => {
                let msg = db_err.to_string().to_lowercase();
                if (msg.contains("unique") || msg.contains("constraint")) && attempt < MAX_RETRIES {
                    // Retry — a concurrent upsert likely marked the old row
                    // non-latest between our UPDATE and INSERT.
                    continue;
                }
                return Err(db_err);
            }
            Err(sea_orm::TransactionError::Connection(db_err)) => {
                return Err(AppError::from(db_err));
            }
        }
    }
    unreachable!("retry loop exhausted without returning")
}

/// Atomically records the first verified SSE-C key fingerprint for a legacy
/// object, then reloads the immutable object row so concurrent claims observe
/// one database winner.
pub async fn claim_sse_c_key_fingerprint<C: ConnectionTrait>(
    db: &C,
    object_id: &str,
    candidate: &str,
) -> AppResult<object::Model> {
    object::Entity::update_many()
        .col_expr(
            object::Column::SseCKeyFingerprint,
            candidate.to_owned().into(),
        )
        .filter(object::Column::Id.eq(object_id))
        .filter(object::Column::Encrypted.eq(true))
        .filter(object::Column::KeyWrap.is_null())
        .filter(object::Column::SseCKeyFingerprint.is_null())
        .exec(db)
        .await?;

    object::Entity::find_by_id(object_id.to_owned())
        .one(db)
        .await?
        .ok_or_else(|| AppError::NoSuchKey(object_id.to_owned()))
}

pub async fn get_latest<C: ConnectionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
) -> AppResult<object::Model> {
    object::Entity::find()
        .filter(object::Column::Bucket.eq(bucket))
        .filter(object::Column::Key.eq(key))
        .filter(current_content())
        .one(db)
        .await?
        .ok_or_else(|| AppError::NoSuchKey(format!("{bucket}/{key}")))
}

pub async fn get_by_id<C: ConnectionTrait>(db: &C, object_id: &str) -> AppResult<object::Model> {
    object::Entity::find_by_id(object_id.to_owned())
        .one(db)
        .await?
        .ok_or_else(|| AppError::NoSuchKey(object_id.to_owned()))
}

pub(crate) async fn retire_legacy_current<C: ConnectionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
) -> AppResult<Option<String>> {
    let id = lock_legacy_current_id(db, bucket, key).await?;
    if let Some(id) = &id {
        // Removing the last version must not expose the former legacy object again.
        let cleared = db
            .query_one(sea_orm::Statement::from_sql_and_values(
                db.get_database_backend(),
                "UPDATE objects SET is_latest=FALSE WHERE id=$1 RETURNING cid",
                [id.as_str().into()],
            ))
            .await?
            .ok_or_else(|| AppError::Internal("locked legacy object disappeared".into()))?;
        super::hot_unpin::enqueue(db, bucket, &cleared.try_get::<String>("", "cid")?).await?;
    }
    Ok(id)
}

pub async fn delete_latest_if_present<C: ConnectionTrait + TransactionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
) -> AppResult<bool> {
    let tx = db.begin().await?;
    let removed = retire_legacy_current(&tx, bucket, key).await?.is_some();
    tx.commit().await?;
    Ok(removed)
}

pub async fn delete_latest<C: ConnectionTrait + TransactionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
) -> AppResult<()> {
    if !delete_latest_if_present(db, bucket, key).await? {
        return Err(AppError::NoSuchKey(format!("{bucket}/{key}")));
    }

    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, sea_orm::FromQueryResult)]
pub struct ListingObject {
    pub id: String,
    pub bucket: String,
    pub key: String,
    pub cid: String,
    pub size: i64,
    pub etag: String,
    pub created_at: chrono::DateTime<Utc>,
}

pub(super) fn key_prefix(backend: DatabaseBackend, prefix: &str) -> sea_orm::Condition {
    use sea_orm::{Condition, sea_query::Alias};

    if backend == DatabaseBackend::Postgres {
        return Condition::all().add(Expr::cust_with_values("\"key\" ^@ $1", [prefix]));
    }
    // SQLite's default LIKE folds ASCII case. The indexed BINARY key range
    // includes exactly strings beginning with these UTF-8 bytes.
    let key = Expr::col(Alias::new("key"));
    let range = Condition::all().add(key.clone().gte(prefix));
    for (offset, last) in prefix.char_indices().rev() {
        if let Some(next) = (last..=char::MAX).nth(1) {
            let mut end = prefix[..offset].to_owned();
            end.push(next);
            return range.add(key.lt(end));
        }
    }
    range
}

pub(crate) fn listing_query(
    backend: DatabaseBackend,
    bucket: &str,
    prefix: Option<&str>,
    continuation_token: Option<&str>,
    max_keys: u64,
) -> sea_orm::Select<object::Entity> {
    let mut indexed = Query::select();
    indexed
        .columns([
            object_version::Column::ObjectId,
            object_version::Column::Key,
        ])
        .from(object_version::Entity)
        .and_where(object_version::Column::Bucket.eq(bucket))
        .and_where(Expr::cust("object_versions.is_latest = TRUE"))
        .and_where(object_version::Column::Kind.eq("object"))
        .and_where(Expr::cust(
            "EXISTS (SELECT 1 FROM objects o WHERE o.id = object_versions.object_id \
             AND o.bucket = object_versions.bucket AND o.key = object_versions.key)",
        ));
    let mut legacy = Query::select();
    legacy
        .columns([object::Column::Id, object::Column::Key])
        .from(object::Entity)
        .and_where(object::Column::Bucket.eq(bucket))
        .cond_where(legacy_current());
    if let Some(prefix) = prefix {
        let prefix = key_prefix(backend, prefix);
        indexed.cond_where(prefix.clone());
        legacy.cond_where(prefix);
    }
    if let Some(token) = continuation_token.filter(|token| !token.is_empty()) {
        indexed.and_where(object_version::Column::Key.gt(token));
        legacy.and_where(object::Column::Key.gt(token));
    }
    // Page the two disjoint current indexes before loading content metadata.
    let page = indexed
        .union(UnionType::All, legacy)
        .order_by(Alias::new("key"), Order::Asc)
        .limit(max_keys)
        .to_owned();
    let page_ids = Query::select()
        .column(Alias::new("object_id"))
        .from_subquery(page, Alias::new("current_page"))
        .to_owned();

    object::Entity::find()
        .select_only()
        .columns([
            object::Column::Id,
            object::Column::Bucket,
            object::Column::Key,
            object::Column::Cid,
            object::Column::Size,
            object::Column::Etag,
            object::Column::CreatedAt,
        ])
        .filter(object::Column::Id.in_subquery(page_ids))
        .order_by_asc(object::Column::Key)
}

pub async fn list<C: ConnectionTrait>(
    db: &C,
    bucket: &str,
    prefix: Option<&str>,
    continuation_token: Option<&str>,
    max_keys: u64,
) -> AppResult<Vec<ListingObject>> {
    Ok(listing_query(
        db.get_database_backend(),
        bucket,
        prefix,
        continuation_token,
        max_keys,
    )
    .into_model::<ListingObject>()
    .all(db)
    .await?)
}

#[allow(dead_code)]
pub async fn count<C: ConnectionTrait>(db: &C, bucket: &str) -> AppResult<u64> {
    let count = object::Entity::find()
        .filter(object::Column::Bucket.eq(bucket))
        .filter(current_content())
        .count(db)
        .await?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Database;

    async fn setup() -> sea_orm::DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "test-bucket", None)
            .await
            .unwrap();
        db
    }

    fn latest_row(id: &str, cid: &str) -> LatestObjectRow {
        LatestObjectRow {
            id: id.to_owned(),
            bucket: "test-bucket".to_owned(),
            key: "archive.zip".to_owned(),
            cid: cid.to_owned(),
            size: 7,
            content_type: Some("application/zip".to_owned()),
            etag: cid.to_owned(),
            metadata: Some(serde_json::json!({"source": "multipart"})),
            encrypted: true,
            key_wrap: None,
            sse_c_key_fingerprint: Some("v1:hmac-sha256:fixture".to_owned()),
            multipart: true,
            created_at: Utc::now(),
        }
    }

    async fn seed_latest(db: &sea_orm::DatabaseConnection, id: &str, key: &str) {
        let mut row = latest_row(id, &format!("Qm{id}"));
        row.key = key.to_owned();
        write_latest_in_transaction(db, row).await.unwrap();
    }

    #[tokio::test]
    async fn write_latest_in_transaction_replaces_latest_and_preserves_all_fields() {
        let db = setup().await;
        let first = latest_row("object-1", "QmOld");
        assert_eq!(
            write_latest_in_transaction(&db, first.clone())
                .await
                .unwrap(),
            None
        );

        let second = latest_row("object-2", "QmNew");
        assert_eq!(
            write_latest_in_transaction(&db, second.clone())
                .await
                .unwrap(),
            Some("object-1".to_owned())
        );

        let latest = get_latest(&db, "test-bucket", "archive.zip").await.unwrap();
        assert_eq!(latest.id, second.id);
        assert_eq!(latest.bucket, second.bucket);
        assert_eq!(latest.key, second.key);
        assert_eq!(latest.cid, second.cid);
        assert_eq!(latest.size, second.size);
        assert_eq!(latest.content_type, second.content_type);
        assert_eq!(latest.etag, second.etag);
        assert_eq!(latest.metadata, second.metadata);
        assert_eq!(latest.encrypted, second.encrypted);
        assert_eq!(latest.key_wrap, second.key_wrap);
        assert_eq!(latest.sse_c_key_fingerprint, second.sse_c_key_fingerprint);
        assert_eq!(latest.multipart, second.multipart);
        assert_eq!(latest.created_at, second.created_at);
        assert!(latest.is_latest);

        let old = object::Entity::find_by_id("object-1")
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert!(!old.is_latest);
    }

    #[tokio::test]
    async fn delete_latest_if_present_is_idempotent_and_hides_latest() {
        let db = setup().await;
        seed_latest(&db, "object-1", "archive.zip").await;

        assert!(
            delete_latest_if_present(&db, "test-bucket", "archive.zip")
                .await
                .unwrap()
        );
        assert!(
            !delete_latest_if_present(&db, "test-bucket", "archive.zip")
                .await
                .unwrap()
        );
        assert!(matches!(
            get_latest(&db, "test-bucket", "archive.zip").await,
            Err(AppError::NoSuchKey(path)) if path == "test-bucket/archive.zip"
        ));
    }

    #[tokio::test]
    async fn delete_latest_missing_remains_no_such_key() {
        let db = setup().await;

        assert!(matches!(
            delete_latest(&db, "test-bucket", "missing").await,
            Err(AppError::NoSuchKey(path)) if path == "test-bucket/missing"
        ));
    }

    #[tokio::test]
    async fn concurrent_sse_c_object_fingerprint_claims_reload_one_winner() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("object-claim.sqlite");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            database_path.display().to_string().replace('\\', "/")
        );
        let mut options = sea_orm::ConnectOptions::new(database_url);
        options.max_connections(4).min_connections(2);
        let db = Database::connect(options).await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "test-bucket", None)
            .await
            .unwrap();
        upsert(
            &db,
            "legacy-object",
            "test-bucket",
            "legacy.bin",
            "QmLegacy",
            7,
            None,
            "QmLegacy",
            None,
            true,
            None,
            None,
            false,
        )
        .await
        .unwrap();

        let (first, second) = tokio::join!(
            claim_sse_c_key_fingerprint(&db, "legacy-object", "fp-a"),
            claim_sse_c_key_fingerprint(&db, "legacy-object", "fp-b"),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        let winner = object::Entity::find_by_id("legacy-object")
            .one(&db)
            .await
            .unwrap()
            .unwrap();

        assert!(matches!(
            winner.sse_c_key_fingerprint.as_deref(),
            Some("fp-a" | "fp-b")
        ));
        assert_eq!(first.sse_c_key_fingerprint, winner.sse_c_key_fingerprint);
        assert_eq!(second.sse_c_key_fingerprint, winner.sse_c_key_fingerprint);
    }

    #[tokio::test]
    async fn object_fingerprint_claim_only_updates_legacy_sse_c_rows() {
        let db = setup().await;
        for (id, key, encrypted, key_wrap) in [
            ("plain", "plain.bin", false, None),
            ("sse-s3", "sse-s3.bin", true, Some("wrapped")),
        ] {
            upsert(
                &db,
                id,
                "test-bucket",
                key,
                "QmValue",
                1,
                None,
                "QmValue",
                None,
                encrypted,
                key_wrap,
                None,
                false,
            )
            .await
            .unwrap();
            let row = claim_sse_c_key_fingerprint(&db, id, "must-not-stick")
                .await
                .unwrap();
            assert!(row.sse_c_key_fingerprint.is_none(), "row {id}");
        }
    }
}
