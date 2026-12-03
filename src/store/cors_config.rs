use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, EntityTrait, Set, Statement,
    TransactionError, TransactionTrait, sea_query::OnConflict,
};

use crate::error::{AppError, AppResult};

use super::{
    database_clock::database_now,
    entities::{bucket, bucket_cors_config},
};

/// Returns the stored CORS configuration without checking whether the bucket exists.
pub async fn get_optional_configuration<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
) -> AppResult<Option<String>> {
    Ok(
        bucket_cors_config::Entity::find_by_id(bucket_name.to_owned())
            .one(db)
            .await?
            .map(|configuration| configuration.canonical_json),
    )
}

/// Returns the stored CORS configuration after atomically checking the current bucket owner.
pub async fn get_optional_configuration_for_owner<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
    expected_owner: Option<&str>,
) -> AppResult<Option<String>> {
    let backend = db.get_database_backend();
    let parameter = match backend {
        DatabaseBackend::Postgres => "$1",
        DatabaseBackend::Sqlite | DatabaseBackend::MySql => "?",
    };
    let row = db
        .query_one(Statement::from_sql_and_values(
            backend,
            format!(
                "SELECT b.owner, c.canonical_json \
                 FROM buckets AS b \
                 LEFT JOIN bucket_cors_configs AS c ON c.bucket = b.name \
                 WHERE b.name = {parameter}"
            ),
            [bucket_name.to_owned().into()],
        ))
        .await?
        .ok_or_else(|| AppError::NoSuchBucket(bucket_name.to_owned()))?;
    let owner: Option<String> = row.try_get("", "owner")?;
    verify_expected_owner(owner.as_deref(), expected_owner)?;
    row.try_get("", "canonical_json").map_err(AppError::from)
}

/// Atomically replaces a bucket's complete CORS configuration.
pub async fn put_configuration(
    db: &DatabaseConnection,
    bucket_name: &str,
    canonical_json: &str,
) -> AppResult<()> {
    put_configuration_for_owner(db, bucket_name, canonical_json, None).await
}

/// Atomically replaces a bucket's CORS configuration after checking its current owner.
pub async fn put_configuration_for_owner(
    db: &DatabaseConnection,
    bucket_name: &str,
    canonical_json: &str,
    expected_owner: Option<&str>,
) -> AppResult<()> {
    let bucket_name = bucket_name.to_owned();
    let canonical_json = canonical_json.to_owned();
    let expected_owner = expected_owner.map(str::to_owned);
    db.transaction(move |txn| {
        Box::pin(async move {
            lock_bucket_and_verify_owner(txn, &bucket_name, expected_owner.as_deref()).await?;
            let now = database_now(txn).await?;
            let previous = bucket_cors_config::Entity::find_by_id(bucket_name.clone())
                .one(txn)
                .await?;
            let model = bucket_cors_config::ActiveModel {
                bucket: Set(bucket_name),
                canonical_json: Set(canonical_json),
                created_at: Set(previous.map_or(now, |configuration| configuration.created_at)),
                updated_at: Set(now),
            };
            bucket_cors_config::Entity::insert(model)
                .on_conflict(
                    OnConflict::column(bucket_cors_config::Column::Bucket)
                        .update_columns([
                            bucket_cors_config::Column::CanonicalJson,
                            bucket_cors_config::Column::UpdatedAt,
                        ])
                        .to_owned(),
                )
                .exec(txn)
                .await?;
            Ok(())
        })
    })
    .await
    .map_err(normalize_transaction_error)
}

/// Physically removes a bucket's CORS configuration. Deleting an absent row succeeds.
pub async fn delete_configuration(db: &DatabaseConnection, bucket_name: &str) -> AppResult<()> {
    delete_configuration_for_owner(db, bucket_name, None).await
}

/// Removes a bucket's CORS configuration after atomically checking its current owner.
pub async fn delete_configuration_for_owner(
    db: &DatabaseConnection,
    bucket_name: &str,
    expected_owner: Option<&str>,
) -> AppResult<()> {
    let bucket_name = bucket_name.to_owned();
    let expected_owner = expected_owner.map(str::to_owned);
    db.transaction(move |txn| {
        Box::pin(async move {
            lock_bucket_and_verify_owner(txn, &bucket_name, expected_owner.as_deref()).await?;
            database_now(txn).await?;
            bucket_cors_config::Entity::delete_by_id(bucket_name)
                .exec(txn)
                .await?;
            Ok(())
        })
    })
    .await
    .map_err(normalize_transaction_error)
}

async fn lock_bucket_and_verify_owner<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
    expected_owner: Option<&str>,
) -> AppResult<()> {
    super::import::ownership::lock_bucket_for_ownership(db, bucket_name).await?;
    let bucket = bucket::Entity::find_by_id(bucket_name.to_owned())
        .one(db)
        .await?
        .ok_or_else(|| AppError::NoSuchBucket(bucket_name.to_owned()))?;
    verify_expected_owner(bucket.owner.as_deref(), expected_owner)
}

fn verify_expected_owner(
    bucket_owner: Option<&str>,
    expected_owner: Option<&str>,
) -> AppResult<()> {
    match expected_owner {
        None => Ok(()),
        Some(value) if bucket_owner == Some(value) => Ok(()),
        Some(_) => Err(AppError::AccessDenied(
            "expected bucket owner mismatch".to_owned(),
        )),
    }
}

fn normalize_transaction_error(error: TransactionError<AppError>) -> AppError {
    match error {
        TransactionError::Transaction(error) => error,
        TransactionError::Connection(error) => error.into(),
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, DatabaseConnection, EntityTrait, PaginatorTrait};

    use super::{delete_configuration, get_optional_configuration, put_configuration};
    use crate::{
        error::AppError,
        store::{connect_database, entities::bucket_cors_config, run_migrations},
    };

    const OLD: &str = r#"{"rules":[{"id":"old","origin":"https://old.example"}]}"#;
    const FIRST: &str = r#"{"rules":[{"id":"first","origin":"https://first.example"}]}"#;

    struct SqliteFixture {
        _directory: tempfile::TempDir,
        db: DatabaseConnection,
    }

    async fn open_sqlite_connection(url: &str) -> DatabaseConnection {
        let db = connect_database(url).await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        db
    }

    async fn fixture() -> SqliteFixture {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cors-config.db");
        let url = format!(
            "sqlite://{}?mode=rwc",
            path.display().to_string().replace('\\', "/")
        );
        let db = open_sqlite_connection(&url).await;
        run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "bucket", Some("owner"))
            .await
            .unwrap();
        SqliteFixture {
            _directory: directory,
            db,
        }
    }

    #[tokio::test]
    async fn optional_read_never_checks_bucket_existence() {
        let fixture = fixture().await;

        assert_eq!(
            get_optional_configuration(&fixture.db, "missing")
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn put_replaces_the_complete_document_and_retains_created_at() {
        let fixture = fixture().await;
        put_configuration(&fixture.db, "bucket", OLD).await.unwrap();
        let first = bucket_cors_config::Entity::find_by_id("bucket")
            .one(&fixture.db)
            .await
            .unwrap()
            .unwrap();

        put_configuration(&fixture.db, "bucket", FIRST)
            .await
            .unwrap();
        let second = bucket_cors_config::Entity::find_by_id("bucket")
            .one(&fixture.db)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(second.canonical_json, FIRST);
        assert_eq!(second.created_at, first.created_at);
        assert!(second.updated_at >= first.updated_at);
    }

    #[tokio::test]
    async fn put_and_delete_missing_buckets_return_no_such_bucket() {
        let fixture = fixture().await;

        assert!(matches!(
            put_configuration(&fixture.db, "missing", FIRST).await,
            Err(AppError::NoSuchBucket(name)) if name == "missing"
        ));
        assert!(matches!(
            delete_configuration(&fixture.db, "missing").await,
            Err(AppError::NoSuchBucket(name)) if name == "missing"
        ));
    }

    #[tokio::test]
    async fn delete_is_physical_and_idempotent() {
        let fixture = fixture().await;
        put_configuration(&fixture.db, "bucket", OLD).await.unwrap();

        delete_configuration(&fixture.db, "bucket").await.unwrap();
        delete_configuration(&fixture.db, "bucket").await.unwrap();

        assert_eq!(
            get_optional_configuration(&fixture.db, "bucket")
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            bucket_cors_config::Entity::find()
                .count(&fixture.db)
                .await
                .unwrap(),
            0
        );
    }
}
