use crate::error::{AppError, AppResult};
use chrono::Utc;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection, DatabaseTransaction,
    EntityTrait, QueryFilter, QuerySelect, Set, Statement, TransactionError, TransactionTrait,
    sea_query::Expr,
};

use super::{
    entities::{bucket, import_job, multipart_upload, object_version},
    object_version::BucketVersioningState,
};

pub async fn create<C: ConnectionTrait>(db: &C, name: &str, owner: Option<&str>) -> AppResult<()> {
    create_with_acl(db, name, owner, None).await
}

pub(crate) async fn create_with_acl<C: ConnectionTrait>(
    db: &C,
    name: &str,
    owner: Option<&str>,
    canned_acl: Option<&str>,
) -> AppResult<()> {
    let model = bucket::ActiveModel {
        name: Set(name.to_owned()),
        created_at: Set(Utc::now()),
        owner: Set(owner.map(|s| s.to_owned())),
        versioning_status: Set(None),
        canned_acl: Set(canned_acl.map(str::to_owned)),
    };

    let inserted = bucket::Entity::insert(model)
        .on_conflict(
            sea_orm::sea_query::OnConflict::column(bucket::Column::Name)
                .do_nothing()
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    if inserted == 0 {
        return Err(AppError::BucketAlreadyExists(name.to_owned()));
    }
    Ok(())
}

pub async fn exists<C: ConnectionTrait>(db: &C, name: &str) -> AppResult<bool> {
    Ok(bucket::Entity::find()
        .select_only()
        .column(bucket::Column::Name)
        .filter(bucket::Column::Name.eq(name))
        .into_tuple::<String>()
        .one(db)
        .await?
        .is_some())
}

pub async fn delete<C: ConnectionTrait + TransactionTrait>(db: &C, name: &str) -> AppResult<()> {
    let name = name.to_owned();
    db.transaction(move |txn| {
        Box::pin(async move {
            use super::entities::object;

            super::import::ownership::lock_bucket_for_ownership(txn, &name).await?;

            let has_multipart_uploads = multipart_upload::Entity::find()
                .select_only()
                .column(multipart_upload::Column::UploadId)
                .filter(multipart_upload::Column::Bucket.eq(&name))
                .limit(1)
                .into_tuple::<String>()
                .one(txn)
                .await?
                .is_some();
            if has_multipart_uploads {
                return Err(AppError::BucketNotEmpty(name));
            }

            let has_active_imports = import_job::Entity::find()
                .select_only()
                .column(import_job::Column::Id)
                .filter(import_job::Column::Bucket.eq(&name))
                .filter(import_job::Column::State.is_in(["queued", "running"]))
                .limit(1)
                .into_tuple::<String>()
                .one(txn)
                .await?
                .is_some();
            if has_active_imports {
                return Err(AppError::BucketNotEmpty(name));
            }

            let has_objects = object::Entity::find()
                .select_only()
                .column(object::Column::Id)
                .filter(object::Column::Bucket.eq(&name))
                .filter(super::object::legacy_current())
                .limit(1)
                .into_tuple::<String>()
                .one(txn)
                .await?
                .is_some();
            if has_objects {
                return Err(AppError::BucketNotEmpty(name));
            }

            let has_versions = object_version::Entity::find()
                .select_only()
                .column(object_version::Column::Id)
                .filter(object_version::Column::Bucket.eq(&name))
                .limit(1)
                .into_tuple::<String>()
                .one(txn)
                .await?
                .is_some();
            if has_versions {
                return Err(AppError::BucketNotEmpty(name));
            }

            // A durable receipt protects an unfinished transition from bucket
            // cascades. Once atomically settled it is no longer a live owner;
            // remove only settled receipts through their guarded deletion API.
            // These action rows are terminal and cannot be claimed, so acquiring
            // their deletion locks here cannot invert an active action's order.
            let transitions = super::entities::lifecycle_transition::Entity::find()
                .filter(super::entities::lifecycle_transition::Column::Bucket.eq(&name))
                .all(txn)
                .await?;
            if transitions.iter().any(|saga| saga.completed_at.is_none()) {
                return Err(AppError::BucketNotEmpty(name));
            }
            for saga in transitions {
                super::lifecycle_transition::delete_settled_in_transaction(txn, &saga.id).await?;
            }

            let owners = txn.query_all(sea_orm::Statement::from_sql_and_values(txn.get_database_backend(),
                "SELECT DISTINCT r.owner_object_id FROM pin_refs r JOIN objects o ON o.id=r.owner_object_id WHERE o.bucket=$1", [name.clone().into()])).await?;
            for row in owners {
                let owner: String = row.try_get("", "owner_object_id")?;
                super::pinning::resources::release_owner(txn, &owner, Utc::now()).await?;
            }
            super::import::ownership::supersede_bucket(txn, &name, Utc::now()).await?;
            let output = super::hot_unpin::zip_output_bucket(txn.get_database_backend());
            super::hot_unpin::release_from(
                txn,
                &format!("SELECT bucket,cid FROM directory_roots WHERE bucket=$1
                 UNION ALL SELECT bucket,cid FROM objects WHERE bucket=$1
                 UNION ALL SELECT {output},e.cid FROM standard_mutation_leases l
                 JOIN zip_batches b ON b.id=l.mutation_id AND b.bucket=l.bucket AND b.archive_key=l.key
                 JOIN zip_manifest_entries e ON e.batch_id=b.id
                 WHERE l.bucket=$1 AND b.execution_id IS NULL AND b.source='direct' AND b.state='open'"),
                vec![name.clone().into()],
            )
            .await?;
            let result = bucket::Entity::delete_by_id(name.clone()).exec(txn).await?;
            if result.rows_affected != 1 {
                return Err(AppError::NoSuchBucket(name));
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| match error {
        TransactionError::Transaction(error) => error,
        TransactionError::Connection(error) => error.into(),
    })
}

pub async fn list<C: ConnectionTrait>(db: &C) -> AppResult<Vec<bucket::Model>> {
    Ok(bucket::Entity::find().all(db).await?)
}

pub async fn list_for_owner<C: ConnectionTrait>(
    db: &C,
    owner: &str,
) -> AppResult<Vec<bucket::Model>> {
    let buckets = bucket::Entity::find()
        .filter(bucket::Column::Owner.eq(owner))
        .all(db)
        .await?;
    Ok(buckets)
}

pub(crate) async fn set_acl_for_owner<C: ConnectionTrait>(
    db: &C,
    name: &str,
    owner: &str,
    canned_acl: &str,
) -> AppResult<()> {
    let result = bucket::Entity::update_many()
        .col_expr(bucket::Column::CannedAcl, Expr::value(canned_acl))
        .filter(bucket::Column::Name.eq(name))
        .filter(bucket::Column::Owner.eq(owner))
        .exec(db)
        .await?;
    if result.rows_affected == 0 {
        return Err(AppError::AccessDenied("bucket owner changed".to_owned()));
    }
    Ok(())
}

pub async fn get<C: ConnectionTrait>(db: &C, name: &str) -> AppResult<bucket::Model> {
    bucket::Entity::find_by_id(name.to_owned())
        .one(db)
        .await?
        .ok_or_else(|| AppError::NoSuchBucket(name.to_owned()))
}

/// Settle the net change of one publication or deletion on its locked bucket row.
/// Non-growing writes remain possible after an operator lowers the limit.
pub(crate) async fn settle_usage<C: ConnectionTrait>(
    db: &C,
    name: &str,
    delta: i64,
) -> AppResult<()> {
    if delta == 0 {
        return Ok(());
    }
    let backend = db.get_database_backend();
    // The caller's bucket fence keeps the quota mode stable until commit.
    if db
        .query_one(Statement::from_sql_and_values(
            backend,
            "SELECT 1 FROM buckets WHERE name=$1 AND quota_bytes IS NOT NULL",
            [name.into()],
        ))
        .await?
        .is_none()
    {
        return Ok(());
    }
    settle_metered_usage(db, name, delta).await
}

async fn settle_metered_usage<C: ConnectionTrait>(db: &C, name: &str, delta: i64) -> AppResult<()> {
    let updated = db
        .execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            "UPDATE buckets SET used_bytes = used_bytes + $1 WHERE name = $2 \
         AND ($1 < 0 OR $1 <= quota_bytes - used_bytes)",
            [delta.into(), name.into()],
        ))
        .await?;
    if updated.rows_affected() == 0 {
        return Err(AppError::QuotaExceeded);
    }
    Ok(())
}

pub async fn get_versioning_state<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
) -> AppResult<BucketVersioningState> {
    let bucket = get(db, bucket_name).await?;
    BucketVersioningState::from_db_value(bucket.versioning_status.as_deref())
}

pub(crate) struct PublicationState {
    pub versioning: BucketVersioningState,
    quota_active: bool,
}

impl PublicationState {
    fn from_row(row: sea_orm::QueryResult) -> AppResult<Self> {
        let status: Option<String> = row.try_get("", "versioning_status")?;
        Ok(Self {
            versioning: BucketVersioningState::from_db_value(status.as_deref())?,
            quota_active: row.try_get("", "quota_active")?,
        })
    }

    pub async fn settle_usage<C: ConnectionTrait>(
        &self,
        db: &C,
        name: &str,
        delta: i64,
    ) -> AppResult<()> {
        if self.quota_active && delta != 0 {
            settle_metered_usage(db, name, delta).await?;
        }
        Ok(())
    }
}

/// First database operation in a plain publication transaction. Fence the authorized
/// bucket instance before taking the key lock or reading any version rows.
pub async fn lock_plain_publication(
    db: &DatabaseTransaction,
    name: &str,
    incarnation: &str,
    key: &str,
) -> AppResult<BucketVersioningState> {
    Ok(lock_plain_publication_state(db, name, incarnation, key)
        .await?
        .versioning)
}

pub(crate) async fn lock_plain_publication_state(
    db: &DatabaseTransaction,
    name: &str,
    incarnation: &str,
    key: &str,
) -> AppResult<PublicationState> {
    let backend = db.get_database_backend();
    let select =
        |sql| Statement::from_sql_and_values(backend, sql, [name.into(), incarnation.into()]);
    let row = if backend == DatabaseBackend::Postgres {
        // The outer projection takes the per-key lock only after the bucket row
        // has been locked. Subsequent publication reads use a fresh snapshot.
        let lock = |predicate: &str| Statement::from_sql_and_values(
            backend,
            format!("SELECT versioning_status, quota_active,
                       pg_advisory_xact_lock(hashtextextended($3, hashtextextended($1, 0)))
                     FROM (SELECT versioning_status, quota_bytes IS NOT NULL AS quota_active
                           FROM buckets WHERE name=$1 AND incarnation=$2 {predicate}) locked"),
            [name.into(), incarnation.into(), key.into()],
        );
        match db.query_one(lock("AND quota_bytes IS NULL FOR SHARE")).await? {
            Some(row) => Some(row),
            // Recheck identity under the stronger lock even if quota changed while waiting.
            None => db.query_one(lock("FOR NO KEY UPDATE")).await?,
        }
    } else {
        // A zero-row UPDATE obtains SQLite's writer slot without firing any row trigger.
        db.execute_unprepared("UPDATE buckets SET created_at=created_at WHERE 0").await?;
        db.query_one(select(
            "SELECT versioning_status, quota_bytes IS NOT NULL AS quota_active FROM buckets WHERE name=$1 AND incarnation=$2",
        )).await?
    }.ok_or_else(|| AppError::NoSuchBucket(name.to_owned()))?;
    PublicationState::from_row(row)
}

/// Locks the bucket row before its versioning state is consumed by a caller-owned transaction.
/// Versioning never changes the bucket key. Reuse the ownership NO KEY UPDATE
/// lock instead of upgrading it behind a scanner's foreign-key KEY SHARE lock.
pub async fn lock_versioning_state<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
) -> AppResult<BucketVersioningState> {
    Ok(lock_publication_state(db, bucket_name).await?.versioning)
}

pub(crate) async fn lock_publication_state<C: ConnectionTrait>(
    db: &C,
    bucket_name: &str,
) -> AppResult<PublicationState> {
    super::import::ownership::lock_bucket_for_ownership(db, bucket_name).await?;
    let row = db.query_one(Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT versioning_status, quota_bytes IS NOT NULL AS quota_active FROM buckets WHERE name=$1",
        [bucket_name.into()],
    )).await?.ok_or_else(|| AppError::NoSuchBucket(bucket_name.to_owned()))?;
    PublicationState::from_row(row)
}

pub async fn set_versioning_state(
    db: &DatabaseConnection,
    bucket_name: &str,
    state: BucketVersioningState,
) -> AppResult<()> {
    let status = state.as_db_value().ok_or_else(|| {
        AppError::InvalidArgument("versioning status must be Enabled or Suspended".to_owned())
    })?;
    let bucket_name = bucket_name.to_owned();

    db.transaction(move |txn| {
        Box::pin(async move {
            let current = lock_versioning_state(txn, &bucket_name).await?;
            if current == state {
                return Ok(());
            }

            let updated = bucket::Entity::update_many()
                .col_expr(bucket::Column::VersioningStatus, Expr::value(status))
                .filter(bucket::Column::Name.eq(&bucket_name))
                .exec(txn)
                .await?;
            if updated.rows_affected != 1 {
                return Err(AppError::NoSuchBucket(bucket_name));
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| match error {
        TransactionError::Transaction(error) => error,
        TransactionError::Connection(error) => error.into(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::{
        import::ImportSource,
        pinning::tags::ObjectTag,
        store::{
            entities::{import_job, object, object_version},
            import::{jobs::NewImportJob, ownership::submit},
            run_migrations,
        },
    };
    use sea_orm::{
        ColumnTrait, ConnectionTrait, Database, EntityTrait, PaginatorTrait, QueryFilter, Set,
    };

    async fn setup() -> sea_orm::DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        run_migrations(&db).await.unwrap();
        db
    }

    async fn insert_object(db: &sea_orm::DatabaseConnection, bucket: &str, id: &str, key: &str) {
        crate::store::object::upsert(
            db,
            id,
            bucket,
            key,
            &format!("bafy-{id}"),
            7,
            Some("application/octet-stream"),
            &format!("bafy-{id}"),
            None,
            false,
            None,
            None,
            false,
        )
        .await
        .unwrap();
    }

    fn import_request(id: &str, bucket: &str, key: &str) -> NewImportJob {
        NewImportJob {
            id: id.to_owned(),
            bucket: bucket.to_owned(),
            key: key.to_owned(),
            source: ImportSource::Cid(
                "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku".to_owned(),
            ),
            request_fingerprint: format!("sha256:{id}"),
            client_token: None,
            object_content_type: Some("application/octet-stream".to_owned()),
            metadata: HashMap::new(),
            tags: vec![ObjectTag::new("fixture", "true")],
            decompress_prefix: None,
        }
    }

    async fn assert_not_empty(db: &sea_orm::DatabaseConnection, bucket: &str) {
        assert!(matches!(
            delete(db, bucket).await,
            Err(AppError::BucketNotEmpty(name)) if name == bucket
        ));
        assert!(exists(db, bucket).await.unwrap());
    }

    #[tokio::test]
    async fn test_bucket_crud() {
        let db = setup().await;

        // create
        create(&db, "test-bucket", Some("alice")).await.unwrap();

        // duplicate create
        let err = create(&db, "test-bucket", None).await.unwrap_err();
        assert!(matches!(err, AppError::BucketAlreadyExists(_)));

        // exists
        assert!(exists(&db, "test-bucket").await.unwrap());
        assert!(!exists(&db, "nonexistent").await.unwrap());

        // list
        let buckets = list(&db).await.unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].name, "test-bucket");

        // get
        let bucket = get(&db, "test-bucket").await.unwrap();
        assert_eq!(bucket.owner.as_deref(), Some("alice"));

        // get nonexistent
        let err = get(&db, "nonexistent").await.unwrap_err();
        assert!(matches!(err, AppError::NoSuchBucket(_)));

        // delete
        delete(&db, "test-bucket").await.unwrap();

        // delete nonexistent
        let err = delete(&db, "test-bucket").await.unwrap_err();
        assert!(matches!(err, AppError::NoSuchBucket(_)));

        // exists after delete
        assert!(!exists(&db, "test-bucket").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_nonempty_bucket_fails() {
        let db = setup().await;

        create(&db, "my-bucket", None).await.unwrap();

        // Insert an object into the bucket
        crate::store::object::upsert(
            &db,
            "obj-1",
            "my-bucket",
            "file.txt",
            "bafy-test",
            1024,
            Some("text/plain"),
            "etag-abc",
            None,
            false,
            None,
            None,
            false,
        )
        .await
        .unwrap();

        let err = delete(&db, "my-bucket").await.unwrap_err();
        assert!(matches!(err, AppError::BucketNotEmpty(_)));
    }

    #[tokio::test]
    async fn delete_bucket_blocks_active_multipart() {
        let db = setup().await;
        create(&db, "multipart-bucket", None).await.unwrap();
        crate::store::multipart::create_upload(
            &db,
            "upload-1",
            "multipart-object",
            "multipart-bucket",
            "large.bin",
            "plain",
            None,
            None,
            Some("application/octet-stream"),
            None,
            &[],
            None,
            false,
        )
        .await
        .unwrap();

        assert_not_empty(&db, "multipart-bucket").await;
    }

    #[tokio::test]
    async fn delete_bucket_blocks_active_import() {
        let db = setup().await;
        create(&db, "import-bucket", None).await.unwrap();
        submit(
            &db,
            import_request("active-import", "import-bucket", "future.bin"),
            Utc::now(),
        )
        .await
        .unwrap();

        assert_not_empty(&db, "import-bucket").await;
        let job = import_job::Entity::find_by_id("active-import")
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.state, "queued");
    }

    #[tokio::test]
    async fn delete_bucket_blocks_current_unversioned_object() {
        let db = setup().await;
        create(&db, "unversioned-bucket", None).await.unwrap();
        insert_object(&db, "unversioned-bucket", "unversioned-current", "key").await;

        assert_not_empty(&db, "unversioned-bucket").await;

        crate::store::object::delete_latest(&db, "unversioned-bucket", "key")
            .await
            .unwrap();
        let now = Utc::now();
        object_version::Entity::insert(object_version::ActiveModel {
            id: Set("hidden-null".to_owned()),
            bucket: Set("unversioned-bucket".to_owned()),
            key: Set("key".to_owned()),
            version_id: Set(None),
            kind: Set("object".to_owned()),
            object_id: Set(Some("unversioned-current".to_owned())),
            pin_decision: Set(None),
            storage_tier: Set("hot".into()),
            sequence: Set(1),
            is_latest: Set(true),
            lifecycle_age_started_at: Set(now),
            became_noncurrent_at: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(&db)
        .await
        .unwrap();

        assert_not_empty(&db, "unversioned-bucket").await;
    }

    #[tokio::test]
    async fn delete_bucket_blocks_retained_public_object_and_marker() {
        let db = setup().await;
        create(&db, "versioned-bucket", None).await.unwrap();
        set_versioning_state(&db, "versioned-bucket", BucketVersioningState::Enabled)
            .await
            .unwrap();
        insert_object(&db, "versioned-bucket", "retained-object", "key").await;
        crate::store::object::delete_latest(&db, "versioned-bucket", "key")
            .await
            .unwrap();
        let now = Utc::now();
        object_version::Entity::insert(object_version::ActiveModel {
            id: Set("retained-version-row".to_owned()),
            bucket: Set("versioned-bucket".to_owned()),
            key: Set("key".to_owned()),
            version_id: Set(Some(uuid::Uuid::new_v4().to_string())),
            kind: Set("object".to_owned()),
            object_id: Set(Some("retained-object".to_owned())),
            pin_decision: Set(None),
            storage_tier: Set("hot".into()),
            sequence: Set(1),
            is_latest: Set(false),
            lifecycle_age_started_at: Set(now),
            became_noncurrent_at: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(&db)
        .await
        .unwrap();

        assert_not_empty(&db, "versioned-bucket").await;
        object_version::Entity::delete_by_id("retained-version-row")
            .exec(&db)
            .await
            .unwrap();
        object::Entity::delete_by_id("retained-object")
            .exec(&db)
            .await
            .unwrap();

        object_version::Entity::insert(object_version::ActiveModel {
            id: Set("retained-marker-row".to_owned()),
            bucket: Set("versioned-bucket".to_owned()),
            key: Set("key".to_owned()),
            version_id: Set(Some(uuid::Uuid::new_v4().to_string())),
            kind: Set("delete_marker".to_owned()),
            object_id: Set(None),
            pin_decision: Set(None),
            storage_tier: Set("hot".into()),
            sequence: Set(2),
            is_latest: Set(true),
            lifecycle_age_started_at: Set(now),
            became_noncurrent_at: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(&db)
        .await
        .unwrap();

        assert_not_empty(&db, "versioned-bucket").await;
        object_version::Entity::delete_by_id("retained-marker-row")
            .exec(&db)
            .await
            .unwrap();
        delete(&db, "versioned-bucket").await.unwrap();
        assert!(!exists(&db, "versioned-bucket").await.unwrap());
    }

    #[tokio::test]
    async fn delete_bucket_allows_legacy_hidden_nonlatest_cleanup() {
        let db = setup().await;
        create(&db, "legacy-bucket", None).await.unwrap();
        insert_object(&db, "legacy-bucket", "legacy-hidden", "key").await;
        db.execute_unprepared("UPDATE objects SET is_latest=FALSE WHERE id='legacy-hidden'")
            .await
            .unwrap();

        db.execute_unprepared(
            "INSERT INTO buckets(name) VALUES ('other-bucket');
             INSERT INTO hot_unpin_buckets(bucket) VALUES ('legacy-bucket'),('other-bucket');
             INSERT INTO directory_roots(bucket,prefix,version,cid) VALUES
             ('legacy-bucket','p/','latest','directory'),('other-bucket','p/','latest','directory');
             INSERT INTO pin_resources(provider,cid,source_cid,logical_size,status,handle)
             VALUES ('side','cid','remote-source',7,'accepted','handle');
             INSERT INTO pin_refs(owner_object_id,provider,cid,source,policy_id,content_mode,expires_at)
             VALUES ('legacy-hidden','side','cid','manual','p','object',9223372036854775807);
             INSERT INTO import_destinations(bucket,key,generation,updated_at)
             VALUES ('legacy-bucket','zip',1,CURRENT_TIMESTAMP),('legacy-bucket','zip-v2',1,CURRENT_TIMESTAMP);
             INSERT INTO standard_mutation_leases(bucket,key,mutation_id,generation,lease_until)
             VALUES ('legacy-bucket','zip','direct-stage',1,CURRENT_TIMESTAMP),
             ('legacy-bucket','zip-v2','v2-stage',1,CURRENT_TIMESTAMP);
             INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at)
             VALUES ('direct-stage','owner','direct','token','fingerprint','legacy-bucket','zip','input','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
             INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at)
             VALUES ('direct-stage','file','p/file','staged-entry',7,CURRENT_TIMESTAMP);
             INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at,
                                     execution_id,v2_state,v2_created_at,v2_updated_at,request_fingerprint,request_contract,epoch,root_attached)
             VALUES ('v2-stage','owner','direct','v2-token','fingerprint','legacy-bucket','zip-v2','input','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
                     'v2-stage','pending',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','{}',0,FALSE);
             INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at,execution_id,v2_created_at)
             VALUES ('v2-stage','file','p/file','v2-entry',7,CURRENT_TIMESTAMP,'v2-stage',CURRENT_TIMESTAMP);"
        ).await.unwrap();
        delete(&db, "legacy-bucket").await.unwrap();
        let candidates = db
            .query_all(Statement::from_string(
                db.get_database_backend(),
                "SELECT bucket,cid FROM hot_unpin_candidates ORDER BY bucket,cid",
            ))
            .await
            .unwrap()
            .into_iter()
            .map(|row| {
                (
                    row.try_get::<String>("", "bucket").unwrap(),
                    row.try_get::<String>("", "cid").unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            candidates,
            [
                "bafy-legacy-hidden",
                "directory",
                "remote-source",
                "staged-entry"
            ]
            .map(|cid| ("legacy-bucket".to_owned(), cid.to_owned()))
        );
        let remote = db
            .query_one(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT action FROM pin_resources WHERE provider='side' AND cid='cid'",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remote.try_get::<String>("", "action").unwrap(), "delete");

        assert!(!exists(&db, "legacy-bucket").await.unwrap());
        assert_eq!(
            object::Entity::find()
                .filter(object::Column::Id.eq("legacy-hidden"))
                .count(&db)
                .await
                .unwrap(),
            0
        );
    }
}
