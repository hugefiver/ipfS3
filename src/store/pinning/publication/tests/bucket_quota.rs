use super::*;

use crate::baseline_postgres as postgres;

async fn limit(db: &DatabaseConnection, bytes: Option<i64>) {
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "UPDATE buckets SET quota_bytes=$1 WHERE name='bucket'",
        [bytes.into()],
    ))
    .await
    .unwrap();
}

async fn used(db: &DatabaseConnection) -> u64 {
    sql_count(db, "SELECT used_bytes n FROM buckets WHERE name='bucket'").await
}

async fn incarnation(db: &DatabaseConnection) -> String {
    db.query_one(Statement::from_string(
        db.get_database_backend(),
        "SELECT incarnation FROM buckets WHERE name='bucket'",
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get("", "incarnation")
    .unwrap()
}

async fn plain_put(
    tx: &DatabaseTransaction,
    token: &str,
    key: &str,
    size: i64,
) -> AppResult<PublicationResult> {
    let state =
        crate::store::bucket::lock_plain_publication_state(tx, "bucket", token, key).await?;
    write_locked(tx, state, key, size, None).await
}

async fn write_locked(
    tx: &DatabaseTransaction,
    state: PublicationState,
    key: &str,
    size: i64,
    condition: Option<&conditions::WriteCondition>,
) -> AppResult<PublicationResult> {
    publish_locked_object(
        tx,
        &request(
            object(&uuid::Uuid::new_v4().to_string(), key, "bafy-shared", size),
            vec![],
            vec![],
        ),
        state,
        None,
        &limits(),
        None,
        condition,
    )
    .await
    .map(|(result, _)| result)
}

async fn put(db: &DatabaseConnection, key: &str, size: i64) -> AppResult<PublicationResult> {
    publish_object(
        db,
        request(
            object(&uuid::Uuid::new_v4().to_string(), key, "bafy-shared", size),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
}

async fn compete(first: &DatabaseConnection, second: &DatabaseConnection) {
    limit(first, Some(5)).await;
    let token = incarnation(first).await;
    let publish = async |db: &DatabaseConnection, key: &str| -> AppResult<()> {
        let tx = db.begin().await?;
        plain_put(&tx, &token, key, 5).await?;
        Ok(tx.commit().await?)
    };
    let (a, b) = tokio::join!(publish(first, "a"), publish(second, "b"));
    assert!(matches!(
        (a, b),
        (Ok(_), Err(AppError::QuotaExceeded)) | (Err(AppError::QuotaExceeded), Ok(_))
    ));
    assert_eq!(used(first).await, 5);
    assert_eq!(
        object_version::Entity::find().count(first).await.unwrap(),
        1
    );

    limit(first, None).await;
    set_versioning(first, BucketVersioningState::Enabled).await;
    let create = async |db: &DatabaseConnection| -> AppResult<()> {
        let tx = db.begin().await?;
        let state =
            crate::store::bucket::lock_plain_publication_state(&tx, "bucket", &token, "same")
                .await?;
        let condition = conditions::WriteCondition::NoneMatch(s3s::dto::ETagCondition::Any);
        write_locked(&tx, state, "same", 3, Some(&condition)).await?;
        Ok(tx.commit().await?)
    };
    let (a, b) = tokio::join!(create(first), create(second));
    let error = match (a, b) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => s3s::S3Error::from(error),
        results => panic!("expected one conditional publication: {results:?}"),
    };
    assert_eq!(
        error.status_code(),
        Some(http::StatusCode::PRECONDITION_FAILED)
    );
    assert_eq!(versions_for(first, "same").await.len(), 1);
}

#[tokio::test]
async fn quota_follows_addressable_versions_across_suspension_and_exact_deletion() {
    let db = setup().await;
    put(&db, "key", 7).await.unwrap();
    assert_eq!(used(&db).await, 0);
    limit(&db, Some(0)).await;
    assert_eq!(used(&db).await, 7);
    put(&db, "key", 5).await.unwrap();
    put(&db, "key", 5).await.unwrap();
    assert!(matches!(
        put(&db, "new", 1).await,
        Err(AppError::QuotaExceeded)
    ));
    limit(&db, None).await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let kept = put(&db, "key", 5).await.unwrap().version_id.unwrap();
    assert_eq!(used(&db).await, 5);
    guarded_delete(&db, "key", VersionSelector::Current, Utc::now())
        .await
        .unwrap();
    assert_eq!(used(&db).await, 5);
    set_versioning(&db, BucketVersioningState::Suspended).await;
    limit(&db, Some(10)).await;
    assert_eq!(used(&db).await, 10);
    put(&db, "key", 4).await.unwrap();
    assert_eq!(used(&db).await, 9);
    guarded_delete(&db, "key", VersionSelector::Current, Utc::now())
        .await
        .unwrap();
    assert_eq!(used(&db).await, 5);
    guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::Opaque(kept)),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(used(&db).await, 0);
}

#[tokio::test]
async fn zip_settles_source_fresh_entries_and_replacements_together() {
    let db = setup().await;
    put(&db, "z", 10).await.unwrap();
    let batch = || ZipPublicationRequest {
        archive: request(
            object("archive", "archive.zip", "bafy-archive", 2),
            vec![],
            vec![],
        ),
        entries: vec![
            object("fresh", "a", "bafy-new", 7),
            object("replaced", "z", "bafy-old", 2),
        ],
    };
    limit(&db, Some(10)).await;
    assert!(matches!(
        zip_fixture::publish(&db, batch(), &limits()).await,
        Err(AppError::QuotaExceeded)
    ));
    assert_eq!(used(&db).await, 10);
    assert_eq!(object_version::Entity::find().count(&db).await.unwrap(), 1);
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "z")
            .await
            .unwrap()
            .size,
        10
    );
    limit(&db, Some(11)).await;
    zip_fixture::publish(&db, batch(), &limits()).await.unwrap();
    assert_eq!(used(&db).await, 11);
    assert_eq!(object_version::Entity::find().count(&db).await.unwrap(), 3);
}

#[tokio::test]
async fn concurrent_gateways_cannot_both_take_the_last_bytes() {
    let (_dir, first, second) = setup_independent_file_backed("quota.sqlite").await;
    compete(&first, &second).await;
}

#[tokio::test]
async fn sqlite_plain_fence_reserves_writer_without_updating_bucket() {
    let (_dir, first, second) = setup_independent_file_backed("plain-quota.sqlite").await;
    first.execute_unprepared("CREATE TRIGGER reject_bucket_update BEFORE UPDATE ON buckets BEGIN SELECT RAISE(ABORT,'unexpected bucket update'); END").await.unwrap();
    let token = incarnation(&first).await;
    let publisher = first.begin().await.unwrap();
    let state =
        crate::store::bucket::lock_plain_publication_state(&publisher, "bucket", &token, "a")
            .await
            .unwrap();
    let admin = second.begin().await.unwrap();
    admin
        .execute_unprepared("PRAGMA busy_timeout=0")
        .await
        .unwrap();
    let err = admin
        .execute_unprepared("UPDATE buckets SET quota_bytes=5 WHERE name='bucket'")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("database is locked"), "{err}");
    admin.rollback().await.unwrap();
    write_locked(&publisher, state, "a", 5, None).await.unwrap();
    publisher.commit().await.unwrap();
    assert_eq!(used(&first).await, 0);
    first
        .execute_unprepared("DROP TRIGGER reject_bucket_update")
        .await
        .unwrap();
    limit(&first, Some(5)).await;
    assert_eq!(used(&first).await, 5);
}

async fn wait_for_pg_waiter(holder: &DatabaseTransaction) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = holder.query_one(Statement::from_string(DatabaseBackend::Postgres,
                "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))) AS waiting"
            )).await.unwrap().unwrap();
            if row.try_get::<bool>("", "waiting").unwrap() { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("second transaction must wait for the first bucket lock");
}

#[tokio::test]
#[ignore = "requires an isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_serializes_competing_bucket_writes() {
    postgres::with_schema(|db| async move {
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "bucket", None)
            .await
            .unwrap();
        compete(&db, &db).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires an isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_quota_enable_waits_for_committed_versions_and_fences_new_publications() {
    postgres::with_schema(|db| async move {
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "bucket", None)
            .await
            .unwrap();
        let token = incarnation(&db).await;
        set_versioning(&db, BucketVersioningState::Enabled).await;
        let publisher = db.begin().await.unwrap();
        let state = crate::store::bucket::lock_plain_publication_state(
            &publisher, "bucket", &token, "same-key",
        )
        .await
        .unwrap();
        let other_key = db.begin().await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            crate::store::bucket::lock_plain_publication(&other_key, "bucket", &token, "different"),
        )
        .await
        .expect("unmetered keys must acquire compatible locks")
        .unwrap();
        other_key.commit().await.unwrap();
        let waiting_db = db.clone();
        let second_token = token.clone();
        let second = tokio::spawn(async move {
            let tx = waiting_db.begin().await.unwrap();
            let result = plain_put(&tx, &second_token, "same-key", 3).await.unwrap();
            tx.commit().await.unwrap();
            result
        });
        wait_for_pg_waiter(&publisher).await;
        let first = write_locked(&publisher, state, "same-key", 2, None)
            .await
            .unwrap();
        publisher.commit().await.unwrap();
        let second = second.await.unwrap();
        let versions = versions_for(&db, "same-key").await;
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].version_id, first.version_id);
        assert_eq!(versions[1].version_id, second.version_id);
        assert!(versions[1].is_latest);

        set_versioning(&db, BucketVersioningState::Suspended).await;
        let publisher = db.begin().await.unwrap();
        plain_put(&publisher, &token, "present", 5).await.unwrap();
        let admin_db = db.clone();
        let enable = tokio::spawn(async move { limit(&admin_db, Some(10)).await });
        wait_for_pg_waiter(&publisher).await;
        publisher.commit().await.unwrap();
        enable.await.unwrap();
        assert_eq!(used(&db).await, 10);

        limit(&db, None).await;
        let admin = db.begin().await.unwrap();
        admin
            .execute_unprepared(
                "UPDATE buckets SET versioning_status='Enabled',quota_bytes=10 WHERE name='bucket'",
            )
            .await
            .unwrap();
        let waiting_db = db.clone();
        let put = tokio::spawn(async move {
            let tx = waiting_db.begin().await.unwrap();
            let result = plain_put(&tx, &token, "present", 1).await;
            tx.rollback().await.unwrap();
            result
        });
        wait_for_pg_waiter(&admin).await;
        admin.commit().await.unwrap();
        assert!(matches!(put.await.unwrap(), Err(AppError::QuotaExceeded)));
        assert_eq!(used(&db).await, 10);
        assert_eq!(object_version::Entity::find().count(&db).await.unwrap(), 3);

        limit(&db, None).await;
        for isolation in ["REPEATABLE READ", "SERIALIZABLE"] {
            let admin = db.begin().await.unwrap();
            admin
                .execute_unprepared(&format!("SET TRANSACTION ISOLATION LEVEL {isolation}"))
                .await
                .unwrap();
            admin
                .query_one(Statement::from_string(
                    DatabaseBackend::Postgres,
                    "SELECT used_bytes FROM buckets",
                ))
                .await
                .unwrap();
            assert!(
                admin
                    .execute_unprepared("UPDATE buckets SET quota_bytes=5 WHERE name='bucket'")
                    .await
                    .is_err()
            );
            admin.rollback().await.unwrap();
        }
    })
    .await;
}
