use super::*;
use crate::{pinning::tags::ObjectTag, store::object::query_meter::QueryMeter};
use sea_orm::{Database, DatabaseConnection};
use std::time::Duration;

async fn publish(db: &DatabaseConnection, bucket: &str, cid: &str) {
    use crate::store::pinning::publication::*;
    let object = PublicationObject::from_put(
        uuid::Uuid::new_v4().to_string(),
        bucket,
        "key",
        cid.to_owned(),
        3,
        None,
        None,
        false,
        None,
        None,
        Utc::now(),
    );
    publish_object(
        db,
        PublicationRequest {
            object,
            tags: vec![ObjectTag::new("cid", cid)],
            policy: crate::pinning::policy::PublicationPolicy {
                tags: vec![ObjectTag::new("cid", cid)],
                leases: vec![],
            },
            object_target: PinTargetSpec {
                cid: cid.to_owned(),
                logical_size: 3,
            },
        },
        &std::collections::BTreeMap::new(),
    )
    .await
    .unwrap();
}

async fn exercise_interleavings(db: &DatabaseConnection) {
    let bucket = format!("snapshot-{}", uuid::Uuid::new_v4());
    crate::store::bucket::create(db, &bucket, None)
        .await
        .unwrap();
    for include_tags in [false, true] {
        for delete in [false, true] {
            publish(db, &bucket, "old").await;
            let meter = QueryMeter::new(db);
            let read = read_snapshot_projected(
                &meter,
                &bucket,
                "key",
                &VersionSelector::Current,
                include_tags,
            );
            let write = async {
                if delete {
                    let guard = crate::store::import::ownership::admit_content_mutation(
                        db,
                        &bucket,
                        "key",
                        None,
                        crate::import::SupersedeReason::DeleteObject,
                        Utc::now(),
                    )
                    .await
                    .unwrap();
                    crate::store::pinning::publication::delete_version_guarded(
                        db,
                        &bucket,
                        "key",
                        VersionSelector::Current,
                        guard,
                        Utc::now(),
                    )
                    .await
                    .unwrap();
                } else {
                    publish(db, &bucket, "new").await;
                }
            };
            let (selected, ()) = tokio::join!(read, write);
            assert_eq!(meter.counts(), (1, 1));
            match selected {
                Ok(snapshot) => {
                    let cid = snapshot.version.object.unwrap().cid;
                    assert!(cid == "old" || (!delete && cid == "new"));
                    assert_eq!(snapshot.residency.unwrap().identity.cid, cid);
                    if include_tags {
                        assert_eq!(snapshot.tags, [ObjectTag::new("cid", cid)]);
                    } else {
                        assert!(snapshot.tags.is_empty());
                    }
                }
                Err(AppError::NoSuchKey(_)) if delete => {}
                Err(error) => panic!("concurrent publication must not look corrupt: {error}"),
            }
            let current = read_snapshot(db, &bucket, "key", &VersionSelector::Current).await;
            if delete {
                assert!(matches!(current, Err(AppError::NoSuchKey(_))));
            } else {
                assert_eq!(current.unwrap().version.object.unwrap().cid, "new");
            }
        }
    }
}

#[tokio::test]
async fn snapshot_keeps_null_history_and_ignores_legacy_flags_for_indexed_versions() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    bucket::create(&db, "versioned", None).await.unwrap();
    publish(&db, "versioned", "old").await;
    let exact_null = VersionSelector::Exact(PublicVersionId::Null);
    assert!(matches!(
        read_snapshot(&db, "versioned", "key", &exact_null).await,
        Err(AppError::InvalidArgument(_))
    ));
    bucket::set_versioning_state(&db, "versioned", BucketVersioningState::Enabled)
        .await
        .unwrap();
    let marker = install_delete_marker(
        &db,
        BucketVersioningState::Enabled,
        "versioned",
        "key",
        Utc::now(),
    )
    .await
    .unwrap();
    let exact_marker = VersionSelector::Exact(PublicVersionId::parse_s3(&marker).unwrap());
    let historical = read_snapshot(&db, "versioned", "key", &exact_null)
        .await
        .unwrap();
    let object = historical.version.object.unwrap();
    assert_eq!(object.cid, "old");
    assert_eq!(historical.tags, [ObjectTag::new("cid", "old")]);
    assert!(!historical.version.is_latest);
    assert_eq!(
        read_snapshot(&db, "versioned", "key", &VersionSelector::Current)
            .await
            .unwrap()
            .version
            .kind,
        VersionKind::DeleteMarker
    );
    db.execute_unprepared(
        "UPDATE objects SET is_latest=TRUE WHERE bucket='versioned' AND key='key'",
    )
    .await
    .unwrap();
    let current = read_snapshot(&db, "versioned", "key", &VersionSelector::Current)
        .await
        .unwrap();
    assert_eq!(current.version.kind, VersionKind::DeleteMarker);
    assert!(
        crate::store::object::list(&db, "versioned", None, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        read_snapshot(&db, "versioned", "key", &exact_marker)
            .await
            .unwrap()
            .version
            .kind,
        VersionKind::DeleteMarker
    );
    assert!(matches!(
        read_snapshot(&db, "versioned", "absent", &exact_marker).await,
        Err(AppError::NoSuchVersion { .. })
    ));
    assert!(matches!(
        read_snapshot(&db, "missing", "key", &exact_marker).await,
        Err(AppError::NoSuchBucket(_))
    ));
}

#[tokio::test]
async fn sqlite_read_snapshot_survives_concurrent_publication() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("snapshot.sqlite").display()
    );
    let mut options = sea_orm::ConnectOptions::new(url);
    options.max_connections(4);
    let db = Database::connect(options).await.unwrap();
    db.execute_unprepared("PRAGMA journal_mode=WAL")
        .await
        .unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), exercise_interleavings(&db))
        .await
        .unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires coordinator-provided IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_read_snapshot_survives_concurrent_publication() {
    let url = std::env::var("IPFS_S3_TEST_POSTGRES_URL").unwrap();
    let admin = Database::connect(&url).await.unwrap();
    let schema = format!("snapshot_{}", uuid::Uuid::new_v4().simple());
    admin
        .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    let mut options = sea_orm::ConnectOptions::new(url);
    options.set_schema_search_path(schema.clone());
    let db = Database::connect(options).await.unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    let reader_db = db.clone();
    let result = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(15), exercise_interleavings(&reader_db))
            .await
            .unwrap();
    })
    .await;
    db.close().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
    admin.close().await.unwrap();
    result.unwrap();
}
