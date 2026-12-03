use chrono::Duration;
use ipfs_s3_gateway::{
    residency::{
        KuboTier, PhysicalVerification, ReferenceReason, ResidencyLocation, StorageClass,
        VerificationState, VersionResidencyIdentity,
    },
    store::{self, residency::*},
};
use sea_orm::{
    ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement, TransactionTrait,
};

async fn current_residency_fixture() -> DatabaseConnection {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    store::run_migrations(&db).await.unwrap();
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared(
        "INSERT INTO buckets (name) VALUES ('bucket');
         INSERT INTO objects (id, bucket, key, cid, size, etag, is_latest) VALUES
             ('old-a', 'bucket', 'alpha', 'QmShared', 11, 'etag-old', FALSE),
             ('current-a', 'bucket', 'alpha', 'QmCurrent', 12, 'etag-current', TRUE),
             ('shared-b', 'bucket', 'beta', 'QmShared', 11, 'etag-shared', TRUE);
         INSERT INTO object_versions
             (id, bucket, key, version_id, kind, object_id, sequence, is_latest,
              lifecycle_age_started_at, became_noncurrent_at, created_at, updated_at) VALUES
             ('version-old', 'bucket', 'alpha', '00000000-0000-4000-8000-000000000001',
              'object', 'old-a', 1, FALSE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
              CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
             ('version-current', 'bucket', 'alpha', NULL, 'object', 'current-a', 2, TRUE,
              CURRENT_TIMESTAMP, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
             ('version-shared', 'bucket', 'beta', '00000000-0000-4000-8000-000000000002',
              'object', 'shared-b', 1, TRUE, CURRENT_TIMESTAMP, NULL,
              CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
             ('marker', 'bucket', 'marker', '00000000-0000-4000-8000-000000000003',
              'delete_marker', NULL, 1, TRUE, CURRENT_TIMESTAMP, NULL,
              CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);",
    )
    .await
    .unwrap();
    for (version, object, cid) in [
        ("version-old", "old-a", "QmShared"),
        ("version-current", "current-a", "QmCurrent"),
        ("version-shared", "shared-b", "QmShared"),
    ] {
        attach_hot_in_transaction(
            &txn,
            &VersionResidencyIdentity::new(version, object, cid),
            &PhysicalVerification::Pending,
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();
    db
}

const TARGET: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";

async fn seed_waiting_ref(db: &DatabaseConnection) {
    db.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "INSERT INTO pin_resources(provider,cid,logical_size,status,action) VALUES ('pinata',$1,11,'waiting','submit')", [TARGET.into()])).await.unwrap();
    db.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "INSERT INTO pin_refs(owner_object_id,provider,cid,source,policy_id,content_mode,expires_at) VALUES ('shared-b','pinata',$1,'manual','policy','decompressed',$2)",
        [TARGET.into(), (chrono::Utc::now() + Duration::hours(1)).timestamp_micros().into()])).await.unwrap();
}

async fn scalar_i64(db: &DatabaseConnection, sql: &str) -> i64 {
    db.query_one(Statement::from_string(DatabaseBackend::Sqlite, sql))
        .await
        .unwrap()
        .unwrap()
        .try_get_by(0)
        .unwrap()
}

#[tokio::test]
async fn quota_delayed_lease_targets_still_protect_only_hot_content() {
    let db = current_residency_fixture().await;
    seed_waiting_ref(&db).await;
    for expired in [false, true] {
        let txn = db.begin().await.unwrap();
        if expired {
            txn.execute_unprepared("UPDATE pin_refs SET expires_at=0")
                .await
                .unwrap();
        }
        let live = u64::from(!expired);
        for (tier, cid, owners, targets) in [
            (KuboTier::Hot, "QmShared", live, 0),
            (KuboTier::Hot, TARGET, 0, live),
            (KuboTier::Cold, "QmShared", 0, 0),
            (KuboTier::Cold, TARGET, 0, 0),
        ] {
            let count = reference_summary_in_transaction(&txn, &ResidencyLocation::new(tier, cid))
                .await
                .unwrap();
            assert_eq!(
                (count.active_lease_owners, count.active_lease_targets),
                (owners, targets)
            );
        }
        txn.commit().await.unwrap();
    }
}

async fn assert_rejected(db: &DatabaseConnection, sql: &str) {
    assert!(
        db.execute_unprepared(sql).await.is_err(),
        "SQLite accepted invalid residency state: {sql}"
    );
}

#[tokio::test]
async fn schema_rejects_markers_invalid_states_and_invalid_owner_shapes() {
    let db = current_residency_fixture().await;

    for sql in [
        "INSERT INTO physical_residencies \
         (tier, cid, verification_state, created_at, updated_at) \
         VALUES ('remote-provider', 'QmInvalidTier', 'pending', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        "INSERT INTO physical_residencies \
         (tier, cid, verification_state, created_at, updated_at) \
         VALUES ('hot', 'QmMissingProof', 'verified', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        "INSERT INTO version_residencies \
         (version_row_id, object_id, primary_tier, storage_class, cid, revision, created_at, updated_at) \
         VALUES ('marker', 'current-a', 'hot', 'STANDARD', 'QmCurrent', 1, \
                 CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        "UPDATE version_residencies SET cid = 'QmShared' \
         WHERE version_row_id = 'version-current'",
        "INSERT INTO residency_references \
         (owner_kind, owner_id, reason, version_row_id, object_id, tier, cid, created_at) \
         VALUES ('version', 'not-the-version', 'retained_version', 'version-current', \
                 'current-a', 'hot', 'QmCurrent', CURRENT_TIMESTAMP)",
        "INSERT INTO residency_references \
         (owner_kind, owner_id, reason, version_row_id, object_id, tier, cid, created_at) \
         VALUES ('transition', '', 'transition_staging', 'version-current', \
                 'current-a', 'hot', 'QmCurrent', CURRENT_TIMESTAMP)",
    ] {
        assert_rejected(&db, sql).await;
    }
}

#[tokio::test]
async fn attach_resolve_release_and_summary_preserve_shared_physical_state() {
    let db = current_residency_fixture().await;
    seed_waiting_ref(&db).await;
    let shared = VersionResidencyIdentity::new("version-old", "old-a", "QmShared");
    let location = ResidencyLocation::new(KuboTier::Hot, "QmShared");

    let txn = db.begin().await.unwrap();
    let resolved = attach_hot_in_transaction(
        &txn,
        &shared,
        &PhysicalVerification::verified("hot-node", "receipt-QmShared"),
    )
    .await
    .unwrap();
    assert_eq!(resolved.storage_class, StorageClass::Standard);
    assert_eq!(resolved.primary, location);
    assert_eq!(
        resolved.physical.verification_state,
        VerificationState::Verified
    );

    assert!(
        attach_transition_hold_in_transaction(
            &txn,
            "transition-1",
            ReferenceReason::TransitionStaging,
            &shared,
            &location,
        )
        .await
        .unwrap()
    );
    assert!(
        !attach_transition_hold_in_transaction(
            &txn,
            "transition-1",
            ReferenceReason::TransitionStaging,
            &shared,
            &location,
        )
        .await
        .unwrap(),
        "hold attach must be idempotent"
    );
    lock_residency_frontier(
        &txn,
        &["version-old".to_owned(), "version-shared".to_owned()],
        std::slice::from_ref(&location),
    )
    .await
    .unwrap();
    let before = reference_summary_in_transaction(&txn, &location)
        .await
        .unwrap();
    assert_eq!(before.retained_versions, 2);
    assert_eq!(before.transition_staging_holds, 1);
    assert_eq!(before.transition_cleanup_holds, 0);
    assert_eq!(before.active_lease_owners, 1);

    assert!(
        release_version_reference_in_transaction(&txn, "version-old")
            .await
            .unwrap()
    );
    assert!(
        !release_version_reference_in_transaction(&txn, "version-old")
            .await
            .unwrap(),
        "release must be idempotent"
    );
    let after = reference_summary_in_transaction(&txn, &location)
        .await
        .unwrap();
    assert_eq!(after.retained_versions, 1);
    assert!(after.has_known_references());
    txn.commit().await.unwrap();

    assert_eq!(
        scalar_i64(
            &db,
            "SELECT COUNT(*) FROM physical_residencies WHERE tier = 'hot' AND cid = 'QmShared'",
        )
        .await,
        1,
        "logical release must never remove physical residency"
    );
    assert_eq!(
        resolve_version_residency(&db, "version-shared")
            .await
            .unwrap()
            .physical
            .verification_state,
        VerificationState::Verified,
        "shared-CID verification is physical, not owned by one version"
    );
}

#[tokio::test]
async fn owner_validation_rejects_marker_mismatch_and_missing_version() {
    let db = current_residency_fixture().await;

    for identity in [
        VersionResidencyIdentity::new("marker", "current-a", "QmCurrent"),
        VersionResidencyIdentity::new("version-current", "old-a", "QmShared"),
        VersionResidencyIdentity::new("missing", "current-a", "QmCurrent"),
    ] {
        let txn = db.begin().await.unwrap();
        assert!(
            attach_hot_in_transaction(&txn, &identity, &PhysicalVerification::Pending)
                .await
                .is_err()
        );
        txn.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn backfill_claim_cursor_is_bounded_fenced_and_does_not_resurrect_deleted_versions() {
    let db = current_residency_fixture().await;

    let claim = claim_residency_backfill(&db, "worker-a", Duration::seconds(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.claim_epoch, 1);
    assert!(
        claim_residency_backfill(&db, "worker-b", Duration::seconds(30))
            .await
            .unwrap()
            .is_none()
    );
    let first = pending_hot_residency_page(&db, claim.cursor.as_ref(), 2)
        .await
        .unwrap();
    assert_eq!(first.items.len(), 2);
    assert!(!first.complete);
    assert!(first.next_cursor.is_some());

    let verify_txn = db.begin().await.unwrap();
    assert!(
        mark_hot_verified_in_transaction(
            &verify_txn,
            &VersionResidencyIdentity::new("version-current", "current-a", "QmCurrent"),
            "hot-node",
            "receipt-current",
        )
        .await
        .unwrap()
    );
    verify_txn.commit().await.unwrap();

    db.execute_unprepared("DELETE FROM object_versions WHERE id = 'version-shared'")
        .await
        .unwrap();
    let stale_verify_txn = db.begin().await.unwrap();
    assert!(
        mark_hot_verified_in_transaction(
            &stale_verify_txn,
            &VersionResidencyIdentity::new("version-shared", "shared-b", "QmShared"),
            "hot-node",
            "receipt-shared",
        )
        .await
        .is_err(),
        "verification writeback must revalidate the surviving immutable owner"
    );
    stale_verify_txn.rollback().await.unwrap();
    let all_remaining = pending_hot_residency_page(&db, None, 100).await.unwrap();
    assert_eq!(
        all_remaining
            .items
            .iter()
            .map(|item| item.identity.version_row_id.as_str())
            .collect::<Vec<_>>(),
        ["version-old"]
    );

    let txn = db.begin().await.unwrap();
    assert!(
        checkpoint_residency_backfill_in_transaction(
            &txn,
            &claim,
            first.next_cursor.as_ref(),
            false,
        )
        .await
        .unwrap()
    );
    txn.commit().await.unwrap();
    let next = claim_residency_backfill(&db, "worker-b", Duration::seconds(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.claim_epoch, 2);
    assert_eq!(next.cursor, first.next_cursor);

    let stale_txn = db.begin().await.unwrap();
    assert!(
        !checkpoint_residency_backfill_in_transaction(
            &stale_txn,
            &claim,
            first.next_cursor.as_ref(),
            false,
        )
        .await
        .unwrap()
    );
    stale_txn.rollback().await.unwrap();
}

#[tokio::test]
async fn two_connections_claim_one_backfill_epoch_without_errors() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("residency-claim.db");
    let url = format!(
        "sqlite://{}?mode=rwc",
        path.display().to_string().replace('\\', "/")
    );
    let first = store::connect_database(&url).await.unwrap();
    store::run_migrations(&first).await.unwrap();
    let second = store::connect_database(&url).await.unwrap();

    let (left, right) = tokio::join!(
        claim_residency_backfill(&first, "worker-a", Duration::seconds(30)),
        claim_residency_backfill(&second, "worker-b", Duration::seconds(30)),
    );
    let claims = [left.unwrap(), right.unwrap()];
    assert_eq!(claims.iter().filter(|claim| claim.is_some()).count(), 1);
    assert_eq!(
        claims
            .iter()
            .flatten()
            .map(|claim| claim.claim_epoch)
            .collect::<Vec<_>>(),
        [1]
    );
}
