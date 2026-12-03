use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection,
    EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, Statement, TransactionTrait,
};

use super::*;
use crate::{
    error::AppError,
    import::{ImportSource, SupersedeReason},
    lifecycle::{
        actions::{
            LifecycleAdmissionResult, admit_lifecycle_expiration, execute_lifecycle_delete_guarded,
        },
        model::{
            GuardedLifecycleExecutionResult, LifecycleActionKind, MultipartUploadTargetIdentity,
            VersionTargetIdentity,
        },
    },
    pinning::{
        config::{LeaseDuration, ProviderLimitMap, ProviderLimits, ProviderMode},
        policy::{LeaseIntent, LeaseSource, PublicationPolicy},
        tags::{ContentMode, ObjectTag},
    },
    store::{
        database_clock::database_now,
        entities::{
            import_destination, import_job, import_job_result, import_job_target, lifecycle_action,
            object, object_tag, object_version,
        },
        import::{
            jobs::{NewImportJob, claim_due},
            ownership::{
                ExpectedImportTarget, ImportPublicationGuard, admit_content_mutation,
                claim_extracted_target, complete_standard_mutation_in_transaction, submit,
            },
        },
        multipart::{self, CommitCompletedUploadError},
        object_version::{BucketVersioningState, PublicVersionId, VersionKind, VersionSelector},
    },
};

mod bucket_quota;
mod delete_lock_tests;
mod hot_receipt_tests;
mod publication_lease_tests;
pub(super) mod zip_fixture;

fn limits() -> ProviderLimitMap {
    ProviderLimitMap::from([
        (
            "pinata".to_owned(),
            ProviderLimits {
                priority: 1,
                max_bytes: 1_000,
                max_pins: 100,
                enabled: true,
            },
        ),
        (
            "filebase".to_owned(),
            ProviderLimits {
                priority: 2,
                max_bytes: 1_000,
                max_pins: 100,
                enabled: true,
            },
        ),
    ])
}

#[tokio::test]
async fn zip_duplicate_entry_location_preserves_last_entry_wins() {
    let db = setup().await;
    let archive = request(
        object("archive", "archive.zip", "bafy-archive", 7),
        vec![],
        vec![],
    );

    zip_fixture::publish(
        &db,
        ZipPublicationRequest {
            archive,
            entries: vec![
                object("z-first", "same.txt", "bafy-first", 1),
                object("a-second", "same.txt", "bafy-second", 2),
            ],
        },
        &limits(),
    )
    .await
    .unwrap();

    let latest = crate::store::object::get_latest(&db, "bucket", "same.txt")
        .await
        .unwrap();
    assert_eq!(
        (latest.id.as_str(), latest.cid.as_str()),
        ("a-second", fixture_cid("bafy-second").as_str())
    );
}

fn duration() -> LeaseDuration {
    LeaseDuration::parse("1h").unwrap()
}

fn tag(key: &str, value: &str) -> ObjectTag {
    ObjectTag::new(key, value)
}

fn intent(
    source: LeaseSource,
    provider_mode: ProviderMode,
    providers: &[&str],
    content_mode: ContentMode,
) -> LeaseIntent {
    LeaseIntent {
        source,
        policy_id: "policy:test".to_owned(),
        provider_mode,
        providers: providers
            .iter()
            .map(|provider| (*provider).to_owned())
            .collect(),
        content_mode,
        duration: duration(),
    }
}

fn fixture_cid(label: &str) -> String {
    let hash = cid::multihash::Multihash::<64>::wrap(0, label.as_bytes()).unwrap();
    cid::Cid::new_v1(0x55, hash).to_string()
}

fn object(id: &str, key: &str, cid: &str, logical_size: i64) -> PublicationObject {
    PublicationObject::from_put(
        id.to_owned(),
        "bucket",
        key,
        if cid.starts_with("bafy-") {
            fixture_cid(cid)
        } else {
            cid.to_owned()
        },
        logical_size,
        Some("application/octet-stream".to_owned()),
        Some(serde_json::json!({"fixture": true})),
        false,
        None,
        None,
        Utc::now(),
    )
}

fn request(
    object: PublicationObject,
    tags: Vec<ObjectTag>,
    leases: Vec<LeaseIntent>,
) -> PublicationRequest {
    let object_target = PinTargetSpec {
        cid: object.cid.clone(),
        logical_size: object.logical_size,
    };
    PublicationRequest {
        object,
        tags: tags.clone(),
        policy: PublicationPolicy { tags, leases },
        object_target,
    }
}

fn automatic_and_manual_request(id: &str, key: &str, cid: &str) -> PublicationRequest {
    request(
        object(id, key, cid, 7),
        vec![
            tag("team", "storage"),
            tag("ipfs-s3:pin", "true"),
            tag("ipfs-s3:duration", "1h"),
        ],
        vec![
            intent(
                LeaseSource::Automatic,
                ProviderMode::All,
                &["filebase", "pinata"],
                ContentMode::Object,
            ),
            intent(
                LeaseSource::Manual,
                ProviderMode::One,
                &["filebase", "pinata"],
                ContentMode::Object,
            ),
        ],
    )
}

async fn setup() -> DatabaseConnection {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.execute_unprepared("PRAGMA foreign_keys = ON")
        .await
        .unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    crate::store::bucket::create(&db, "bucket", None)
        .await
        .unwrap();
    db
}

#[tokio::test]
async fn decided_publication_binds_skipped_snapshot_to_exact_version_atomically() {
    use crate::config::OptionalPinControlMode;
    use crate::pinning::{
        config::ValidatedPinningConfig,
        decision::{DecisionEffect, DecisionOrigin},
        policy::{PinPolicyEvaluator, PublicationContext},
    };
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let config =
        ValidatedPinningConfig::from_raw(&crate::config::PinningConfig::default(), |_| None)
            .unwrap();
    let evaluator = PinPolicyEvaluator::with_mode(&config, OptionalPinControlMode::Warn);
    let tags = vec![
        tag("ipfs-s3:pin", "true"),
        tag("opaque-user-tag", "private-value"),
    ];
    let (policy, decision) = evaluator
        .evaluate_publication_decision(
            PublicationContext {
                bucket: "bucket",
                key: "key",
                tags: &tags,
                is_decompress_zip: false,
            },
            DecisionOrigin::new("principal-1", "request-1"),
        )
        .unwrap();
    let mut publication = request(
        object("decided-id", "key", "bafy-decided", 7),
        tags.clone(),
        vec![],
    );
    publication.policy = policy;
    let result = publish_decided_object(
        &db,
        publication,
        DecidedPublish {
            decision: &decision,
            config: &config,
            mode: OptionalPinControlMode::Warn,
            limits: &limits(),
        },
    )
    .await
    .unwrap();
    let version = versions_for(&db, "key").await.remove(0);
    assert_eq!(
        version.object_id.as_deref(),
        Some(result.object_id.as_str())
    );
    let persisted = crate::store::pinning::decision::read_for_version(&db, &version.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted, decision);
    assert_eq!(persisted.effect, DecisionEffect::Skipped);
    let raw = serde_json::to_string(&persisted).unwrap();
    assert!(!raw.contains("private-value"));
    assert_eq!(sql_count(&db, "SELECT COUNT(*) n FROM pin_refs").await, 0);
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) n FROM pin_resources").await,
        0
    );
    assert!(
        decision
            .replay_policy(vec![tag("ipfs-s3:pin", "false")])
            .is_err()
    );

    let mut wrong_upload = request(
        object("wrong-upload", "key", "bafy-other", 7),
        tags.clone(),
        vec![],
    );
    wrong_upload.policy = decision.replay_policy(tags.clone()).unwrap();
    let target = MultipartUploadTargetIdentity {
        bucket: "bucket".into(),
        key: "key".into(),
        upload_id: "different-upload".into(),
        initiated_at: Utc::now(),
    };
    assert!(matches!(
        publish_decided_completed_upload(
            &db,
            &target,
            wrong_upload,
            None,
            DecidedPublish {
                decision: &decision,
                config: &config,
                mode: OptionalPinControlMode::Warn,
                limits: &limits()
            },
        )
        .await,
        Err(CommitCompletedUploadError::RolledBack { .. })
    ));

    // Reusing the captured control revision for a second version fails *after*
    // inserting the object/version: the entire transaction must roll back.
    let mut bad = request(
        object("rolled-back", "other", "bafy-other", 7),
        tags,
        vec![],
    );
    bad.policy = crate::pinning::policy::PublicationPolicy {
        tags: bad.tags.clone(),
        leases: vec![],
    };
    assert!(
        publish_decided_object(
            &db,
            bad,
            DecidedPublish {
                decision: &decision,
                config: &config,
                mode: OptionalPinControlMode::Warn,
                limits: &limits(),
            }
        )
        .await
        .is_err()
    );
    assert!(versions_for(&db, "other").await.is_empty());
    assert!(
        object::Entity::find_by_id("rolled-back")
            .one(&db)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn captured_skip_never_becomes_a_new_pin_when_provider_is_added() {
    use crate::config::{OptionalPinControlMode, PinningConfig, PolicyConfig, ProviderConfig};
    use crate::pinning::{
        config::ValidatedPinningConfig,
        decision::DecisionOrigin,
        policy::{PinPolicyEvaluator, PublicationContext},
    };
    let db = setup().await;
    let first = ValidatedPinningConfig::from_raw(&PinningConfig::default(), |_| None).unwrap();
    let tags = vec![tag("ipfs-s3:pin", "true")];
    let (_, captured) = PinPolicyEvaluator::with_mode(&first, OptionalPinControlMode::Warn)
        .evaluate_publication_decision(
            PublicationContext {
                bucket: "bucket",
                key: "late",
                tags: &tags,
                is_decompress_zip: false,
            },
            DecisionOrigin::new("principal", "initial-request"),
        )
        .unwrap();
    let configured = PinningConfig {
        providers: vec![ProviderConfig {
            name: "pinata".into(),
            kind: "noop".into(),
            token_env: None,
            endpoint: None,
            api: None,
            strategy: None,
            upload_endpoint: None,
            cluster: None,
            enabled: true,
            priority: 1,
            max_bytes: 1_000,
            max_pins: 100,
            requests_per_second: None,
        }],
        policies: vec![PolicyConfig {
            bucket: "bucket".into(),
            prefix: String::new(),
            trigger: "request".into(),
            provider_mode: "one".into(),
            providers: vec!["pinata".into()],
            default_duration: "1h".into(),
            max_duration: "24h".into(),
            allow_decompressed: false,
        }],
        ..PinningConfig::default()
    };
    let after = ValidatedPinningConfig::from_raw(&configured, |_| None).unwrap();
    let policy = captured.replay_policy(tags.clone()).unwrap();
    let mut publication = request(object("late-id", "late", "bafy-late", 7), tags, vec![]);
    publication.policy = policy;
    publish_decided_object(
        &db,
        publication,
        DecidedPublish {
            decision: &captured,
            config: &after,
            mode: OptionalPinControlMode::Warn,
            limits: &limits(),
        },
    )
    .await
    .unwrap();
    assert_eq!(sql_count(&db, "SELECT COUNT(*) n FROM pin_refs").await, 0);
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) n FROM pin_resources").await,
        0
    );

    let tags = vec![tag("ipfs-s3:pin", "true")];
    let (accepted_policy, accepted) =
        PinPolicyEvaluator::with_mode(&after, OptionalPinControlMode::Warn)
            .evaluate_publication_decision(
                PublicationContext {
                    bucket: "bucket",
                    key: "other",
                    tags: &tags,
                    is_decompress_zip: false,
                },
                DecisionOrigin::new("principal", "second-request"),
            )
            .unwrap();
    let mut publication = request(
        object("accepted-id", "other", "bafy-accepted", 7),
        tags,
        vec![],
    );
    publication.policy = accepted_policy;
    publish_decided_object(
        &db,
        publication.clone(),
        DecidedPublish {
            decision: &accepted,
            config: &after,
            mode: OptionalPinControlMode::Warn,
            limits: &limits(),
        },
    )
    .await
    .unwrap();
    assert_eq!(sql_count(&db, "SELECT COUNT(*) n FROM pin_refs").await, 1);
    let version = versions_for(&db, "other").await.remove(0);
    assert_eq!(
        crate::store::pinning::decision::read_for_version(&db, &version.id)
            .await
            .unwrap(),
        Some(accepted.clone())
    );
    let mut attempted = publication;
    attempted.object.id = "drift-attempt".into();
    attempted.object.key = "drift".into();
    let mut changed_config = configured;
    changed_config.providers[0].priority = 2;
    let changed = ValidatedPinningConfig::from_raw(&changed_config, |_| None).unwrap();
    let error = publish_decided_object(
        &db,
        attempted,
        DecidedPublish {
            decision: &accepted,
            config: &changed,
            mode: OptionalPinControlMode::Warn,
            limits: &limits(),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("revision"));
    assert!(versions_for(&db, "drift").await.is_empty());
}

async fn setup_file_backed(name: &str) -> (tempfile::TempDir, DatabaseConnection) {
    let directory = tempfile::tempdir().unwrap();
    let database_path = directory.path().join(name);
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        database_path.display().to_string().replace('\\', "/")
    );
    let mut options = ConnectOptions::new(database_url);
    options.max_connections(4).min_connections(2);
    crate::store::apply_sqlite_busy_timeout(&mut options);
    let db = Database::connect(options).await.unwrap();
    db.execute_unprepared("PRAGMA foreign_keys = ON")
        .await
        .unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    crate::store::bucket::create(&db, "bucket", None)
        .await
        .unwrap();
    (directory, db)
}

async fn setup_independent_file_backed(
    name: &str,
) -> (tempfile::TempDir, DatabaseConnection, DatabaseConnection) {
    let directory = tempfile::tempdir().unwrap();
    let database_path = directory.path().join(name);
    let database_url = format!(
        "sqlite://{}?mode=rwc",
        database_path.display().to_string().replace('\\', "/")
    );
    let first = crate::store::connect_database(&database_url).await.unwrap();
    first
        .execute_unprepared("PRAGMA foreign_keys = ON")
        .await
        .unwrap();
    crate::store::run_migrations(&first).await.unwrap();
    crate::store::bucket::create(&first, "bucket", None)
        .await
        .unwrap();
    let second = crate::store::connect_database(&database_url).await.unwrap();
    second
        .execute_unprepared("PRAGMA foreign_keys = ON")
        .await
        .unwrap();
    (directory, first, second)
}

async fn set_versioning(db: &DatabaseConnection, state: BucketVersioningState) {
    crate::store::bucket::set_versioning_state(db, "bucket", state)
        .await
        .unwrap();
}

async fn versions_for(db: &DatabaseConnection, key: &str) -> Vec<object_version::Model> {
    object_version::Entity::find()
        .filter(object_version::Column::Bucket.eq("bucket"))
        .filter(object_version::Column::Key.eq(key))
        .order_by_asc(object_version::Column::Sequence)
        .all(db)
        .await
        .unwrap()
}

async fn guarded_delete(
    db: &DatabaseConnection,
    key: &str,
    selector: VersionSelector,
    now: chrono::DateTime<Utc>,
) -> AppResult<crate::store::object_version::DeleteVersionResult> {
    let guard =
        admit_content_mutation(db, "bucket", key, None, SupersedeReason::DeleteObject, now).await?;
    delete_version_guarded(db, "bucket", key, selector, guard, now).await
}

async fn assert_version_projection_agrees(db: &DatabaseConnection, key: &str) {
    let versions = versions_for(db, key).await;
    assert_eq!(
        versions.iter().filter(|version| version.is_latest).count(),
        1
    );
    assert!(
        versions
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    let latest = versions.iter().find(|version| version.is_latest).unwrap();
    match latest.object_id.as_deref() {
        Some(object_id) => assert_eq!(
            crate::store::object::get_latest(db, "bucket", key)
                .await
                .unwrap()
                .id,
            object_id
        ),
        None => assert!(matches!(
            crate::store::object::get_latest(db, "bucket", key).await,
            Err(AppError::NoSuchKey(_))
        )),
    }
}

fn lifecycle_target(version: &object_version::Model) -> VersionTargetIdentity {
    VersionTargetIdentity {
        bucket: version.bucket.clone(),
        key: version.key.clone(),
        version_row_id: version.id.clone(),
        public_version_id: match version.version_id.as_deref() {
            Some(version_id) => PublicVersionId::parse_s3(version_id).unwrap(),
            None => PublicVersionId::Null,
        },
        kind: match version.kind.as_str() {
            "object" => VersionKind::Object,
            "delete_marker" => VersionKind::DeleteMarker,
            kind => panic!("unexpected version kind {kind}"),
        },
        object_id: version.object_id.clone(),
        sequence: version.sequence,
    }
}

async fn lifecycle_action_snapshot(db: &DatabaseConnection) -> Vec<lifecycle_action::Model> {
    lifecycle_action::Entity::find()
        .order_by_asc(lifecycle_action::Column::Id)
        .all(db)
        .await
        .unwrap()
}

async fn execute_lifecycle_current_expiration(
    db: &DatabaseConnection,
    target: &VersionTargetIdentity,
    action_kind: LifecycleActionKind,
    now: DateTime<Utc>,
) -> AppResult<GuardedLifecycleExecutionResult> {
    let guard = match admit_lifecycle_expiration(db, target, "publication-test", 1, now).await? {
        LifecycleAdmissionResult::Admitted(guard) => guard,
        LifecycleAdmissionResult::Stale => return Ok(GuardedLifecycleExecutionResult::Stale),
        LifecycleAdmissionResult::Temporary | LifecycleAdmissionResult::Dependency => {
            return Err(AppError::Database(
                "lifecycle admission is temporarily unavailable".to_owned(),
            ));
        }
    };
    let txn = db.begin().await?;
    let result = execute_lifecycle_delete_guarded(&txn, target, action_kind, &guard, now).await;
    match result {
        Ok(result) => {
            if result == GuardedLifecycleExecutionResult::Stale {
                complete_standard_mutation_in_transaction(&txn, &guard, now).await?;
            }
            txn.commit().await?;
            Ok(result)
        }
        Err(error) => {
            txn.rollback().await?;
            Err(error)
        }
    }
}

#[tokio::test]
async fn lifecycle_current_expiration_applies_each_current_versioning_state() {
    let db = setup().await;
    db.execute_unprepared("UPDATE buckets SET quota_bytes=100 WHERE name='bucket'")
        .await
        .unwrap();

    publish_object(
        &db,
        automatic_and_manual_request("unversioned-current", "unversioned", "bafy-shared"),
        &limits(),
    )
    .await
    .unwrap();
    publish_object(
        &db,
        automatic_and_manual_request("shared-other", "shared", "bafy-shared"),
        &limits(),
    )
    .await
    .unwrap();
    let unversioned_target = lifecycle_target(&versions_for(&db, "unversioned").await.remove(0));
    let actions_before = lifecycle_action_snapshot(&db).await;
    let now = database_now(&db).await.unwrap();
    assert_eq!(
        execute_lifecycle_current_expiration(
            &db,
            &unversioned_target,
            LifecycleActionKind::ExpireCurrent,
            now,
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Applied(
            crate::store::object_version::DeleteVersionResult {
                version_id: None,
                deleted_delete_marker: false,
                created_delete_marker: false,
            }
        )
    );
    assert_eq!(
        sql_count(&db, "SELECT used_bytes n FROM buckets WHERE name='bucket'").await,
        7
    );
    assert!(versions_for(&db, "unversioned").await.is_empty());
    assert!(matches!(
        crate::store::object::get_latest(&db, "bucket", "unversioned").await,
        Err(AppError::NoSuchKey(_))
    ));
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("unversioned-current"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert!(
        targets_for_object(&db, "unversioned-current")
            .await
            .is_empty()
    );
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "shared")
            .await
            .unwrap()
            .id,
        "shared-other"
    );
    assert!(targets_for_object(&db, "shared-other").await.len() == 3);
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);

    set_versioning(&db, BucketVersioningState::Enabled).await;
    let mut enabled_historical =
        automatic_and_manual_request("enabled-sse-s3", "enabled", "bafy-enabled-historical");
    enabled_historical.object.encrypted = true;
    enabled_historical.object.key_wrap = Some("wrapped-enabled-key".to_owned());
    publish_object(&db, enabled_historical, &limits())
        .await
        .unwrap();
    let mut enabled_current =
        automatic_and_manual_request("enabled-sse-c", "enabled", "bafy-enabled-current");
    enabled_current.object.encrypted = true;
    enabled_current.object.sse_c_key_fingerprint = Some("sse-c-fingerprint".to_owned());
    publish_object(&db, enabled_current, &limits())
        .await
        .unwrap();
    let enabled_target = lifecycle_target(
        versions_for(&db, "enabled")
            .await
            .iter()
            .find(|version| version.is_latest)
            .unwrap(),
    );
    let actions_before = lifecycle_action_snapshot(&db).await;
    let now = database_now(&db).await.unwrap();
    assert!(matches!(
        execute_lifecycle_current_expiration(
            &db,
            &enabled_target,
            LifecycleActionKind::ExpireCurrent,
            now,
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Applied(ref result)
            if result.created_delete_marker && !result.deleted_delete_marker
    ));
    let enabled = versions_for(&db, "enabled").await;
    assert_eq!(enabled.len(), 3);
    let demoted = enabled
        .iter()
        .find(|version| version.id == enabled_target.version_row_id)
        .unwrap();
    assert!(!demoted.is_latest);
    assert_eq!(demoted.became_noncurrent_at, Some(now));
    let marker = enabled.iter().find(|version| version.is_latest).unwrap();
    assert_eq!(marker.kind, "delete_marker");
    assert!(matches!(
        marker.version_id.as_deref().map(PublicVersionId::parse_s3),
        Some(Ok(PublicVersionId::Opaque(_)))
    ));
    let retained = crate::store::object::get_by_id(&db, "enabled-sse-s3")
        .await
        .unwrap();
    assert_eq!(retained.key_wrap.as_deref(), Some("wrapped-enabled-key"));
    let demoted_object = crate::store::object::get_by_id(&db, "enabled-sse-c")
        .await
        .unwrap();
    assert_eq!(
        demoted_object.sse_c_key_fingerprint.as_deref(),
        Some("sse-c-fingerprint")
    );
    for object_id in ["enabled-sse-s3", "enabled-sse-c"] {
        assert_eq!(
            object_tag::Entity::find()
                .filter(object_tag::Column::ObjectId.eq(object_id))
                .count(&db)
                .await
                .unwrap(),
            3
        );
        assert!(targets_for_object(&db, object_id).await.len() == 3);
    }
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);

    publish_object(
        &db,
        automatic_and_manual_request("suspended-opaque", "suspended", "bafy-suspended-opaque"),
        &limits(),
    )
    .await
    .unwrap();
    set_versioning(&db, BucketVersioningState::Suspended).await;
    let mut suspended_current =
        automatic_and_manual_request("suspended-sse-c", "suspended", "bafy-suspended-current");
    suspended_current.object.encrypted = true;
    suspended_current.object.sse_c_key_fingerprint = Some("suspended-sse-c".to_owned());
    publish_object(&db, suspended_current, &limits())
        .await
        .unwrap();
    let suspended_target = lifecycle_target(
        versions_for(&db, "suspended")
            .await
            .iter()
            .find(|version| version.is_latest)
            .unwrap(),
    );
    let actions_before = lifecycle_action_snapshot(&db).await;
    let now = database_now(&db).await.unwrap();
    assert!(matches!(
        execute_lifecycle_current_expiration(
            &db,
            &suspended_target,
            LifecycleActionKind::ExpireCurrent,
            now,
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Applied(ref result)
            if result.created_delete_marker && result.version_id.as_deref() == Some("null")
    ));
    let suspended = versions_for(&db, "suspended").await;
    assert_eq!(suspended.len(), 2);
    let suspended_marker = suspended.iter().find(|version| version.is_latest).unwrap();
    assert_eq!(suspended_marker.kind, "delete_marker");
    assert!(suspended_marker.version_id.is_none());
    let suspended_retained = suspended.iter().find(|version| !version.is_latest).unwrap();
    assert_eq!(
        suspended_retained.object_id.as_deref(),
        Some("suspended-opaque")
    );
    assert_eq!(
        crate::store::object::get_by_id(&db, "suspended-sse-c")
            .await
            .unwrap()
            .sse_c_key_fingerprint
            .as_deref(),
        Some("suspended-sse-c")
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("suspended-sse-c"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert!(targets_for_object(&db, "suspended-sse-c").await.is_empty());
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("suspended-opaque"))
            .count(&db)
            .await
            .unwrap(),
        3
    );
    assert!(targets_for_object(&db, "suspended-opaque").await.len() == 3);
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);
}

#[tokio::test]
async fn lifecycle_current_expiration_rejects_stale_targets_without_action_writes() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    publish_object(
        &db,
        request(
            object("stale-first", "stale", "bafy-stale-first", 7),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    let target = lifecycle_target(
        versions_for(&db, "stale")
            .await
            .iter()
            .find(|version| version.is_latest)
            .unwrap(),
    );

    let mut stale_targets = Vec::new();
    let mut row_id = target.clone();
    row_id.version_row_id = uuid::Uuid::new_v4().to_string();
    stale_targets.push(row_id);
    let mut public_id = target.clone();
    public_id.public_version_id = PublicVersionId::Opaque(uuid::Uuid::new_v4().to_string());
    stale_targets.push(public_id);
    let mut kind = target.clone();
    kind.kind = VersionKind::DeleteMarker;
    kind.object_id = None;
    stale_targets.push(kind);
    let mut object_id = target.clone();
    object_id.object_id = Some("other-object".to_owned());
    stale_targets.push(object_id);
    let mut sequence = target.clone();
    sequence.sequence += 1;
    stale_targets.push(sequence);

    for stale_target in stale_targets {
        let actions_before = lifecycle_action_snapshot(&db).await;
        assert_eq!(
            execute_lifecycle_current_expiration(
                &db,
                &stale_target,
                LifecycleActionKind::ExpireCurrent,
                database_now(&db).await.unwrap(),
            )
            .await
            .unwrap(),
            GuardedLifecycleExecutionResult::Stale
        );
        assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);
    }

    publish_object(
        &db,
        request(
            object("stale-second", "stale", "bafy-stale-second", 9),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    let actions_before = lifecycle_action_snapshot(&db).await;
    assert_eq!(
        execute_lifecycle_current_expiration(
            &db,
            &target,
            LifecycleActionKind::ExpireCurrent,
            database_now(&db).await.unwrap(),
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Stale
    );
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);

    let current = lifecycle_target(
        versions_for(&db, "stale")
            .await
            .iter()
            .find(|version| version.is_latest)
            .unwrap(),
    );
    let actions_before = lifecycle_action_snapshot(&db).await;
    assert_eq!(
        execute_lifecycle_current_expiration(
            &db,
            &current,
            LifecycleActionKind::ExpireNoncurrent,
            database_now(&db).await.unwrap(),
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Stale,
        "a current target cannot satisfy exact noncurrent expiration"
    );
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);

    publish_object(
        &db,
        request(
            object("missing-target", "missing", "bafy-missing", 7),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    let missing_target = lifecycle_target(&versions_for(&db, "missing").await.remove(0));
    object_version::Entity::delete_by_id(missing_target.version_row_id.clone())
        .exec(&db)
        .await
        .unwrap();
    let actions_before = lifecycle_action_snapshot(&db).await;
    assert_eq!(
        execute_lifecycle_current_expiration(
            &db,
            &missing_target,
            LifecycleActionKind::ExpireCurrent,
            database_now(&db).await.unwrap(),
        )
        .await
        .unwrap(),
        GuardedLifecycleExecutionResult::Stale
    );
    assert_eq!(lifecycle_action_snapshot(&db).await, actions_before);
}

#[tokio::test]
async fn lifecycle_timestamp_publication_demotion_and_promotion_use_database_time() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let supplied_historical_time = Utc::now() - chrono::Duration::days(30);

    let mut first = object(
        "lifecycle-time-first",
        "lifecycle-time-key",
        "bafy-time-first",
        7,
    );
    first.created_at = supplied_historical_time;
    let first_version_id = publish_object(&db, request(first, vec![], vec![]), &limits())
        .await
        .unwrap()
        .version_id
        .unwrap();

    let mut second = object(
        "lifecycle-time-second",
        "lifecycle-time-key",
        "bafy-time-second",
        9,
    );
    second.created_at = supplied_historical_time;
    let second_version_id = publish_object(&db, request(second, vec![], vec![]), &limits())
        .await
        .unwrap()
        .version_id
        .unwrap();

    let inserted = object::Entity::find_by_id("lifecycle-time-second")
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let versions = versions_for(&db, "lifecycle-time-key").await;
    let first = versions
        .iter()
        .find(|version| version.version_id.as_deref() == Some(first_version_id.as_str()))
        .unwrap();
    let second = versions
        .iter()
        .find(|version| version.version_id.as_deref() == Some(second_version_id.as_str()))
        .unwrap();

    assert_ne!(inserted.created_at, supplied_historical_time);
    assert_eq!(inserted.created_at, second.created_at);
    assert_eq!(second.created_at, second.lifecycle_age_started_at);
    assert_eq!(first.became_noncurrent_at, Some(second.created_at));
    assert_eq!(first.updated_at, second.created_at);
    assert!(second.is_latest);
    assert_eq!(second.became_noncurrent_at, None);

    db.execute_unprepared(
        "UPDATE object_versions SET became_noncurrent_at = '2020-01-01T00:00:00Z' \
         WHERE id = 'lifecycle-time-first'",
    )
    .await
    .unwrap();
    let guard = admit_content_mutation(
        &db,
        "bucket",
        "lifecycle-time-key",
        None,
        SupersedeReason::DeleteObject,
        Utc::now(),
    )
    .await
    .unwrap();
    delete_version_guarded(
        &db,
        "bucket",
        "lifecycle-time-key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&second_version_id).unwrap()),
        guard,
        Utc::now(),
    )
    .await
    .unwrap();

    let promoted = versions_for(&db, "lifecycle-time-key")
        .await
        .into_iter()
        .find(|version| version.is_latest)
        .unwrap();
    assert_eq!(promoted.object_id.as_deref(), Some("lifecycle-time-first"));
    assert_eq!(promoted.became_noncurrent_at, None);
}

#[tokio::test]
async fn sqlite_parallel_publish_delete_tag_has_one_latest_and_no_null_leak() {
    let (_directory, first, second) =
        setup_independent_file_backed("versioning-contention.sqlite").await;
    set_versioning(&first, BucketVersioningState::Enabled).await;

    let start = Arc::new(tokio::sync::Barrier::new(3));
    let publish = |db: DatabaseConnection,
                   start: Arc<tokio::sync::Barrier>,
                   id: &'static str,
                   cid: &'static str| {
        tokio::spawn(async move {
            start.wait().await;
            publish_object(
                &db,
                automatic_and_manual_request(id, "enabled-race", cid),
                &limits(),
            )
            .await
        })
    };
    let mut first_publish = publish(
        first.clone(),
        start.clone(),
        "enabled-first",
        "bafy-enabled-first",
    );
    let mut second_publish = publish(
        second.clone(),
        start.clone(),
        "enabled-second",
        "bafy-enabled-second",
    );
    start.wait().await;
    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        (&mut first_publish).await.unwrap().unwrap();
        (&mut second_publish).await.unwrap().unwrap();
    })
    .await;
    completed.expect("parallel Enabled publications must finish within the retry bound");

    let enabled = versions_for(&first, "enabled-race").await;
    assert_eq!(enabled.len(), 2);
    assert_eq!(
        enabled
            .iter()
            .map(|version| version.sequence)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_version_projection_agrees(&first, "enabled-race").await;
    for object_id in ["enabled-first", "enabled-second"] {
        assert_eq!(
            object_tag::Entity::find()
                .filter(object_tag::Column::ObjectId.eq(object_id))
                .count(&first)
                .await
                .unwrap(),
            3
        );
        assert!(targets_for_object(&first, object_id).await.len() == 3);
    }

    let current = enabled.iter().find(|version| version.is_latest).unwrap();
    let current_owner = current.object_id.clone().unwrap();
    let current_version_id = current.version_id.clone().unwrap();
    let delete_guard = admit_content_mutation(
        &first,
        "bucket",
        "enabled-race",
        None,
        SupersedeReason::DeleteObject,
        Utc::now(),
    )
    .await
    .unwrap();
    let start = Arc::new(tokio::sync::Barrier::new(3));
    let tag_update = {
        let db = first.clone();
        let start = start.clone();
        let current_owner = current_owner.clone();
        tokio::spawn(async move {
            start.wait().await;
            crate::store::pinning::tags::replace_object_tags(
                &db,
                &current_owner,
                &[
                    tag("team", "retained-after-delete"),
                    tag("ipfs-s3:pin", "true"),
                    tag("ipfs-s3:duration", "1h"),
                ],
            )
            .await
        })
    };
    let simple_delete = {
        let db = second.clone();
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            delete_version_guarded(
                &db,
                "bucket",
                "enabled-race",
                VersionSelector::Current,
                delete_guard,
                Utc::now(),
            )
            .await
        })
    };
    start.wait().await;
    let simple_result = tokio::time::timeout(Duration::from_secs(10), async {
        tag_update.await.unwrap().unwrap();
        simple_delete.await.unwrap().unwrap()
    })
    .await
    .expect("tag replacement and simple delete must serialize without deadlock");
    assert!(simple_result.created_delete_marker);
    let after_simple_delete = versions_for(&first, "enabled-race").await;
    assert_eq!(after_simple_delete.len(), 3);
    assert_eq!(
        after_simple_delete
            .iter()
            .filter(|version| version.is_latest)
            .count(),
        1
    );
    assert_eq!(
        after_simple_delete
            .iter()
            .find(|version| version.is_latest)
            .unwrap()
            .kind,
        "delete_marker"
    );
    assert_eq!(
        crate::store::pinning::tags::list_object_tags(&first, &current_owner)
            .await
            .unwrap(),
        vec![
            tag("ipfs-s3:duration", "1h"),
            tag("ipfs-s3:pin", "true"),
            tag("team", "retained-after-delete"),
        ]
    );
    assert!(targets_for_object(&first, &current_owner).await.len() == 3);

    let exact_guard = admit_content_mutation(
        &first,
        "bucket",
        "enabled-race",
        None,
        SupersedeReason::DeleteObject,
        Utc::now(),
    )
    .await
    .unwrap();
    delete_version_guarded(
        &second,
        "bucket",
        "enabled-race",
        VersionSelector::Exact(PublicVersionId::parse_s3(&current_version_id).unwrap()),
        exact_guard,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq(&current_owner))
            .count(&first)
            .await
            .unwrap(),
        0
    );
    assert!(targets_for_object(&first, &current_owner).await.is_empty());

    set_versioning(&first, BucketVersioningState::Suspended).await;
    let start = Arc::new(tokio::sync::Barrier::new(3));
    let first_publish = {
        let db = first.clone();
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            publish_object(
                &db,
                automatic_and_manual_request(
                    "suspended-first",
                    "suspended-race",
                    "bafy-suspended-first",
                ),
                &limits(),
            )
            .await
        })
    };
    let second_publish = {
        let db = second.clone();
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            publish_object(
                &db,
                automatic_and_manual_request(
                    "suspended-second",
                    "suspended-race",
                    "bafy-suspended-second",
                ),
                &limits(),
            )
            .await
        })
    };
    start.wait().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        first_publish.await.unwrap().unwrap();
        second_publish.await.unwrap().unwrap();
    })
    .await
    .expect("parallel Suspended publications must finish within the retry bound");

    let suspended = versions_for(&first, "suspended-race").await;
    assert_eq!(suspended.len(), 1);
    assert_eq!(suspended[0].sequence, 2);
    assert!(suspended[0].version_id.is_none());
    assert!(suspended[0].is_latest);
    assert_version_projection_agrees(&first, "suspended-race").await;
    let winner = suspended[0].object_id.as_deref().unwrap();
    let loser = if winner == "suspended-first" {
        "suspended-second"
    } else {
        "suspended-first"
    };
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq(loser))
            .count(&first)
            .await
            .unwrap(),
        0
    );
    assert!(targets_for_object(&first, loser).await.is_empty());

    crate::store::pinning::tags::replace_object_tags(
        &second,
        winner,
        &[
            tag("team", "immutable-owner"),
            tag("ipfs-s3:pin", "true"),
            tag("ipfs-s3:duration", "1h"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        crate::store::pinning::tags::list_object_tags(&first, winner)
            .await
            .unwrap(),
        vec![
            tag("ipfs-s3:duration", "1h"),
            tag("ipfs-s3:pin", "true"),
            tag("team", "immutable-owner"),
        ]
    );
}

#[tokio::test]
async fn stale_import_cannot_resurrect_after_delete() {
    let (_directory, first, second) =
        setup_independent_file_backed("stale-import-delete.sqlite").await;
    let now = Utc::now();
    let claim = claimed_import(&first, "stale-delete-job", "stale-key", now).await;
    let destination =
        import_destination::Entity::find_by_id(("bucket".to_owned(), "stale-key".to_owned()))
            .one(&first)
            .await
            .unwrap()
            .unwrap();
    let guard = ImportPublicationGuard {
        job_id: claim.job_id,
        worker_id: claim.worker_id,
        claim_epoch: claim.claim_epoch,
        targets: vec![ExpectedImportTarget {
            bucket: "bucket".to_owned(),
            key: "stale-key".to_owned(),
            generation: destination.generation,
        }],
    };
    let ready = Arc::new(tokio::sync::Barrier::new(2));
    let worker_ready = ready.clone();
    let (release, released) = tokio::sync::oneshot::channel();
    let stale_worker = tokio::spawn(async move {
        worker_ready.wait().await;
        released.await.unwrap();
        publish_import_object(
            &second,
            request(
                object("stale-after-delete", "stale-key", "bafy-stale-delete", 7),
                vec![],
                vec![],
            ),
            guard,
            vec![],
            now,
            &limits(),
        )
        .await
    });

    ready.wait().await;
    let _superseding_guard = admit_content_mutation(
        &first,
        "bucket",
        "stale-key",
        None,
        SupersedeReason::PutObject,
        now,
    )
    .await
    .unwrap();
    crate::store::bucket::delete(&first, "bucket")
        .await
        .unwrap();
    release.send(()).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(10), stale_worker)
        .await
        .expect("stale import must finish without waiting on a deleted bucket")
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        AppError::NoSuchBucket(_) | AppError::StaleImportOwnership
    ));
    assert!(
        !crate::store::bucket::exists(&first, "bucket")
            .await
            .unwrap()
    );
    assert_eq!(
        object::Entity::find_by_id("stale-after-delete")
            .count(&first)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        object_version::Entity::find().count(&first).await.unwrap(),
        0
    );
}

#[tokio::test]
async fn sqlite_publication_waits_for_existing_writer_before_starting_read_snapshot() {
    let (_directory, db) = setup_file_backed("publication-write-intent.sqlite").await;
    let blocker = db.begin().await.unwrap();
    blocker
        .execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "UPDATE buckets SET owner = owner WHERE name = 'bucket'",
        ))
        .await
        .unwrap();

    let publication = request(
        object(
            "write-intent-publication",
            "write-intent-key",
            "bafy-write-intent",
            7,
        ),
        vec![],
        vec![],
    );
    let provider_limits = limits();
    let (published, ()) = tokio::join!(publish_object(&db, publication, &provider_limits), async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        blocker.rollback().await.unwrap();
    },);
    assert!(
        published.is_ok(),
        "publication should wait for the existing writer: {published:?}"
    );

    let latest = crate::store::object::get_latest(&db, "bucket", "write-intent-key")
        .await
        .unwrap();
    assert_eq!(
        (latest.id.as_str(), latest.cid.as_str(), latest.is_latest),
        (
            "write-intent-publication",
            fixture_cid("bafy-write-intent").as_str(),
            false
        )
    );
}

async fn seed_upload(
    db: &DatabaseConnection,
    upload_id: &str,
    key: &str,
) -> MultipartUploadTargetIdentity {
    multipart::create_upload(
        db,
        upload_id,
        &format!("encryption-{upload_id}"),
        "bucket",
        key,
        "none",
        None,
        None,
        Some("application/octet-stream"),
        None,
        &[],
        None,
        true,
    )
    .await
    .unwrap();
    multipart::upsert_part(db, upload_id, 1, "bafy-part", 3, "bafy-part")
        .await
        .unwrap();
    let upload = multipart::get_upload(db, upload_id).await.unwrap();
    MultipartUploadTargetIdentity {
        bucket: upload.bucket,
        key: upload.key,
        upload_id: upload.upload_id,
        initiated_at: upload.created_at,
    }
}

async fn rows<T>(db: &DatabaseConnection) -> u64
where
    T: EntityTrait + 'static,
    T::Model: Send + Sync,
{
    T::find().count(db).await.unwrap()
}

pub(super) async fn sql_count(db: &DatabaseConnection, sql: &str) -> u64 {
    db.query_one(Statement::from_string(db.get_database_backend(), sql))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("", "n")
        .unwrap() as u64
}

async fn targets_for_object(
    db: &DatabaseConnection,
    owner: &str,
) -> Vec<(String, String, String, i64)> {
    db.query_all(Statement::from_sql_and_values(db.get_database_backend(),
        "SELECT provider, cid, source, expires_at FROM pin_refs WHERE owner_object_id=$1 ORDER BY provider,cid,source", [owner.into()])).await.unwrap().into_iter().map(|row| (
        row.try_get("", "provider").unwrap(),row.try_get("", "cid").unwrap(),row.try_get("", "source").unwrap(),row.try_get("", "expires_at").unwrap()
    )).collect()
}
async fn assert_no_publication_rows(db: &DatabaseConnection) {
    assert_eq!(rows::<object::Entity>(db).await, 0);
    assert_eq!(rows::<object_version::Entity>(db).await, 0);
    assert_eq!(rows::<object_tag::Entity>(db).await, 0);
    assert_eq!(sql_count(db, "SELECT COUNT(*) n FROM pin_refs").await, 0);
    assert_eq!(
        sql_count(db, "SELECT COUNT(*) n FROM pin_resources").await,
        0
    );
}

#[tokio::test]
async fn unversioned_publication_replaces_hidden_null_and_ends_displaced_lease() {
    let db = setup().await;
    let first = publish_object(
        &db,
        automatic_and_manual_request("unversioned-old", "key", "bafy-old"),
        &limits(),
    )
    .await
    .unwrap();
    assert_eq!(first.version_id, None);

    let second = publish_object(
        &db,
        request(
            object("unversioned-new", "key", "bafy-new", 9),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();

    assert_eq!(second.version_id, None);
    let versions = versions_for(&db, "key").await;
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].version_id, None);
    assert_eq!(versions[0].object_id.as_deref(), Some("unversioned-new"));
    assert!(versions[0].is_latest);
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        "unversioned-new"
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("unversioned-old"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert!(targets_for_object(&db, "unversioned-old").await.is_empty());

    db.execute_unprepared("INSERT INTO hot_unpin_buckets VALUES ('bucket')")
        .await
        .unwrap();
    let displaced_cid = fixture_cid("bafy-new");
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO hot_unpin_candidates(bucket,cid,available_at) VALUES ('bucket',$1,4102444800)",
        [displaced_cid.into()],
    ))
    .await
    .unwrap();
    publish_object(
        &db,
        request(object("third", "key", "bafy-third", 5), vec![], vec![]),
        &limits(),
    )
    .await
    .unwrap();
    assert!(crate::store::hot_unpin::has_due(&db).await.unwrap());
}

#[tokio::test]
async fn enabled_publication_retains_prior_version_tags_and_lease() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let first = publish_object(
        &db,
        automatic_and_manual_request("enabled-old", "key", "bafy-old"),
        &limits(),
    )
    .await
    .unwrap();
    let first_version = first.version_id.unwrap();
    uuid::Uuid::parse_str(&first_version).unwrap();

    let second = publish_object(
        &db,
        request(object("enabled-new", "key", "bafy-new", 9), vec![], vec![]),
        &limits(),
    )
    .await
    .unwrap();
    let second_version = second.version_id.unwrap();
    uuid::Uuid::parse_str(&second_version).unwrap();
    assert_ne!(first_version, second_version);

    let versions = versions_for(&db, "key").await;
    assert_eq!(versions.len(), 2);
    assert_eq!(
        versions[0].version_id.as_deref(),
        Some(first_version.as_str())
    );
    assert!(!versions[0].is_latest);
    assert_eq!(
        versions[1].version_id.as_deref(),
        Some(second_version.as_str())
    );
    assert!(versions[1].is_latest);
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("enabled-old"))
            .count(&db)
            .await
            .unwrap(),
        3
    );
    assert_eq!(targets_for_object(&db, "enabled-old").await.len(), 3);
}

#[tokio::test]
async fn suspended_publication_replaces_null_and_ends_only_displaced_null_lease() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    publish_object(
        &db,
        automatic_and_manual_request("opaque-old", "key", "bafy-opaque-old"),
        &limits(),
    )
    .await
    .unwrap();

    set_versioning(&db, BucketVersioningState::Suspended).await;
    let null = publish_object(
        &db,
        automatic_and_manual_request("null-old", "key", "bafy-null-old"),
        &limits(),
    )
    .await
    .unwrap();
    assert_eq!(null.version_id.as_deref(), Some("null"));

    set_versioning(&db, BucketVersioningState::Enabled).await;
    publish_object(
        &db,
        automatic_and_manual_request("opaque-current", "key", "bafy-opaque-current"),
        &limits(),
    )
    .await
    .unwrap();
    set_versioning(&db, BucketVersioningState::Suspended).await;
    let replacement = publish_object(
        &db,
        request(
            object("null-new", "key", "bafy-null-new", 11),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();

    assert_eq!(replacement.version_id.as_deref(), Some("null"));
    let versions = versions_for(&db, "key").await;
    assert_eq!(versions.len(), 3);
    assert_eq!(
        versions
            .iter()
            .filter(|version| version.version_id.is_none())
            .count(),
        1
    );
    assert_eq!(
        versions
            .iter()
            .find(|version| version.version_id.is_none())
            .and_then(|version| version.object_id.as_deref()),
        Some("null-new")
    );
    for retained_id in ["opaque-old", "opaque-current"] {
        assert!(targets_for_object(&db, retained_id).await.len() == 3);
    }
    assert!(targets_for_object(&db, "null-old").await.is_empty());
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("null-old"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("opaque-current"))
            .count(&db)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn publication_rollback_preserves_versions_tags_and_refs() {
    let db = setup().await;
    publish_object(
        &db,
        automatic_and_manual_request("rollback-old", "key", "bafy-old"),
        &limits(),
    )
    .await
    .unwrap();
    let before_versions = versions_for(&db, "key").await;
    let before_counts = publication_row_counts(&db).await;
    db.execute_unprepared(
        "CREATE TRIGGER fail_new_pin_job BEFORE INSERT ON pin_resources \
         BEGIN SELECT RAISE(FAIL, 'forced new pin job failure'); END;",
    )
    .await
    .unwrap();

    let error = publish_object(
        &db,
        automatic_and_manual_request("rollback-new", "key", "bafy-new"),
        &limits(),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, AppError::Database(_)));
    assert_eq!(versions_for(&db, "key").await, before_versions);
    assert_eq!(publication_row_counts(&db).await, before_counts);
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        "rollback-old"
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("rollback-old"))
            .count(&db)
            .await
            .unwrap(),
        3
    );
    assert!(targets_for_object(&db, "rollback-old").await.len() == 3);
}

#[tokio::test]
async fn stale_standard_and_import_guards_publish_no_version() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let now = Utc::now();
    let stale_standard = admit_content_mutation(
        &db,
        "bucket",
        "standard-key",
        None,
        SupersedeReason::PutObject,
        now,
    )
    .await
    .unwrap();
    publish_import_winner(&db, "standard-winner", "standard-key", "bafy-winner", now).await;
    let winner_versions = versions_for(&db, "standard-key").await;

    let standard_error = publish_standard_object(
        &db,
        request(
            object("stale-standard", "standard-key", "bafy-stale", 7),
            vec![],
            vec![],
        ),
        stale_standard,
        &limits(),
    )
    .await
    .unwrap_err();
    assert!(matches!(standard_error, AppError::StaleContentMutation));
    assert_eq!(versions_for(&db, "standard-key").await, winner_versions);

    let claim = claimed_import(&db, "stale-import-job", "import-key", now).await;
    let import_error = publish_import_object(
        &db,
        request(
            object("stale-import", "import-key", "bafy-stale-import", 7),
            vec![],
            vec![],
        ),
        ImportPublicationGuard {
            job_id: claim.job_id,
            worker_id: claim.worker_id,
            claim_epoch: claim.claim_epoch,
            targets: vec![ExpectedImportTarget {
                bucket: "bucket".to_owned(),
                key: "import-key".to_owned(),
                generation: 2,
            }],
        },
        vec![],
        now,
        &limits(),
    )
    .await
    .unwrap_err();
    assert!(matches!(import_error, AppError::StaleImportOwnership));
    assert!(versions_for(&db, "import-key").await.is_empty());
}

#[tokio::test]
async fn zip_archive_and_entries_share_one_atomic_version_transition() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    db.execute_unprepared(
        "CREATE TRIGGER fail_zip_entry BEFORE INSERT ON objects \
         WHEN NEW.id = 'atomic-entry-b' \
         BEGIN SELECT RAISE(FAIL, 'forced ZIP entry failure'); END;",
    )
    .await
    .unwrap();
    let publication = ZipPublicationRequest {
        archive: request(
            object("atomic-archive", "archive.zip", "bafy-archive", 7),
            vec![],
            vec![],
        ),
        entries: vec![
            object("atomic-entry-a", "out/a.txt", "bafy-a", 3),
            object("atomic-entry-b", "out/b.txt", "bafy-b", 4),
        ],
    };
    let admitted = zip_fixture::direct(&db, &publication.archive, "out/").await;

    assert!(matches!(
        admitted.publish(&db, publication.clone(), &limits()).await,
        Err(AppError::Database(_))
    ));
    assert_no_publication_rows(&db).await;

    db.execute_unprepared("DROP TRIGGER fail_zip_entry")
        .await
        .unwrap();
    // The existing standard wrapper releases a failed attempt's guard. This
    // second producer call owns a fresh native admission, not a stale guard.
    let admitted = zip_fixture::direct(&db, &publication.archive, "out/").await;
    let result = admitted.publish(&db, publication, &limits()).await.unwrap();
    let archive_version = result.version_id.unwrap();
    uuid::Uuid::parse_str(&archive_version).unwrap();
    for (key, object_id) in [
        ("archive.zip", "atomic-archive"),
        ("out/a.txt", "atomic-entry-a"),
        ("out/b.txt", "atomic-entry-b"),
    ] {
        let versions = versions_for(&db, key).await;
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].object_id.as_deref(), Some(object_id));
        assert!(versions[0].version_id.is_some());
        assert!(versions[0].is_latest);
    }
    assert_eq!(
        versions_for(&db, "archive.zip").await[0]
            .version_id
            .as_deref(),
        Some(archive_version.as_str())
    );
}

#[tokio::test]
async fn exact_content_delete_ends_only_selected_internal_owner() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let selected = publish_object(
        &db,
        automatic_and_manual_request("exact-selected", "key", "bafy-selected"),
        &limits(),
    )
    .await
    .unwrap()
    .version_id
    .unwrap();
    let retained = publish_object(
        &db,
        automatic_and_manual_request("exact-retained", "key", "bafy-retained"),
        &limits(),
    )
    .await
    .unwrap()
    .version_id
    .unwrap();

    let result = guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&selected).unwrap()),
        Utc::now(),
    )
    .await
    .unwrap();

    assert_eq!(result.version_id.as_deref(), Some(selected.as_str()));
    assert!(!result.deleted_delete_marker);
    assert!(!result.created_delete_marker);
    let versions = versions_for(&db, "key").await;
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].version_id.as_deref(), Some(retained.as_str()));
    assert!(versions[0].is_latest);
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        "exact-retained"
    );
    assert!(targets_for_object(&db, "exact-selected").await.is_empty());
    assert!(targets_for_object(&db, "exact-retained").await.len() == 3);
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("exact-selected"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("exact-retained"))
            .count(&db)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn exact_marker_delete_has_no_lease_work() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    publish_object(
        &db,
        automatic_and_manual_request("marker-owner", "key", "bafy-marker-owner"),
        &limits(),
    )
    .await
    .unwrap();
    let marker = guarded_delete(&db, "key", VersionSelector::Current, Utc::now())
        .await
        .unwrap()
        .version_id
        .unwrap();
    let refs_before = targets_for_object(&db, "marker-owner").await;

    let result = guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&marker).unwrap()),
        Utc::now(),
    )
    .await
    .unwrap();

    assert_eq!(result.version_id.as_deref(), Some(marker.as_str()));
    assert!(result.deleted_delete_marker);
    assert!(!result.created_delete_marker);
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        "marker-owner"
    );
    assert_eq!(targets_for_object(&db, "marker-owner").await, refs_before);
}

#[tokio::test]
async fn exact_latest_delete_promotes_next_object_or_marker() {
    let db = setup().await;
    db.execute_unprepared(
        "INSERT INTO hot_unpin_buckets VALUES ('bucket');
        CREATE TRIGGER reject_latest_flag_update BEFORE UPDATE OF is_latest ON objects
        BEGIN SELECT RAISE(ABORT, 'indexed paths must not update legacy flags'); END",
    )
    .await
    .unwrap();
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let base = publish_object(
        &db,
        request(
            object("promotion-base", "key", "bafy-base", 7),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap()
    .version_id
    .unwrap();
    let marker = guarded_delete(&db, "key", VersionSelector::Current, Utc::now())
        .await
        .unwrap()
        .version_id
        .unwrap();
    let latest = publish_object(
        &db,
        request(
            object("promotion-latest", "key", "bafy-latest", 9),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap()
    .version_id
    .unwrap();

    guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&latest).unwrap()),
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(matches!(
        crate::store::object::get_latest(&db, "bucket", "key").await,
        Err(AppError::NoSuchKey(_))
    ));
    let queued = db
        .query_all(Statement::from_string(
            db.get_database_backend(),
            "SELECT cid FROM hot_unpin_candidates",
        ))
        .await
        .unwrap();
    assert_eq!(
        queued
            .iter()
            .map(|r| r.try_get::<String>("", "cid").unwrap())
            .collect::<Vec<_>>(),
        [fixture_cid("bafy-latest")]
    );
    let promoted_marker = versions_for(&db, "key")
        .await
        .into_iter()
        .find(|version| version.is_latest)
        .unwrap();
    assert_eq!(promoted_marker.kind, "delete_marker");
    assert_eq!(promoted_marker.version_id.as_deref(), Some(marker.as_str()));

    guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&marker).unwrap()),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        "promotion-base"
    );
    let promoted_object = versions_for(&db, "key")
        .await
        .into_iter()
        .find(|version| version.is_latest)
        .unwrap();
    assert_eq!(promoted_object.kind, "object");
    assert_eq!(promoted_object.version_id.as_deref(), Some(base.as_str()));
}

#[tokio::test]
async fn first_indexed_publication_retires_only_the_covered_legacy_current() {
    let db = setup().await;
    db.execute_unprepared(
        "INSERT INTO objects(id,bucket,key,cid,size,etag,is_latest) VALUES
         ('legacy-old','bucket','key','old',7,'old',TRUE),
         ('legacy-hidden','bucket','hidden','hidden',7,'hidden',FALSE),
         ('legacy-kept','bucket','kept','kept',7,'kept',TRUE)",
    )
    .await
    .unwrap();
    let list = crate::store::object::list(&db, "bucket", None, None, 10)
        .await
        .unwrap();
    assert_eq!(
        list.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["legacy-kept", "legacy-old"]
    );
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let latest = publish_object(
        &db,
        request(object("indexed", "key", "bafy-indexed", 9), vec![], vec![]),
        &limits(),
    )
    .await
    .unwrap()
    .version_id
    .unwrap();
    let current = crate::store::object::get_latest(&db, "bucket", "key")
        .await
        .unwrap();
    assert_eq!(current.id, "indexed");
    let first_page = crate::store::object::list(&db, "bucket", Some("k"), None, 1)
        .await
        .unwrap();
    assert_eq!(first_page[0].id, "legacy-kept");
    let next_page =
        crate::store::object::list(&db, "bucket", Some("k"), Some(&first_page[0].key), 1)
            .await
            .unwrap();
    assert_eq!(next_page[0].id, "indexed");
    guarded_delete(
        &db,
        "key",
        VersionSelector::Exact(PublicVersionId::parse_s3(&latest).unwrap()),
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(matches!(
        crate::store::object::get_latest(&db, "bucket", "key").await,
        Err(AppError::NoSuchKey(_))
    ));
    let list = crate::store::object::list(&db, "bucket", None, None, 10)
        .await
        .unwrap();
    assert_eq!(
        list.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["legacy-kept"]
    );
}

#[tokio::test]
async fn authorized_delete_uses_displaced_null_tags_without_superseding_on_denial() {
    let db = setup().await;
    set_versioning(&db, BucketVersioningState::Enabled).await;
    set_versioning(&db, BucketVersioningState::Suspended).await;
    let null_tags = vec![tag("deletable", "no")];
    publish_object(
        &db,
        request(
            object("null-content", "key", "bafy-null", 7),
            null_tags.clone(),
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    set_versioning(&db, BucketVersioningState::Enabled).await;
    let allow_tags = vec![tag("deletable", "yes")];
    publish_object(
        &db,
        request(
            object("current-content", "key", "bafy-current", 7),
            allow_tags.clone(),
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    set_versioning(&db, BucketVersioningState::Suspended).await;
    let now = Utc::now();
    let put_guard =
        admit_content_mutation(&db, "bucket", "key", None, SupersedeReason::PutObject, now)
            .await
            .unwrap();
    let authorize = |tags: &[ObjectTag]| {
        if tags == allow_tags.as_slice() {
            Ok(())
        } else {
            Err(AppError::AccessDenied("not deletable".to_owned()))
        }
    };
    let version_rows = versions_for(&db, "key").await;
    let denied = delete_version_with_admission(
        &db,
        "bucket",
        "key",
        VersionSelector::Current,
        Some(authorize),
        now,
    )
    .await;
    assert!(matches!(denied, Err(AppError::AccessDenied(_))));
    assert_eq!(versions_for(&db, "key").await, version_rows);
    let destination =
        import_destination::Entity::find_by_id(("bucket".to_owned(), "key".to_owned()))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        destination.mutation_id.as_deref(),
        Some(put_guard.mutation_id.as_str())
    );

    tags::replace_object_tags(&db, "null-content", &allow_tags)
        .await
        .unwrap();
    let deleted = delete_version_with_admission(
        &db,
        "bucket",
        "key",
        VersionSelector::Current,
        Some(authorize),
        now,
    )
    .await
    .unwrap();
    assert!(deleted.created_delete_marker);
    assert_eq!(deleted.version_id.as_deref(), Some("null"));
    assert!(
        tags::list_object_tags(&db, "null-content")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        tags::list_object_tags(&db, "current-content")
            .await
            .unwrap(),
        allow_tags
    );
}

fn import_request(id: &str, key: &str, decompress_prefix: Option<&str>) -> NewImportJob {
    NewImportJob {
        id: id.to_owned(),
        bucket: "bucket".to_owned(),
        key: key.to_owned(),
        source: ImportSource::Cid(
            "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku".to_owned(),
        ),
        request_fingerprint: format!("sha256:{id}"),
        client_token: None,
        object_content_type: Some("application/octet-stream".to_owned()),
        metadata: HashMap::new(),
        tags: vec![tag("fixture", "true")],
        decompress_prefix: decompress_prefix.map(str::to_owned),
    }
}

async fn claimed_import(
    db: &DatabaseConnection,
    id: &str,
    key: &str,
    now: chrono::DateTime<Utc>,
) -> crate::import::ImportClaim {
    submit(db, import_request(id, key, None), now)
        .await
        .unwrap();
    claim_due(
        db,
        "import-worker",
        now,
        now + chrono::Duration::seconds(30),
        1,
    )
    .await
    .unwrap()
    .pop()
    .unwrap()
    .claim
}

async fn publish_import_winner(
    db: &DatabaseConnection,
    job_id: &str,
    key: &str,
    cid: &str,
    now: chrono::DateTime<Utc>,
) {
    let claim = claimed_import(db, job_id, key, now).await;
    let destination = import_destination::Entity::find_by_id(("bucket".to_owned(), key.to_owned()))
        .one(db)
        .await
        .unwrap()
        .unwrap();
    publish_import_object(
        db,
        request(
            object(&format!("{job_id}-object"), key, cid, 7),
            vec![],
            vec![],
        ),
        ImportPublicationGuard {
            job_id: claim.job_id,
            worker_id: claim.worker_id,
            claim_epoch: claim.claim_epoch,
            targets: vec![ExpectedImportTarget {
                bucket: "bucket".to_owned(),
                key: key.to_owned(),
                generation: destination.generation,
            }],
        },
        vec![],
        now,
        &limits(),
    )
    .await
    .unwrap();
}

async fn publication_row_counts(db: &DatabaseConnection) -> [u64; 4] {
    [
        rows::<object::Entity>(db).await,
        rows::<object_tag::Entity>(db).await,
        sql_count(db, "SELECT COUNT(*) n FROM pin_refs").await,
        sql_count(db, "SELECT COUNT(*) n FROM pin_resources").await,
    ]
}

#[tokio::test]
async fn newer_exact_import_fences_older_prefix_publication_without_side_effects() {
    let db = setup().await;
    let now = Utc::now();
    let guard = crate::store::import::ownership::admit_content_and_prefix_mutation(
        &db,
        "bucket",
        "archive.zip",
        "literal%_/Case/",
        SupersedeReason::DecompressZip,
        now,
    )
    .await
    .unwrap();
    let admitted = zip_fixture::with_guard(
        &db,
        &automatic_and_manual_request("stale-archive", "archive.zip", "bafy-stale-archive"),
        "literal%_/Case/",
        &guard,
    )
    .await;
    publish_import_winner(
        &db,
        "newer-prefix-winner",
        "literal%_/Case/file.txt",
        "bafy-newer-prefix",
        now,
    )
    .await;
    let rows_after_import = publication_row_counts(&db).await;

    let error = admitted
        .publish(
            &db,
            ZipPublicationRequest {
                archive: automatic_and_manual_request(
                    "stale-archive",
                    "archive.zip",
                    "bafy-stale-archive",
                ),
                entries: vec![object(
                    "stale-entry",
                    "literal%_/Case/file.txt",
                    "bafy-stale-entry",
                    3,
                )],
            },
            &limits(),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, AppError::StaleContentMutation));
    assert_eq!(publication_row_counts(&db).await, rows_after_import);
    assert!(
        crate::store::object::get_latest(&db, "bucket", "archive.zip")
            .await
            .is_err()
    );
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "literal%_/Case/file.txt")
            .await
            .unwrap()
            .cid,
        fixture_cid("bafy-newer-prefix")
    );
}

#[tokio::test]
async fn newer_overlapping_prefix_fences_older_prefix_even_if_newer_never_publishes() {
    let db = setup().await;
    let now = Utc::now();
    let old_guard = crate::store::import::ownership::admit_content_and_prefix_mutation(
        &db,
        "bucket",
        "older.zip",
        "literal%_/Case/",
        SupersedeReason::DecompressZip,
        now,
    )
    .await
    .unwrap();
    let admitted = zip_fixture::with_guard(
        &db,
        &request(
            object("stale-archive", "older.zip", "bafy-stale-archive", 7),
            vec![],
            vec![],
        ),
        "literal%_/Case/",
        &old_guard,
    )
    .await;
    let _new_guard = crate::store::import::ownership::admit_content_and_prefix_mutation(
        &db,
        "bucket",
        "newer.zip",
        "literal%_/Case/nested/",
        SupersedeReason::DecompressZip,
        now,
    )
    .await
    .unwrap();

    let error = admitted
        .publish(
            &db,
            ZipPublicationRequest {
                archive: request(
                    object("stale-archive", "older.zip", "bafy-stale-archive", 7),
                    vec![],
                    vec![],
                ),
                entries: vec![object(
                    "stale-entry",
                    "literal%_/Case/file.txt",
                    "bafy-stale-entry",
                    3,
                )],
            },
            &limits(),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, AppError::StaleContentMutation));
    assert_no_publication_rows(&db).await;
}

#[tokio::test]
async fn guarded_import_publication_completes_and_releases_ownership() {
    let db = setup().await;
    let now = Utc::now();
    let claim = claimed_import(&db, "job", "key", now).await;
    let result = publish_import_object(
        &db,
        request(
            object("published", "key", "bafy-published", 7),
            vec![],
            vec![],
        ),
        ImportPublicationGuard {
            job_id: claim.job_id.clone(),
            worker_id: claim.worker_id.clone(),
            claim_epoch: claim.claim_epoch,
            targets: vec![ExpectedImportTarget {
                bucket: "bucket".to_owned(),
                key: "key".to_owned(),
                generation: 1,
            }],
        },
        vec![import_job_result::ActiveModel {
            job_id: Set("wrong-job-id-is-overwritten".to_owned()),
            sequence: Set(0),
            key: Set("key".to_owned()),
            cid: Set(Some("bafy-published".to_owned())),
            size: Set(Some(7)),
            error_code: Set(None),
            error_message: Set(None),
        }],
        now,
        &limits(),
    )
    .await
    .unwrap();
    assert_eq!(result.object_id, "published");
    let job = import_job::Entity::find_by_id("job".to_owned())
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            job.state.as_str(),
            job.final_cid.as_deref(),
            job.logical_size
        ),
        (
            "completed",
            Some(fixture_cid("bafy-published").as_str()),
            Some(7)
        )
    );
    let destination = crate::store::entities::import_destination::Entity::find_by_id((
        "bucket".to_owned(),
        "key".to_owned(),
    ))
    .one(&db)
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (destination.generation, destination.owner_job_id),
        (1, None)
    );
    assert_eq!(
        import_job_target::Entity::find()
            .filter(import_job_target::Column::JobId.eq("job"))
            .count(&db)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        import_job_result::Entity::find()
            .filter(import_job_result::Column::JobId.eq("job"))
            .count(&db)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn lost_import_zip_target_rolls_back_archive_entries_results_and_leases() {
    let db = setup().await;
    let now = Utc::now();
    let archive = automatic_and_manual_request("archive-object", "archive.zip", "bafy-archive");
    let (admitted, claim) =
        zip_fixture::claimed_import(&db, "zip-job", &archive, "out/", now).await;
    let entry_generation = claim_extracted_target(&db, &claim, "bucket", "out/file.txt", now)
        .await
        .unwrap();
    import_job_target::Entity::delete_by_id((
        "zip-job".to_owned(),
        "bucket".to_owned(),
        "out/file.txt".to_owned(),
    ))
    .exec(&db)
    .await
    .unwrap();
    let guard = ImportPublicationGuard {
        job_id: claim.job_id.clone(),
        worker_id: claim.worker_id.clone(),
        claim_epoch: claim.claim_epoch,
        targets: vec![
            ExpectedImportTarget {
                bucket: "bucket".to_owned(),
                key: "archive.zip".to_owned(),
                generation: 1,
            },
            ExpectedImportTarget {
                bucket: "bucket".to_owned(),
                key: "out/file.txt".to_owned(),
                generation: entry_generation,
            },
        ],
    };
    let error = admitted
        .publish_import(
            &db,
            ZipPublicationRequest {
                archive,
                entries: vec![object("entry-object", "out/file.txt", "bafy-entry", 3)],
            },
            guard,
            vec![import_job_result::ActiveModel {
                job_id: Set("zip-job".to_owned()),
                sequence: Set(0),
                key: Set("out/file.txt".to_owned()),
                cid: Set(Some("bafy-entry".to_owned())),
                size: Set(Some(3)),
                error_code: Set(None),
                error_message: Set(None),
            }],
            now,
            &limits(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::StaleImportOwnership));
    assert_no_publication_rows(&db).await;
    assert_eq!(
        import_job_result::Entity::find().count(&db).await.unwrap(),
        0
    );
}

#[tokio::test]
async fn expired_attempt_cannot_publish_after_reclaim() {
    let db = setup().await;
    let now = Utc::now();
    let first = claimed_import(&db, "job", "key", now).await;
    let second = claim_due(
        &db,
        "replacement-worker",
        now + chrono::Duration::seconds(30),
        now + chrono::Duration::seconds(60),
        1,
    )
    .await
    .unwrap()
    .pop()
    .unwrap()
    .claim;
    assert_eq!(second.claim_epoch, first.claim_epoch + 1);
    let stale_guard = ImportPublicationGuard {
        job_id: first.job_id.clone(),
        worker_id: first.worker_id.clone(),
        claim_epoch: first.claim_epoch,
        targets: vec![ExpectedImportTarget {
            bucket: "bucket".to_owned(),
            key: "key".to_owned(),
            generation: 1,
        }],
    };
    let error = publish_import_object(
        &db,
        request(
            object("published", "key", "bafy-published", 7),
            vec![],
            vec![],
        ),
        stale_guard,
        vec![],
        now + chrono::Duration::seconds(30),
        &limits(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, AppError::StaleImportOwnership));
    assert_no_publication_rows(&db).await;
    let job = import_job::Entity::find_by_id("job".to_owned())
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            job.state.as_str(),
            job.locked_by.as_deref(),
            job.claim_epoch
        ),
        ("running", Some("replacement-worker"), second.claim_epoch)
    );
}

#[tokio::test]
async fn publication_atomically_commits_object_tags_refs_and_resources() {
    let db = setup().await;
    let result = publish_object(
        &db,
        automatic_and_manual_request("object-1", "key", "bafy-one"),
        &limits(),
    )
    .await
    .unwrap();

    assert_eq!(result.object_id, "object-1");
    assert_eq!(
        crate::store::object::get_latest(&db, "bucket", "key")
            .await
            .unwrap()
            .id,
        result.object_id
    );
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq(&result.object_id))
            .count(&db)
            .await
            .unwrap(),
        3
    );
    let refs = targets_for_object(&db, &result.object_id).await;
    assert_eq!(refs.len(), 3);
    assert!(
        refs.iter()
            .all(|(_, cid, _, expiry)| cid == &fixture_cid("bafy-one")
                && *expiry > Utc::now().timestamp_micros())
    );
    assert_eq!(
        sql_count(
            &db,
            "SELECT COUNT(*) n FROM pin_resources WHERE action='submit'"
        )
        .await,
        2
    );
}
#[tokio::test]
async fn completed_publication_after_abort_rolls_back_without_object_version() {
    let (_directory, abort_db, completion_db) =
        setup_independent_file_backed("completed-publication-abort-wins.sqlite").await;
    let upload_target = seed_upload(&abort_db, "abort-wins", "root.bin").await;
    let abort_transaction = abort_db.begin().await.unwrap();
    lock_bucket_for_ownership(&abort_transaction, "bucket")
        .await
        .unwrap();

    let completion_target = upload_target.clone();
    let completion = tokio::spawn(async move {
        let mut completed = object("aborted-completion", "root.bin", "bafy-aborted", 7);
        completed.multipart = true;
        publish_completed_upload(
            &completion_db,
            &completion_target,
            request(completed, vec![], vec![]),
            &limits(),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !completion.is_finished(),
        "completion must wait for the bucket lock held by abort"
    );

    assert!(matches!(
        multipart::abort_exact_incomplete_upload_in_transaction(
            &abort_transaction,
            &upload_target,
        )
        .await
        .unwrap(),
        multipart::AbortExactIncompleteUploadResult::Applied
    ));
    abort_transaction.commit().await.unwrap();

    let error = tokio::time::timeout(Duration::from_secs(10), completion)
        .await
        .expect("completion must observe the committed abort")
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        CommitCompletedUploadError::RolledBack {
            source: AppError::NoSuchUpload(ref upload_id),
            ..
        } if upload_id == "abort-wins"
    ));
    assert_eq!(
        object::Entity::find_by_id("aborted-completion")
            .count(&abort_db)
            .await
            .unwrap(),
        0
    );
    assert!(versions_for(&abort_db, "root.bin").await.is_empty());
    assert!(
        multipart::get_upload(&abort_db, "abort-wins")
            .await
            .is_err()
    );
    assert!(
        multipart::list_parts(&abort_db, "abort-wins")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn completed_publication_winner_removes_the_exact_upload() {
    let (_directory, first, second) =
        setup_independent_file_backed("completed-publication-wins.sqlite").await;
    let retained_target = seed_upload(&first, "retained-upload", "other.bin").await;
    let mut archive = object(
        "completion-winner-archive",
        "archive.zip",
        "bafy-winner-archive",
        7,
    );
    archive.multipart = true;
    let mut publication = ZipPublicationRequest {
        archive: request(archive, vec![], vec![]),
        entries: vec![object(
            "completion-winner-entry",
            "out/file.txt",
            "bafy-winner-entry",
            3,
        )],
    };
    let (admitted, upload_target) =
        zip_fixture::upload(&first, "completion-wins", &publication.archive, "out/").await;

    let mut stale_created_at = upload_target.clone();
    stale_created_at.initiated_at += chrono::Duration::seconds(1);
    let mut wrong_bucket = upload_target.clone();
    wrong_bucket.bucket = "other-bucket".to_owned();
    let mut wrong_key = upload_target.clone();
    wrong_key.key = "other-key".to_owned();
    for stale_target in [stale_created_at, wrong_bucket, wrong_key] {
        let stale_error = admitted
            .publish_completed(&second, &stale_target, publication.clone(), &limits())
            .await
            .unwrap_err();
        assert!(matches!(
            stale_error,
            CommitCompletedUploadError::RolledBack {
                source: AppError::NoSuchUpload(ref upload_id),
                ..
            } if upload_id == "completion-wins"
        ));
        assert_no_publication_rows(&first).await;
        assert!(
            multipart::get_upload(&first, "completion-wins")
                .await
                .is_ok()
        );
    }

    let batch = admitted.prepare(&first, &mut publication).await;
    publication.archive.object.multipart = true;
    let guard = admitted.completion_guard(&first).await;
    let replay = zip_fixture::replay();
    let decided =
        zip_fixture::current_snapshot(&first, &batch.batch_id, &publication.archive, &limits())
            .await;
    let completion_transaction = first.begin().await.unwrap();
    let publication_result = publish_in_transaction_with_batch(
        &completion_transaction,
        publication.archive,
        publication.entries,
        Some(&batch),
        Some(&upload_target),
        Some(&guard),
        None,
        Vec::new(),
        None,
        None,
        &limits(),
        Some(&decided),
        Some(&replay),
    )
    .await
    .unwrap();
    assert_eq!(publication_result.object_id, "completion-winner-archive");

    let abort_target = upload_target.clone();
    let later_abort = tokio::spawn(async move {
        let transaction = second.begin().await.unwrap();
        lock_bucket_for_ownership(&transaction, &abort_target.bucket)
            .await
            .unwrap();
        let result =
            multipart::abort_exact_incomplete_upload_in_transaction(&transaction, &abort_target)
                .await
                .unwrap();
        transaction.commit().await.unwrap();
        result
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !later_abort.is_finished(),
        "abort must wait for the bucket lock held by completion"
    );
    completion_transaction.commit().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(10), later_abort)
            .await
            .expect("abort must observe committed completion")
            .unwrap(),
        multipart::AbortExactIncompleteUploadResult::AlreadySatisfied
    ));

    assert!(
        multipart::get_upload(&first, "completion-wins")
            .await
            .is_err()
    );
    assert!(
        multipart::list_parts(&first, "completion-wins")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        multipart::get_upload(&first, "retained-upload")
            .await
            .unwrap()
            .created_at,
        retained_target.initiated_at
    );
    assert_eq!(
        multipart::list_parts(&first, "retained-upload")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(versions_for(&first, "archive.zip").await.len(), 1);
    assert_eq!(versions_for(&first, "out/file.txt").await.len(), 1);
}

#[tokio::test]
async fn multipart_zip_failure_points_preserve_upload_parts_prior_latest_and_rollback_new_rows() {
    for failure in ["archive", "entry", "lease", "job"] {
        let db = setup().await;
        crate::store::object::upsert(
            &db,
            "prior-object",
            "bucket",
            "archive.zip",
            "bafy-prior",
            5,
            Some("application/zip"),
            "bafy-prior",
            None,
            false,
            None,
            None,
            false,
        )
        .await
        .unwrap();
        crate::store::pinning::tags::replace_object_tags(
            &db,
            "prior-object",
            &[tag("prior", "tag")],
        )
        .await
        .unwrap();
        let archive = automatic_and_manual_request("archive-new", "archive.zip", "bafy-archive");
        let (admitted, upload_target) =
            zip_fixture::upload(&db, "upload-zip", &archive, "unzipped/").await;
        let trigger = match failure {
            "archive" => {
                "CREATE TRIGGER fail_publication BEFORE INSERT ON objects WHEN NEW.id = 'archive-new' BEGIN SELECT RAISE(FAIL, 'archive'); END;"
            }
            "entry" => {
                "CREATE TRIGGER fail_publication BEFORE INSERT ON objects WHEN NEW.id = 'entry-a' BEGIN SELECT RAISE(FAIL, 'entry'); END;"
            }
            "lease" => {
                "CREATE TRIGGER fail_publication BEFORE INSERT ON pin_refs BEGIN SELECT RAISE(FAIL, 'lease'); END;"
            }
            "job" => {
                "CREATE TRIGGER fail_publication BEFORE INSERT ON pin_resources BEGIN SELECT RAISE(FAIL, 'job'); END;"
            }
            _ => unreachable!(),
        };
        db.execute_unprepared(trigger).await.unwrap();
        let publication = ZipPublicationRequest {
            archive,
            entries: vec![
                object("entry-a", "unzipped/a.txt", "bafy-entry-a", 3),
                object("entry-b", "unzipped/b.txt", "bafy-entry-b", 4),
            ],
        };

        let error = admitted
            .publish_completed(&db, &upload_target, publication, &limits())
            .await
            .unwrap_err();

        assert!(
            matches!(
                &error,
                CommitCompletedUploadError::RolledBack {
                    source: AppError::Database(_),
                    ..
                }
            ),
            "failure point {failure}: {error:?}"
        );
        assert!(matches!(
            error,
            CommitCompletedUploadError::RolledBack {
                ref completion_attempt_id,
                ..
            } if completion_attempt_id == "archive-new"
        ));
        assert!(multipart::get_upload(&db, "upload-zip").await.is_ok());
        assert_eq!(
            multipart::list_parts(&db, "upload-zip")
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            crate::store::object::get_latest(&db, "bucket", "archive.zip")
                .await
                .unwrap()
                .id,
            "prior-object",
            "failure point {failure}"
        );
        assert_eq!(
            rows::<object::Entity>(&db).await,
            1,
            "failure point {failure}"
        );
        assert_eq!(
            rows::<object_tag::Entity>(&db).await,
            1,
            "failure point {failure}"
        );
        assert_eq!(sql_count(&db, "SELECT COUNT(*) n FROM pin_refs").await, 0);
        assert_eq!(
            sql_count(&db, "SELECT COUNT(*) n FROM pin_resources").await,
            0
        );
    }
}

#[tokio::test]
async fn multipart_non_zip_and_zip_success_publish_and_remove_upload_parts_atomically() {
    let db = setup().await;
    let object_upload_target = seed_upload(&db, "upload-object", "root.bin").await;
    let mut root = object("complete-object", "root.bin", "bafy-root", 7);
    root.multipart = true;
    let root = request(
        root,
        vec![tag("ipfs-s3:pin", "true")],
        vec![intent(
            LeaseSource::Manual,
            ProviderMode::One,
            &["pinata"],
            ContentMode::Object,
        )],
    );
    publish_completed_upload(&db, &object_upload_target, root, &limits())
        .await
        .unwrap();
    assert!(multipart::get_upload(&db, "upload-object").await.is_err());
    assert!(
        multipart::list_parts(&db, "upload-object")
            .await
            .unwrap()
            .is_empty()
    );
    let completed_root = object::Entity::find_by_id("complete-object")
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(completed_root.multipart);
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("complete-object"))
            .count(&db)
            .await
            .unwrap(),
        1
    );
    assert_eq!(targets_for_object(&db, "complete-object").await.len(), 1);

    let mut archive_object = object("complete-zip", "archive.zip", "bafy-archive", 7);
    archive_object.multipart = true;
    let archive = request(
        archive_object,
        vec![
            tag("ipfs-s3:pin", "true"),
            tag("ipfs-s3:content", "decompressed"),
        ],
        vec![intent(
            LeaseSource::Manual,
            ProviderMode::All,
            &["pinata", "filebase"],
            ContentMode::Decompressed,
        )],
    );
    let (admitted, zip_upload_target) =
        zip_fixture::upload(&db, "upload-zip", &archive, "out/").await;
    admitted
        .publish_completed(
            &db,
            &zip_upload_target,
            ZipPublicationRequest {
                archive,
                entries: vec![
                    object("zip-entry-a", "out/a", "bafy-a", 3),
                    object("zip-entry-b", "out/b", "bafy-b", 4),
                ],
            },
            &limits(),
        )
        .await
        .unwrap();
    assert!(multipart::get_upload(&db, "upload-zip").await.is_err());
    assert!(
        multipart::list_parts(&db, "upload-zip")
            .await
            .unwrap()
            .is_empty()
    );
    let cids = object::Entity::find()
        .filter(object::Column::Id.is_in(["complete-zip", "zip-entry-a", "zip-entry-b"]))
        .order_by_asc(object::Column::Cid)
        .all(&db)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.cid)
        .collect::<Vec<_>>();
    let mut expected = ["bafy-a", "bafy-archive", "bafy-b"].map(fixture_cid);
    expected.sort();
    assert_eq!(cids, expected);
    let completed_zip = object::Entity::find_by_id("complete-zip")
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(completed_zip.multipart);
    assert_eq!(
        object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.eq("complete-zip"))
            .count(&db)
            .await
            .unwrap(),
        2
    );
    assert!(targets_for_object(&db, "complete-zip").await.is_empty());
    for owner in ["zip-entry-a", "zip-entry-b"] {
        assert_eq!(targets_for_object(&db, owner).await.len(), 2);
    }
    assert_eq!(
        sql_count(
            &db,
            "SELECT COUNT(*) n FROM pin_resources WHERE action='submit'"
        )
        .await,
        5
    );
}

#[tokio::test]
async fn independent_stores_sharing_a_remote_retry_rolled_back_sqlite_conflicts() {
    let (_directory, db, peer) =
        setup_independent_file_backed("publication-shared-cid.sqlite").await;
    let first_store = crate::store::Store::new(db.clone());
    let second_store = crate::store::Store::new(peer);
    let publication = |id: &str, key: &str| {
        request(
            object(id, key, "bafy-concurrent-shared", 7),
            vec![],
            vec![intent(
                LeaseSource::Automatic,
                ProviderMode::One,
                &["pinata"],
                ContentMode::Object,
            )],
        )
    };

    let provider_limits = limits();
    let (first, second) = tokio::join!(
        publish_object(
            first_store.db(),
            publication("concurrent-a", "key-a"),
            &provider_limits,
        ),
        publish_object(
            second_store.db(),
            publication("concurrent-b", "key-b"),
            &provider_limits,
        ),
    );
    assert!(first.is_ok(), "first publication failed: {first:?}");
    assert!(second.is_ok(), "second publication failed: {second:?}");

    assert_eq!(sql_count(&db, "SELECT COUNT(*) n FROM pin_refs").await, 2);
    assert_eq!(
        sql_count(
            &db,
            "SELECT COUNT(*) n FROM pin_resources WHERE action='submit'"
        )
        .await,
        1
    );
}
#[tokio::test]
async fn legacy_zip_uses_current_quota_without_rewriting_admission_capture() {
    let db = setup().await;
    let archive = request(
        object("zip-frozen", "archive.zip", "bafy-zip-frozen", 10),
        vec![
            tag("ipfs-s3:pin", "true"),
            tag("ipfs-s3:content", "decompressed"),
        ],
        vec![intent(
            LeaseSource::Manual,
            ProviderMode::One,
            &["pinata", "filebase"],
            ContentMode::Decompressed,
        )],
    );
    let admitted = zip_fixture::direct(&db, &archive, "out/").await;
    let original = crate::store::entities::zip_batch::Entity::find_by_id(&admitted.id)
        .one(&db)
        .await
        .unwrap()
        .unwrap()
        .captured_options;
    let mut current = limits();
    current.get_mut("pinata").unwrap().max_pins = 1;
    let mut cids = ["bafy-zip-first", "bafy-zip-second"].map(fixture_cid);
    cids.sort();
    admitted
        .publish(
            &db,
            ZipPublicationRequest {
                archive,
                entries: vec![
                    object("zip-quota-a", "out/a", &cids[1], 3),
                    object("zip-quota-b", "out/b", &cids[0], 3),
                    object("zip-quota-c", "out/c", &cids[0], 3),
                ],
            },
            &current,
        )
        .await
        .unwrap();
    assert!(targets_for_object(&db, "zip-frozen").await.is_empty());
    for (owner, provider, cid) in [
        ("zip-quota-a", "filebase", &cids[1]),
        ("zip-quota-b", "pinata", &cids[0]),
        ("zip-quota-c", "pinata", &cids[0]),
    ] {
        let refs = targets_for_object(&db, owner).await;
        let entry = object::Entity::find_by_id(owner)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        let expiry = (entry.created_at + chrono::TimeDelta::hours(1)).timestamp_micros();
        assert_eq!(
            refs,
            [(provider.into(), cid.clone(), "manual".into(), expiry)]
        );
    }
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) AS n FROM pin_resources").await,
        2
    );
    let row = crate::store::entities::zip_batch::Entity::find_by_id(&admitted.id)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.captured_options, original);
    let version = crate::store::entities::object_version::Entity::find()
        .filter(crate::store::entities::object_version::Column::ObjectId.eq("zip-frozen"))
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let decision = crate::store::pinning::decision::read_for_version(&db, &version.id)
        .await
        .unwrap()
        .unwrap();
    decision.validate_snapshot().unwrap();
    assert_eq!(
        decision
            .replay_policy(vec![
                tag("ipfs-s3:pin", "true"),
                tag("ipfs-s3:content", "decompressed")
            ])
            .unwrap()
            .leases,
        admitted.capture.source_decision().effective_intents
    );
}

#[tokio::test]
async fn zip_decompressed_manual_targets_only_successful_entries_while_automatic_targets_archive() {
    let db = setup().await;
    let archive = request(
        object("zip", "archive.zip", "bafy-archive", 10),
        vec![
            tag("ipfs-s3:pin", "true"),
            tag("ipfs-s3:content", "decompressed"),
        ],
        vec![
            intent(
                LeaseSource::Automatic,
                ProviderMode::One,
                &["pinata"],
                ContentMode::Object,
            ),
            intent(
                LeaseSource::Manual,
                ProviderMode::One,
                &["pinata"],
                ContentMode::Decompressed,
            ),
        ],
    );
    zip_fixture::publish(
        &db,
        ZipPublicationRequest {
            archive,
            entries: vec![
                object("entry-ok-a", "out/a", "bafy-entry-a", 3),
                object("entry-ok-b", "out/b", "bafy-entry-b", 4),
            ],
        },
        &limits(),
    )
    .await
    .unwrap();

    let archive_refs = targets_for_object(&db, "zip").await;
    assert_eq!(archive_refs.len(), 1);
    assert_eq!(archive_refs[0].1, fixture_cid("bafy-archive"));
    assert_eq!(archive_refs[0].2, "automatic");
    for (owner, cid) in [
        ("entry-ok-a", "bafy-entry-a"),
        ("entry-ok-b", "bafy-entry-b"),
    ] {
        let refs = targets_for_object(&db, owner).await;
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].1, fixture_cid(cid));
        assert_eq!(refs[0].2, "manual");
    }
}
#[tokio::test]
async fn completed_publication_reconciliation_uses_exact_attempt_and_upload_absence() {
    let db = setup().await;
    let upload_target = seed_upload(&db, "upload-reconcile", "root.bin").await;
    let expected = object("attempt-exact", "root.bin", "bafy-exact", 7);
    publish_completed_upload(
        &db,
        &upload_target,
        request(expected.clone(), vec![], vec![]),
        &limits(),
    )
    .await
    .unwrap();
    assert!(matches!(
        reconcile_completed_publication(&db, "upload-reconcile", &expected).await,
        ReconciledPublicationOutcome::Committed(PublicationResult {
            ref object_id,
            version_id: None,
        }) if object_id == "attempt-exact"
    ));

    let absent = object("attempt-absent", "root.bin", "bafy-exact", 7);
    assert!(matches!(
        reconcile_completed_publication(&db, "upload-reconcile", &absent).await,
        ReconciledPublicationOutcome::NotCommitted
    ));

    let mut mismatched = expected.clone();
    mismatched.cid = "bafy-other".to_owned();
    assert!(matches!(
        reconcile_completed_publication(&db, "upload-reconcile", &mismatched).await,
        ReconciledPublicationOutcome::Unknown(AppError::Internal(_))
    ));
    publish_object(
        &db,
        request(
            object("replacement", "root.bin", "bafy-new", 7),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    assert!(matches!(
        reconcile_completed_publication(&db, "upload-reconcile", &expected).await,
        ReconciledPublicationOutcome::Unknown(AppError::Internal(_))
    ));

    set_versioning(&db, BucketVersioningState::Enabled).await;
    let upload = seed_upload(&db, "upload-retained", "retained.bin").await;
    let retained = object("attempt-retained", "retained.bin", "bafy-retained", 7);
    let original = publish_completed_upload(
        &db,
        &upload,
        request(retained.clone(), vec![], vec![]),
        &limits(),
    )
    .await
    .unwrap();
    publish_object(
        &db,
        request(
            object("retained-successor", "retained.bin", "bafy-successor", 7),
            vec![],
            vec![],
        ),
        &limits(),
    )
    .await
    .unwrap();
    assert!(matches!(
        reconcile_completed_publication(&db, "upload-retained", &retained).await,
        ReconciledPublicationOutcome::Committed(result) if result == original
    ));
}
