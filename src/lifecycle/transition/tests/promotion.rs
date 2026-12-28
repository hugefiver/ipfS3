use super::*;
use crate::{
    lifecycle::{actions::execute_claimed_lifecycle_action, model::CurrentExpiration},
    residency::recovery::Target,
    store::{
        object_version::{VersionKind, resolve_version},
        residency::{recovery::commit, resolve_version_residency},
    },
};

#[tokio::test]
async fn expiration_after_promotion() {
    let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
    exercise_expiration(&db).await;
}

#[tokio::test]
#[ignore = "requires IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_expiration_after_promotion() {
    crate::baseline_postgres::with_schema(|db| async move { exercise_expiration(&db).await }).await;
}

async fn exercise_expiration(db: &DatabaseConnection) {
    store::run_migrations(db).await.unwrap();
    store::bucket::create(db, BUCKET, None).await.unwrap();
    store::bucket::set_versioning_state(db, BUCKET, BucketVersioningState::Enabled)
        .await
        .unwrap();
    let version = publish(db, "primary-object", KEY, Vec::new()).await;
    verify_hot(db, &version).await;
    let mut configuration = transition_configuration(Selector::All);
    let mut second = configuration.rules[0].clone();
    second.id = Some("transition-2".into());
    second.expiration = Some(CurrentExpiration::Date {
        utc_midnight: Utc.with_ymd_and_hms(2000, 1, 2, 0, 0, 0).unwrap(),
    });
    configuration.rules.push(second);
    let json = canonical_json(&configuration).unwrap();
    let revision = put_configuration(db, BUCKET, &json).await.unwrap();
    let now = store::database_clock::database_now(db).await.unwrap();
    let scan = ClaimedLifecycleScan {
        bucket: BUCKET.into(),
        config_revision: revision,
        canonical_json: json,
        cursor: None,
        lease_epoch: 1,
        database_now: now,
        lease_until: now + Duration::seconds(30),
    };
    let harness = TierHarness::new(ImportBehavior::Success, HOT_NODE).await;
    for rule in ["id:transition", "id:transition-2"] {
        schedule_claimed_scan_page(db, &scan, 10).await.unwrap();
        let claim = claim_due(db, "worker", Duration::seconds(30), 10)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.action.rule_id, rule);
        assert_eq!(claim.action.action_kind, "transition_current");
        schedule_claimed_scan_page(db, &scan, 10).await.unwrap();
        assert!(
            claim_due(db, "other", Duration::seconds(30), 10)
                .await
                .unwrap()
                .is_empty()
        );
        execute_with(db, &claim, &harness).await.unwrap();
        let residency = resolve_version_residency(db, &version.id).await.unwrap();
        assert_eq!(residency.primary.tier, KuboTier::Cold);
        commit(
            db,
            &Target {
                bucket: BUCKET.into(),
                key: KEY.into(),
                current: true,
                residency,
            },
            KuboTier::Hot,
            &LocalResidencyVerificationReceipt {
                node_identity: HOT_NODE.into(),
                cid: CID.into(),
            },
        )
        .await
        .unwrap();
    }
    schedule_claimed_scan_page(db, &scan, 10).await.unwrap();
    let expiration = claim_due(db, "worker", Duration::seconds(30), 10)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(expiration.action.action_kind, "expire_current");
    execute_claimed_lifecycle_action(db, &expiration, 8, 1, 60)
        .await
        .unwrap();
    schedule_claimed_scan_page(db, &scan, 10).await.unwrap();
    let actions = lifecycle_action::Entity::find().all(db).await.unwrap();
    assert_eq!(actions.len(), 3);
    assert!(actions.iter().all(|row| row.state == "succeeded"));
    assert_eq!(object_version::Entity::find().count(db).await.unwrap(), 2);
    let latest = resolve_version(db, BUCKET, KEY, &VersionSelector::Current)
        .await
        .unwrap();
    assert_eq!(latest.kind, VersionKind::DeleteMarker);
    let selector = VersionSelector::Exact(PublicVersionId::Opaque(version.version_id.unwrap()));
    let history = resolve_version(db, BUCKET, KEY, &selector).await.unwrap();
    assert_eq!(history.id, version.id);
    assert!(!history.is_latest);
    let object = history.object.unwrap();
    assert_eq!(object.cid, CID);
    assert_eq!(object.size, 12);
    assert_eq!(
        resolve_version_residency(db, &history.id)
            .await
            .unwrap()
            .primary
            .tier,
        KuboTier::Hot
    );
}
