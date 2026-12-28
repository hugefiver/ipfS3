use super::*;
use crate::{
    residency::recovery::Target,
    store::{hot_unpin, primary_pins, residency::recovery::commit},
};

async fn current(db: &DatabaseConnection) -> Target {
    Target {
        bucket: "bucket".into(),
        key: "key".into(),
        current: true,
        residency: resolve_version_residency(db, "version").await.unwrap(),
    }
}

#[tokio::test]
async fn promotion_fences_late_claims_and_survives_transition_cleanup() {
    let db = db().await;
    let (claim, guard, saga) = published_saga_with_guard(&db, "promote").await;
    let target = current(&db).await;
    let mut version = object_version::Entity::find_by_id("version")
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    db.execute_unprepared(&format!(
        "INSERT INTO primary_pins(cid) VALUES ('{CID}');
         INSERT INTO hot_unpin_receipts(cid,state) VALUES ('{CID}','dispatched')"
    ))
    .await
    .unwrap();
    let worker = primary_pins::claim(&db, 1, 0).await.unwrap().pop().unwrap();
    commit(&db, &target, KuboTier::Cold, &receipt())
        .await
        .unwrap();
    assert_eq!(current(&db).await.residency, target.residency);
    assert!(
        commit(&db, &target, KuboTier::Hot, &receipt())
            .await
            .is_err()
    );
    commit(&db, &target, KuboTier::Hot, &hot_receipt())
        .await
        .unwrap();
    assert!(matches!(
        commit(&db, &target, KuboTier::Cold, &receipt()).await,
        Err(AppError::StaleContentMutation)
    ));
    primary_pins::settle(&db, &worker, false, 0).await.unwrap();
    assert!(primary_pins::claim(&db, 1, 500).await.unwrap().is_empty());
    assert!(hot_unpin::has_unknown(&db).await.unwrap());
    let tx = db.begin().await.unwrap();
    assert!(cleanup(&tx, &claim, &guard, &saga).await.unwrap());
    tx.commit().await.unwrap();
    version.storage_tier = "hot".into();
    assert_eq!(
        object_version::Entity::find_by_id("version")
            .one(&db)
            .await
            .unwrap(),
        Some(version)
    );
    let promoted = current(&db).await.residency;
    assert_eq!(promoted.storage_class, StorageClass::Standard);
    assert_eq!(promoted.revision, 3);
    let refs = residency_reference::Entity::find().all(&db).await.unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].tier, "hot");
    assert_eq!(refs[0].reason, RETAINED_VERSION);
}

#[tokio::test]
async fn replacement_rejects_latest_but_exact_promotion_preserves_shared_cold_owner() {
    let db = db().await;
    published_saga_with_guard(&db, "replace").await;
    let mut target = current(&db).await;
    db.execute_unprepared(
        "UPDATE object_versions SET is_latest=FALSE, became_noncurrent_at=CURRENT_TIMESTAMP;
         INSERT INTO objects(id,bucket,key,cid,size,etag)
            SELECT 'new',bucket,key,cid,size,etag FROM objects WHERE id='object';
         INSERT INTO object_versions(id,bucket,key,version_id,kind,object_id,sequence,is_latest,
            lifecycle_age_started_at,created_at,updated_at,storage_tier)
            VALUES ('v2','bucket','key','new-version','object','new',2,TRUE,
                CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'cold');
         INSERT INTO version_residencies SELECT 'v2','new',primary_tier,storage_class,cid,revision,
            created_at,updated_at FROM version_residencies WHERE version_row_id='version';
         INSERT INTO residency_references SELECT 'version','v2','retained_version','v2','new',
            tier,cid,created_at FROM residency_references WHERE owner_kind='version'",
    )
    .await
    .unwrap();
    let replacement = resolve_version_residency(&db, "v2").await.unwrap();
    assert!(matches!(
        commit(&db, &target, KuboTier::Hot, &hot_receipt()).await,
        Err(AppError::StaleContentMutation)
    ));
    target.current = false;
    commit(&db, &target, KuboTier::Hot, &hot_receipt())
        .await
        .unwrap();
    assert_eq!(
        resolve_version_residency(&db, "v2").await.unwrap(),
        replacement
    );
    let cold = residency_reference::Entity::find()
        .filter(residency_reference::Column::Tier.eq("cold"))
        .all(&db)
        .await
        .unwrap();
    assert_eq!(cold.len(), 1);
    assert_eq!(cold[0].owner_id, "v2");
}

#[tokio::test]
async fn hot_repair_keeps_implicit_ownership_and_confirms_restoration() {
    let db = db().await;
    seed_claim(&db, "repair", 1).await;
    db.execute_unprepared(&format!(
        "DELETE FROM residency_references; DELETE FROM version_residencies;
         DELETE FROM physical_residencies;
         INSERT INTO hot_unpin_receipts(cid,state) VALUES ('{CID}','restoring')"
    ))
    .await
    .unwrap();
    let target = current(&db).await;
    commit(&db, &target, KuboTier::Hot, &hot_receipt())
        .await
        .unwrap();
    assert!(!hot_unpin::has_unknown(&db).await.unwrap());
    assert_eq!(
        current(&db).await.residency.physical.verification_state,
        VerificationState::Verified
    );
    assert_eq!(
        version_residency::Entity::find().count(&db).await.unwrap(),
        0
    );
}
