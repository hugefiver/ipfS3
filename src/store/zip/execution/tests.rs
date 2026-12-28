use super::*;
use crate::{import::SupersedeReason, store};

#[tokio::test]
async fn takeover_rotates_the_output_guard_and_fences_on_destination_loss() {
    let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
    store::run_migrations(&db).await.unwrap();
    for bucket in ["archives", "assets"] {
        store::bucket::create(&db, bucket, None).await.unwrap();
    }
    let key = "out/archive.zip";
    let source = ownership::admit_content_mutation(
        &db,
        "archives",
        key,
        None,
        SupersedeReason::DecompressZip,
        Utc::now(),
    )
    .await
    .unwrap();
    let incarnation: String = db
        .query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT incarnation FROM buckets WHERE name='assets'",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "incarnation")
        .unwrap();
    let batch = admit(
        &db,
        &Admission {
            id: "batch".into(),
            owner: "owner".into(),
            source: "direct".into(),
            token: "token".into(),
            request_fingerprint: hex::encode(Sha256::digest(b"contract")),
            request_contract: "contract".into(),
            bucket: "archives".into(),
            source_key: key.into(),
            captured_options: serde_json::json!({"options":{"publish_source":false},
            "zip_intent":{"destination":{"bucket":"assets","incarnation":incarnation}}})
            .to_string(),
        },
    )
    .await
    .unwrap();
    let first = claim(&db, &batch.id, "first", 60).await.unwrap().unwrap();
    bind_clean_input(&db, &first, &"a".repeat(64), "archive", 1)
        .await
        .unwrap();
    let tx = db.begin().await.unwrap();
    batch.lock_buckets(&tx, false).await.unwrap();
    admit_manifest_in_transaction(
        &tx,
        &first,
        &[ManifestItem::Success {
            path: "archive.zip".into(),
            object_key: key.into(),
            cid: "output".into(),
            size: 1,
        }],
        &BTreeMap::from([(key.into(), "output-token".into())]),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    db.execute_unprepared(
        "UPDATE zip_batches SET lease_until='2000-01-01T00:00:00+00:00' WHERE id='batch'",
    )
    .await
    .unwrap();
    let second = claim(&db, &batch.id, "second", 60).await.unwrap().unwrap();
    let guards = read_targets(&db, &second).await.unwrap();
    assert_eq!(guards[0].bucket, "assets");
    assert_ne!(guards[0].mutation_id, "output-token");
    assert!(
        ownership::renew_zip_v2_direct_group(&db, &second, 60)
            .await
            .unwrap()
    );
    let successor = ownership::admit_content_mutation(
        &db,
        "assets",
        key,
        None,
        SupersedeReason::DecompressZip,
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(!renew(&db, &second, 60).await.unwrap());
    assert_eq!(read(&db, &batch.id).await.unwrap().unwrap().state, "fenced");
    for guard in [source, successor] {
        ownership::renew_standard_mutation(&db, &guard)
            .await
            .unwrap();
    }
}
