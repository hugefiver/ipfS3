use super::*;
use crate::store::{
    entities::{multipart_upload, zip_batch},
    zip as storage,
};

async fn fixture(
    db: &DatabaseConnection,
    id: &str,
    root: bool,
) -> (
    ZipPublicationRequest,
    ZipBatchPublication,
    StandardMutationGuard,
    MultipartUploadTargetIdentity,
) {
    fixture_with_entries(db, id, root, 2).await
}

async fn fixture_with_entries(
    db: &DatabaseConnection,
    id: &str,
    root: bool,
    entry_count: usize,
) -> (
    ZipPublicationRequest,
    ZipBatchPublication,
    StandardMutationGuard,
    MultipartUploadTargetIdentity,
) {
    let mut archive = object("lease-archive", "archive.zip", "bafy-archive", 7);
    archive.multipart = true;
    let archive = request(
        archive,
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
    let (mut admitted, target) = zip_fixture::upload(db, id, &archive, "out/").await;
    if root {
        let mut value = serde_json::to_value(&admitted.capture).unwrap();
        value["controls"]["root"] =
            serde_json::to_value(crate::pinning::tags::ZipRootCapture::Configured(true)).unwrap();
        admitted.capture =
            crate::pinning::zip_policy::CapturedZipIntent::decode_json(&value.to_string()).unwrap();
        zip_batch::Entity::update_many()
            .col_expr(
                zip_batch::Column::CapturedOptions,
                Expr::value(serde_json::json!({"zip_intent": admitted.capture}).to_string()),
            )
            .filter(zip_batch::Column::Id.eq(id))
            .exec(db)
            .await
            .unwrap();
        multipart_upload::Entity::update_many()
            .col_expr(
                multipart_upload::Column::ZipIntentJson,
                Expr::value(serde_json::to_string(&admitted.capture).unwrap()),
            )
            .filter(multipart_upload::Column::UploadId.eq(id))
            .exec(db)
            .await
            .unwrap();
    }
    let guard = admitted.completion_guard(db).await;
    let mut request = ZipPublicationRequest {
        archive,
        entries: vec![
            object("lease-a", "out/a", "bafy-a", 3),
            object("lease-b", "out/b", "bafy-b", 4),
        ],
    };
    for index in 2..entry_count {
        let (cid, size) = match index % 80 {
            0 => ("bafy-a".to_owned(), 3),
            1 => ("bafy-b".to_owned(), 4),
            value => (format!("bafy-{value}"), 3),
        };
        request.entries.push(object(
            &format!("lease-{index:04}"),
            &format!("out/{index:04}"),
            &cid,
            size,
        ));
    }
    let mut batch = admitted.prepare(db, &mut request).await;
    if root {
        let claim = storage::claim_root(db, id, "lease-worker", 600)
            .await
            .unwrap();
        storage::mark_invoked(db, &claim).await.unwrap();
        storage::retain_candidate(db, &claim, "node", "hot", "bafy-root")
            .await
            .unwrap();
        storage::verify_root(
            db,
            &claim,
            "node",
            "hot",
            "bafy-root",
            "recursive-pin-proof",
        )
        .await
        .unwrap();
        batch.root_outcome = storage::RootOutcome::Verified {
            claim,
            node_identity: "node".into(),
            tier: "hot".into(),
            cid: "bafy-root".into(),
        };
        db.execute_unprepared("UPDATE zip_root_builds SET lease_until = strftime('%Y-%m-%dT%H:%M:%fZ','now','+10 seconds')").await.unwrap();
    }
    db.execute_unprepared("UPDATE standard_mutation_leases SET lease_until = strftime('%Y-%m-%dT%H:%M:%fZ','now','+10 seconds')").await.unwrap();
    (request, batch, guard, target)
}

async fn publish(
    db: &DatabaseConnection,
    request: ZipPublicationRequest,
    batch: ZipBatchPublication,
    guard: StandardMutationGuard,
    target: MultipartUploadTargetIdentity,
) -> Result<PublicationResult, TransactionError<AppError>> {
    let decided =
        zip_fixture::current_snapshot(db, &batch.batch_id, &request.archive, &limits()).await;
    publication_attempt(
        db,
        request.archive,
        request.entries,
        Some(batch),
        Some((&target).into()),
        Some(guard),
        None,
        vec![],
        None,
        None,
        limits(),
        Some(decided),
        Some(zip_fixture::replay()),
        crate::config::PrimaryPinMode::Sync,
    )
    .await
}

#[tokio::test]
async fn large_zip_keeps_the_original_claim_and_binds_each_version() {
    let db = setup().await;
    let (request, batch, guard, target) =
        fixture_with_entries(&db, "lease-periodic", true, 901).await;
    publish(&db, request, batch, guard, target).await.unwrap();
    let snapshot = storage::snapshot(&db, "lease-periodic")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.batch.state, "published");
    assert_eq!(snapshot.entries.len(), 901);
    assert!(
        snapshot
            .entries
            .iter()
            .all(|entry| entry.version_row_id.is_some())
    );
    assert_eq!(snapshot.references[0].state, "adopted");
    assert!(targets_for_object(&db, "lease-archive").await.is_empty());
    assert_eq!(
        sql_count(
            &db,
            "SELECT COUNT(DISTINCT owner_object_id) AS n FROM pin_refs"
        )
        .await,
        901
    );
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) AS n FROM pin_refs").await,
        1802
    );
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) AS n FROM pin_resources").await,
        160
    );
    assert_eq!(rows::<object::Entity>(&db).await, 902);
    assert_eq!(rows::<object_version::Entity>(&db).await, 902);
}

#[tokio::test]
async fn lost_guard_rolls_back_shared_cid_references() {
    let db = setup().await;
    publish_object(
        &db,
        automatic_and_manual_request("hot-owner", "prior", "bafy-a"),
        &limits(),
    )
    .await
    .unwrap();
    let prior = targets_for_object(&db, "hot-owner").await;
    let (request, batch, guard, target) = fixture(&db, "shared-root", true).await;
    db.execute_unprepared("CREATE TRIGGER lose_guard AFTER INSERT ON pin_refs WHEN NEW.owner_object_id='lease-a' BEGIN UPDATE standard_mutation_leases SET lease_until='2000-01-01T00:00:00Z'; END").await.unwrap();
    assert!(publish(&db, request, batch, guard, target).await.is_err());
    assert_eq!(targets_for_object(&db, "hot-owner").await, prior);
    assert_eq!(
        sql_count(&db, "SELECT COUNT(*) AS n FROM pin_refs").await,
        prior.len() as u64
    );
    assert_eq!(
        storage::snapshot(&db, "shared-root")
            .await
            .unwrap()
            .unwrap()
            .batch
            .state,
        "open"
    );
}
