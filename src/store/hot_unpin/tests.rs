use super::*;
use crate::baseline_postgres as postgres;
use sea_orm::Database;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const A: &str = "QmYwAPJzv5CZsnAzt8auVTL7VYhESWDFoCPTqCkiP6fKGE";
const B: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";

async fn batch_workflow(db: DatabaseConnection) {
    crate::store::run_migrations(&db).await.unwrap();
    let mock = MockServer::start().await;
    let kubo = KuboClient::new(mock.uri());
    assert!(!any_enabled(&db).await.unwrap());
    db.execute_unprepared("INSERT INTO buckets(name) VALUES ('source'),('other')")
        .await
        .unwrap();
    enqueue(&db, "source", A).await.unwrap();
    assert!(!has_due(&db).await.unwrap());
    db.execute_unprepared(&format!("INSERT INTO hot_unpin_buckets VALUES ('source');
        INSERT INTO directory_roots VALUES ('source','a','latest','{A}'),('source','b','latest','{B}');
        INSERT INTO primary_pins(cid,state) VALUES ('{A}','pinned'),('{B}','pinned');" )).await.unwrap();
    crate::store::directory_roots::release(&db, "source", "a", "latest")
        .await
        .unwrap();
    crate::store::bucket::delete(&db, "source").await.unwrap();
    assert!(has_due(&db).await.unwrap());
    Mock::given(method("POST"))
        .and(path("/api/v0/pin/rm"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"Pins":[A]})))
        .expect(1)
        .mount(&mock)
        .await;
    let out = run_page(&db, &kubo).await.unwrap();
    assert_eq!((out.attempted, out.acknowledged, out.unknown), (2, 1, 1));
    let requests = mock.received_requests().await.unwrap();
    let args = requests[0]
        .url
        .query_pairs()
        .filter(|(key, _)| key == "arg")
        .map(|(_, v)| v.into_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(args, BTreeSet::from([A.to_owned(), B.to_owned()]));
    assert!(has_unknown(&db).await.unwrap());
    assert!(!may_be_running(&db).await.unwrap());
    db.execute_unprepared("UPDATE hot_unpin_candidates SET available_at=4102444800")
        .await
        .unwrap();
    enqueue(&db, "source", B).await.unwrap();
    assert!(!has_due(&db).await.unwrap());
    mock.reset().await;
    Mock::given(method("POST"))
        .and(path("/api/v0/pin/rm"))
        .respond_with(
            ResponseTemplate::new(500)
                .set_body_json(serde_json::json!({"Message":"not pinned or pinned indirectly","Code":0,"Type":"error"})),
        )
        .expect(1)
        .mount(&mock)
        .await;
    db.execute_unprepared("UPDATE hot_unpin_candidates SET available_at=0")
        .await
        .unwrap();
    let retry = run_page(&db, &kubo).await.unwrap();
    assert_eq!(
        (retry.attempted, retry.acknowledged, retry.unknown),
        (1, 1, 0)
    );
    assert!(!has_unknown(&db).await.unwrap());
    assert!(!has_due(&db).await.unwrap());
    let alias = crate::pinning::provider::canonical_cid(A).unwrap();
    crate::store::object::upsert(
        &db, "reissued", "other", "new", &alias, 1, None, &alias, None, false, None, None, false,
    )
    .await
    .unwrap();
    let claimed = crate::store::primary_pins::claim(&db, 8, chrono::Utc::now().timestamp())
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|claim| claim.cid.as_str())
            .collect::<Vec<_>>(),
        [alias.as_str()]
    );
}

#[tokio::test]
async fn batch_receipts_retry_and_new_reference_restore() {
    batch_workflow(Database::connect("sqlite::memory:").await.unwrap()).await;
}

#[tokio::test]
async fn shared_alias_defers_removal_and_proxy_timeout_fences_writers() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    let alias = crate::pinning::provider::canonical_cid(A).unwrap();
    db.execute_unprepared(&format!("INSERT INTO hot_unpin_buckets VALUES ('enabled');
        INSERT INTO buckets(name) VALUES ('other');
        INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('u','o','other','k');
        INSERT INTO multipart_parts(upload_id,part_number,cid,size,etag) VALUES ('u',1,'{alias}',1,'etag')")).await.unwrap();
    enqueue(&db, "enabled", A).await.unwrap();
    let mock = MockServer::start().await;
    let kubo = KuboClient::new(mock.uri());
    assert_eq!(run_page(&db, &kubo).await.unwrap().attempted, 0);
    assert!(!has_due(&db).await.unwrap());
    db.execute_unprepared(
        "DELETE FROM multipart_uploads; UPDATE hot_unpin_candidates SET available_at=0",
    )
    .await
    .unwrap();
    Mock::given(method("POST"))
        .and(path("/api/v0/pin/rm"))
        .respond_with(
            ResponseTemplate::new(504)
                .set_body_json(serde_json::json!({"Message":"upstream timed out"})),
        )
        .expect(1)
        .mount(&mock)
        .await;
    assert!(run_page(&db, &kubo).await.is_err());
    assert!(has_unknown(&db).await.unwrap());
    assert!(may_be_running(&db).await.unwrap());
    assert!(!has_due(&db).await.unwrap());
}

#[tokio::test]
#[ignore = "requires isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_batch_receipts_retry_and_new_reference_restore() {
    postgres::with_schema(batch_workflow).await;
}
