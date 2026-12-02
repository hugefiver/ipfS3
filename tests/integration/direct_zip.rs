use super::common::{
    FIRST_ENTRY_BYTES, PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, SECOND_ENTRY_BYTES,
    SINGLE_ENTRY_BYTES, assert_signed_body, listed_db_keys, scripted, signed_put,
};
use crate::support::decompress::{
    TestHarness, legal_single_entry_zip, legal_two_entry_zip, start_harness,
};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

async fn direct(
    harness: &TestHarness,
    mode: &str,
    prefix: &str,
    body: Vec<u8>,
) -> reqwest::Response {
    signed_put(
        harness,
        "archive.zip",
        &[("decompress-zip", prefix), ("ipfs3-zip-direct", mode)],
        body,
        HeaderMap::new(),
    )
    .await
}

fn envelope(manifest: &[u8], zip: &[u8]) -> Vec<u8> {
    let mut body = (manifest.len() as u32).to_be_bytes().to_vec();
    body.extend_from_slice(manifest);
    body.extend_from_slice(zip);
    body
}

pub(super) async fn mock_local_file(kubo: &wiremock::MockServer, cid: &str, size: usize) {
    wiremock::Mock::given(wiremock::matchers::path("/api/v0/files/stat"))
        .and(wiremock::matchers::query_param("arg", format!("/ipfs/{cid}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "Hash":cid, "Size":size, "CumulativeSize":size, "Type":"file", "Local":true,"WithLocality":true, "SizeLocal":size
        })))
        .mount(kubo).await;
}

fn empty_zip() -> Vec<u8> {
    let mut archive = vec![0; 22];
    archive[..4].copy_from_slice(b"PK\x05\x06");
    archive
}

async fn successful_json(response: reqwest::Response) -> Value {
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_zip_publishes_only_files_and_reuses_readable_cids() {
    use crate::support::decompress::{KuboBlockTarget, start_blocking_harness};
    use sea_orm::{ConnectionTrait, Statement};
    let (harness, mut gate) = start_blocking_harness(
        scripted(
            &[PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART],
            vec![
                (PIN_CID_ENTRY1, FIRST_ENTRY_BYTES.to_vec()),
                (PIN_CID_ENTRY2, SECOND_ENTRY_BYTES.to_vec()),
                (PIN_CID_PART, SINGLE_ENTRY_BYTES.to_vec()),
            ],
        ),
        KuboBlockTarget::Add,
    )
    .await;
    for (cid, bytes) in [
        (PIN_CID_ENTRY1, FIRST_ENTRY_BYTES),
        (PIN_CID_PART, SINGLE_ENTRY_BYTES),
    ] {
        mock_local_file(&harness.kubo, cid, bytes.len()).await;
    }
    let observe_intake = async {
        gate.wait_until_blocked().await;
        let db = harness.state.store.db();
        let row = db.query_one(Statement::from_string(db.get_database_backend(),
            "SELECT (SELECT COUNT(*) FROM zip_batches) + (SELECT COUNT(*) FROM import_destinations) + (SELECT COUNT(*) FROM objects) AS writes".to_owned())).await.unwrap().unwrap();
        gate.release();
        assert_eq!(row.try_get::<i64>("", "writes").unwrap(), 0);
    };
    let (response, ()) = tokio::join!(
        direct(&harness, "full", "seed/", legal_two_entry_zip()),
        observe_intake
    );
    let published = successful_json(response).await;
    assert_eq!(published["files"].as_array().unwrap().len(), 2);
    assert_eq!(
        listed_db_keys(&harness).await,
        ["seed/first.txt", "seed/second.txt"]
    );
    let manifest = serde_json::to_vec(&json!({"files": [
        {"path":"reused.txt", "cid":PIN_CID_ENTRY1, "size":FIRST_ENTRY_BYTES.len()},
        {"path":"file.txt", "cid":PIN_CID_PART, "size":SINGLE_ENTRY_BYTES.len()}
    ]}))
    .unwrap();
    let preflight =
        successful_json(direct(&harness, "preflight", "mixed/", manifest.clone()).await).await;
    assert_eq!(preflight["missing"], json!(["file.txt"]));
    successful_json(
        direct(
            &harness,
            "commit",
            "mixed/",
            envelope(&manifest, &legal_single_entry_zip()),
        )
        .await,
    )
    .await;
    assert_signed_body(&harness, "mixed/reused.txt", FIRST_ENTRY_BYTES).await;
    assert_signed_body(&harness, "mixed/file.txt", SINGLE_ENTRY_BYTES).await;
    let empty_zip = empty_zip();
    successful_json(
        direct(
            &harness,
            "commit",
            "all-hit/",
            envelope(&manifest, &empty_zip),
        )
        .await,
    )
    .await;
    let put = signed_put(
        &harness,
        "single-copy",
        &[("ipfs3-reuse-cid", PIN_CID_ENTRY1)],
        vec![],
        HeaderMap::new(),
    )
    .await;
    assert_eq!(put.status(), StatusCode::OK);
    assert_signed_body(&harness, "single-copy", FIRST_ENTRY_BYTES).await;
    assert_eq!(
        harness.captured_add_file_bytes(),
        [FIRST_ENTRY_BYTES, SECOND_ENTRY_BYTES, SINGLE_ENTRY_BYTES]
    );
}

#[tokio::test]
async fn direct_zip_bad_archive_and_quota_failures_publish_nothing() {
    use sea_orm::ConnectionTrait;
    let harness = start_harness(scripted(
        &[
            PIN_CID_ENTRY1,
            PIN_CID_ENTRY2,
            PIN_CID_ENTRY1,
            PIN_CID_ENTRY2,
        ],
        vec![],
    ))
    .await;
    let mut truncated = legal_two_entry_zip();
    truncated.truncate(truncated.len() - 4);
    assert!(
        direct(&harness, "full", "bad/", truncated)
            .await
            .status()
            .is_client_error()
    );
    assert!(listed_db_keys(&harness).await.is_empty());
    harness
        .state
        .store
        .db()
        .execute_unprepared("UPDATE buckets SET quota_bytes=20")
        .await
        .unwrap();
    let denied = direct(&harness, "full", "quota/", legal_two_entry_zip()).await;
    assert_eq!(
        denied.status(),
        StatusCode::FORBIDDEN,
        "{}",
        denied.text().await.unwrap()
    );
    assert!(listed_db_keys(&harness).await.is_empty());
    let db = harness.state.store.db();
    let usage: i64 = db
        .query_one(sea_orm::Statement::from_string(
            db.get_database_backend(),
            "SELECT used_bytes FROM buckets".to_owned(),
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "used_bytes")
        .unwrap();
    assert_eq!(usage, 0);
}

#[tokio::test]
async fn direct_zip_respects_source_tag_denials_and_checks_each_output_key() {
    use super::common::OwnedTestEndpoint;
    use crate::support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::start_kubo_harness,
    };
    let kubo = start_kubo_harness(scripted(
        &[PIN_CID_PART, PIN_CID_ENTRY1, PIN_CID_ENTRY2],
        vec![],
    ))
    .await;
    let config = toml::from_str(&format!(
        r#"
[kubo]
rpc_url = {:?}
[storage]
database_url = 'sqlite::memory:'
[[auth.credentials]]
access_key = 'test'
secret_key = 'test'
[[auth.policy]]
effect = 'allow'
user = 'test'
actions = ['CreateBucket']
[[auth.policy]]
effect = 'deny'
bucket = 'direct-bucket'
prefix = 'blocked/second.txt'
actions = ['PutObject']
[[auth.policy]]
effect = 'deny'
bucket = 'direct-bucket'
actions = ['GetObject']
existing_tags = {{ hidden = 'yes' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = ipfs_s3_gateway::state::AppState::new(&config)
        .await
        .unwrap();
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    let target = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "direct-bucket".to_owned(),
    };
    let put = async |key: &str, query: &[(&str, &str)], bytes: Vec<u8>, headers: HeaderMap| {
        signed_put(&target, key, query, bytes, headers).await
    };
    assert!(
        put("", &[], vec![], HeaderMap::new())
            .await
            .status()
            .is_success()
    );
    mock_local_file(&kubo.server, PIN_CID_PART, SINGLE_ENTRY_BYTES.len()).await;
    let hidden = HeaderMap::new();
    assert_eq!(
        put("hidden", &[], SINGLE_ENTRY_BYTES.to_vec(), hidden)
            .await
            .status(),
        StatusCode::OK
    );
    let manifest = serde_json::to_vec(
        &json!({"files":[{"path":"leak","cid":PIN_CID_PART,"size":SINGLE_ENTRY_BYTES.len()}]}),
    )
    .unwrap();
    let preflight = [
        ("decompress-zip", "allowed/"),
        ("ipfs3-zip-direct", "preflight"),
    ];
    let response = put(
        "archive.zip",
        &preflight,
        manifest.clone(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(successful_json(response).await["missing"], json!([]));
    let tag =
        super::common::signed_put_object_tagging(&target, "hidden", &[("hidden", "yes")]).await;
    assert_eq!(tag.status(), StatusCode::OK);
    let response = put(
        "archive.zip",
        &preflight,
        manifest.clone(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(successful_json(response).await["missing"], json!(["leak"]));
    let rebuild = crate::support::sigv4::send_sigv4(
        http::Method::POST,
        &target.endpoint,
        &target.bucket,
        "download.zip",
        &[("ipfs3-zip-rebuild", "")],
        manifest.clone(),
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(rebuild.status(), StatusCode::NOT_FOUND);
    let denied_reuse = put(
        "archive.zip",
        &[
            ("decompress-zip", "allowed/"),
            ("ipfs3-zip-direct", "commit"),
        ],
        envelope(&manifest, &empty_zip()),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(denied_reuse.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        put(
            "copy",
            &[("ipfs3-reuse-cid", PIN_CID_PART)],
            vec![],
            HeaderMap::new()
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    let denied = put(
        "archive.zip",
        &[("decompress-zip", "blocked/"), ("ipfs3-zip-direct", "full")],
        legal_two_entry_zip(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(
        denied.status(),
        StatusCode::FORBIDDEN,
        "{}",
        denied.text().await.unwrap()
    );
    let keys =
        ipfs_s3_gateway::store::object::list(state.store.db(), &target.bucket, None, None, 100)
            .await
            .unwrap();
    assert_eq!(
        keys.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(),
        ["hidden"]
    );
    let probes = kubo
        .server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == "/api/v0/files/stat")
        .count();
    assert_eq!(
        probes, 1,
        "only the authorized preflight may probe the source"
    );
    server.shutdown().await;
}
