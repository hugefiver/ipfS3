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
    wiremock::Mock::given(wiremock::matchers::path("/api/v0/id"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"ID":"currentPeer"})),
        )
        .mount(kubo)
        .await;
    wiremock::Mock::given(wiremock::matchers::path("/api/v0/files/stat"))
        .and(wiremock::matchers::query_param("offline", "true"))
        .and(wiremock::matchers::query_param("with-local", "true"))
        .and(wiremock::matchers::query_param("arg", format!("/ipfs/{cid}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "Hash":cid, "Size":size, "CumulativeSize":size, "Type":"file", "Local":true,"WithLocality":true, "SizeLocal":size
        })))
        .mount(kubo).await;
}

#[tokio::test]
async fn direct_zip_probes_and_publishes_in_the_target_bucket_only() {
    use ipfs_s3_gateway::store;
    let h = start_harness(scripted(&[PIN_CID_PART], vec![])).await;
    let db = h.state.store.db();
    store::bucket::create(db, "assets", None).await.unwrap();
    mock_local_file(&h.kubo, PIN_CID_PART, SINGLE_ENTRY_BYTES.len()).await;
    let upload = async |mode: &str, prefix: &str, body: Vec<u8>| {
        signed_put(
            &h,
            "seed/file.txt",
            &[
                ("ipfs3-zip-direct", mode),
                ("decompress-zip", prefix),
                ("ipfs3-zip-target-bucket", "assets"),
            ],
            body,
            HeaderMap::new(),
        )
        .await
    };
    let manifest = successful_json(upload("full", "seed/", legal_single_entry_zip()).await).await;
    let bytes = serde_json::to_vec(&manifest).unwrap();
    let result = successful_json(upload("preflight", "copy/", bytes.clone()).await).await;
    assert_eq!(result["missing"], json!([]));
    successful_json(upload("commit", "copy/", envelope(&bytes, &empty_zip())).await).await;
    for key in ["seed/file.txt", "copy/file.txt"] {
        assert_eq!(
            store::object::get_latest(db, "assets", key)
                .await
                .unwrap()
                .cid,
            PIN_CID_PART
        );
    }
    assert!(listed_db_keys(&h).await.is_empty());
    assert_eq!(h.captured_add_file_bytes(), [SINGLE_ENTRY_BYTES]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cross_bucket_reuse_rechecks_source_tags_after_pin() {
    use super::common::{OwnedTestEndpoint, signed_put_object_tagging};
    use crate::support::import::{ImportHarnessConfig, start_import_harness};
    use ipfs_s3_gateway::{
        iam::{Policies, Rule},
        store,
    };
    let rules: Vec<Rule> = serde_json::from_value(json!([
        {"user":"test","effect":"allow","actions":["PutObject","GetObject","PutObjectTagging"]},
        {"user":"test","bucket":"assets","effect":"deny","actions":["GetObject"],"existing_tags":{"hidden":"yes"}}
    ])).unwrap();
    let h = start_import_harness(ImportHarnessConfig {
        network_policies: Some(Policies::new(&rules).unwrap()),
        kubo_script: scripted(&[PIN_CID_PART], vec![]),
        ..Default::default()
    })
    .await;
    let db = h.state.store.db();
    let src = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: "assets".to_owned(),
    };
    store::bucket::create(db, &src.bucket, None).await.unwrap();
    mock_local_file(&h.kubo, PIN_CID_PART, SINGLE_ENTRY_BYTES.len()).await;
    assert_eq!(
        signed_put(
            &src,
            "seed",
            &[],
            SINGLE_ENTRY_BYTES.to_vec(),
            HeaderMap::new()
        )
        .await
        .status(),
        StatusCode::OK
    );
    let reuse = async |key: &str| {
        signed_put(
            &h,
            key,
            &[
                ("ipfs3-reuse-cid", PIN_CID_PART),
                ("ipfs3-reuse-bucket", &src.bucket),
            ],
            vec![],
            HeaderMap::new(),
        )
        .await
    };
    assert_eq!(reuse("copy").await.status(), StatusCode::OK);
    let mut gate = h.block_pin_add_for(PIN_CID_PART);
    let hide = async {
        gate.wait_until_blocked().await;
        let result = signed_put_object_tagging(&src, "seed", &[("hidden", "yes")]).await;
        gate.release();
        assert_eq!(result.status(), StatusCode::OK);
    };
    let (response, ()) = tokio::join!(reuse("race"), hide);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(
        store::object::get_latest(db, &h.bucket, "race")
            .await
            .is_err()
    );
    assert_eq!(reuse("denied").await.status(), StatusCode::NOT_FOUND);
    assert_eq!(h.captured_add_file_bytes(), [SINGLE_ENTRY_BYTES]);
    assert!(h.source.requests().is_empty());
    h.shutdown().await;
}

#[tokio::test]
async fn local_reuse_requires_import_permission_and_retains_only_complete_offline_files() {
    use crate::support::import::{ImportHarnessConfig, start_import_harness};
    use ipfs_s3_gateway::{
        iam::{Policies, Rule},
        store,
    };
    let rules: Vec<Rule> = serde_json::from_value(json!([
        {"user":"test","effect":"allow","actions":["PutObject","ReuseNetworkCid"]},
        {"user":"test","effect":"allow","prefix":"local/","actions":["ImportObject"]}
    ]))
    .unwrap();
    let h = start_import_harness(ImportHarnessConfig {
        network_policies: Some(Policies::new(&rules).unwrap()),
        max_download_bytes: 12,
        ..Default::default()
    })
    .await;
    let reuse = async |key: &str, cid: &str| {
        signed_put(
            &h,
            key,
            &[("ipfs3-reuse-source", "local"), ("ipfs3-reuse-cid", cid)],
            vec![],
            HeaderMap::new(),
        )
        .await
    };
    assert_eq!(
        reuse("other", PIN_CID_PART).await.status(),
        StatusCode::FORBIDDEN
    );
    for source in ["network", "local"] {
        let conflict = signed_put(
            &h,
            "local/key",
            &[
                ("ipfs3-reuse-cid", PIN_CID_PART),
                ("ipfs3-reuse-bucket", "assets"),
                ("ipfs3-reuse-source", source),
            ],
            vec![],
            HeaderMap::new(),
        )
        .await;
        assert_eq!(conflict.status(), StatusCode::BAD_REQUEST);
    }
    assert!(h.kubo.received_requests().await.unwrap().is_empty());
    mock_local_file(&h.kubo, PIN_CID_ENTRY1, 13).await;
    mock_local_file(&h.kubo, PIN_CID_PART, 12).await;
    assert_eq!(
        reuse("local/missing", PIN_CID_ENTRY2).await.status(),
        StatusCode::NOT_FOUND
    );
    for (kind, local) in [("file", false), ("directory", true)] {
        let _mock = wiremock::Mock::given(wiremock::matchers::path("/api/v0/files/stat"))
            .and(wiremock::matchers::query_param(
                "arg",
                format!("/ipfs/{PIN_CID_ENTRY2}"),
            ))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
                "Hash":PIN_CID_ENTRY2,"Type":kind,"Size":1,"WithLocality":true,"Local":local
            })))
            .mount_as_scoped(&h.kubo)
            .await;
        assert_eq!(
            reuse("local/invalid", PIN_CID_ENTRY2).await.status(),
            StatusCode::NOT_FOUND
        );
    }
    assert!(
        reuse("local/large", PIN_CID_ENTRY1)
            .await
            .status()
            .is_client_error()
    );
    assert_eq!(
        reuse("local/key", PIN_CID_PART).await.status(),
        StatusCode::OK
    );
    let row = store::object::get_latest(h.state.store.db(), &h.bucket, "local/key")
        .await
        .unwrap();
    assert_eq!(row.size, 12);
    assert_eq!(row.cid, PIN_CID_PART);
    let calls = h.kubo.received_requests().await.unwrap();
    assert_eq!(calls.len(), 6);
    for request in &calls {
        assert!(
            request
                .url
                .query_pairs()
                .any(|(key, value)| key == "offline" && value == "true")
        );
    }
    let pin = &calls.last().unwrap().url;
    assert_eq!(pin.path(), "/api/v0/pin/add");
    assert!(
        pin.query_pairs()
            .any(|(key, value)| key == "recursive" && value == "true")
    );
    assert!(h.source.requests().is_empty());
    h.shutdown().await;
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
    let db = harness.state.store.db();
    let decisions = db.query_all(Statement::from_string(db.get_database_backend(),
        "SELECT object_id,pin_decision FROM object_versions WHERE is_latest AND key IN ('seed/first.txt','seed/second.txt')"))
        .await.unwrap();
    assert_eq!(decisions.len(), 2);
    for row in decisions {
        let snapshot: String = row.try_get("", "pin_decision").unwrap();
        let decision: Value = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(
            decision["origin"]["request_id"],
            row.try_get::<String>("", "object_id").unwrap()
        );
    }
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
async fn explicit_network_reuse_checks_the_external_file_and_destination_before_publication() {
    use super::common::{signed_get_object_tagging, signed_put_bucket_versioning, tagging_pairs};
    use crate::support::import::{ImportHarnessConfig, TestHttpsReply, start_import_harness};
    use ipfs_s3_gateway::{
        iam::{Policies, Rule},
        store,
    };
    let rules: Vec<Rule> = serde_json::from_value(json!([
        {"user":"test","effect":"allow","actions":["PutObject","GetObject","GetObjectTagging","PutBucketVersioning"]},
        {"user":"test","effect":"allow","prefix":"net/","actions":["ReuseNetworkCid"],"request_tags":{"source":"public"}},
        {"user":"test","effect":"deny","prefix":"net/private/","actions":["PutObject"]}
    ])).unwrap();
    let h = start_import_harness(ImportHarnessConfig {
        network_policies: Some(Policies::new(&rules).unwrap()),
        max_download_bytes: 64,
        kubo_script: scripted(
            &[
                PIN_CID_ENTRY1,
                PIN_CID_ENTRY1,
                PIN_CID_ENTRY2,
                PIN_CID_ENTRY1,
            ],
            vec![(PIN_CID_ENTRY1, FIRST_ENTRY_BYTES.to_vec())],
        ),
        ..Default::default()
    })
    .await;
    let db = h.state.store.db();
    let path = format!("/ipfs/{PIN_CID_ENTRY1}");
    let params = [
        ("ipfs3-reuse-source", "network"),
        ("ipfs3-reuse-cid", PIN_CID_ENTRY1),
    ];
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-tagging", "source=public".parse().unwrap());
    let reuse = async |key: &str| signed_put(&h, key, &params, vec![], headers.clone()).await;
    for key in ["local", "net/private/file"] {
        assert_eq!(reuse(key).await.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(
        signed_put(&h, "net/file", &params, vec![], HeaderMap::new())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    for (query, body) in [(&params[..1], vec![]), (&params[..], vec![1])] {
        assert_eq!(
            signed_put(&h, "net/file", query, body, headers.clone())
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert!(h.source.requests().is_empty());
    assert_eq!(h.kubo_total_call_count().await, 0);
    let gate = h
        .source
        .set_blocked_chunked_reply(&path, FIRST_ENTRY_BYTES.to_vec());
    let replace = async {
        gate.wait_until_blocked().await;
        store::bucket::delete(db, &h.bucket).await.unwrap();
        store::bucket::create(db, &h.bucket, None).await.unwrap();
        gate.release();
    };
    let (stale, ()) = tokio::join!(reuse("net/file"), replace);
    assert!(stale.status().is_client_error());
    assert!(
        store::object::get_latest(db, &h.bucket, "net/file")
            .await
            .is_err()
    );

    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    h.source
        .set_reply(&path, TestHttpsReply::chunked(FIRST_ENTRY_BYTES.to_vec()));
    let response = reuse("net/file").await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
    assert_eq!(response.headers()["etag"], format!("\"{PIN_CID_ENTRY1}\""));
    assert_ne!(response.headers()["x-amz-version-id"], "null");
    assert_eq!(
        h.captured_add_file_bytes().last().unwrap(),
        FIRST_ENTRY_BYTES
    );
    assert_signed_body(&h, "net/file", FIRST_ENTRY_BYTES).await;
    let tags = signed_get_object_tagging(&h, "net/file")
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(
        tagging_pairs(&tags),
        [("source".to_owned(), "public".to_owned())]
    );

    // A readable local hit must not satisfy an explicit network selection.
    h.source
        .set_reply(&path, TestHttpsReply::chunked(SECOND_ENTRY_BYTES.to_vec()));
    assert_eq!(reuse("net/bad").await.status(), StatusCode::BAD_REQUEST);
    let mut partial = TestHttpsReply::chunked(FIRST_ENTRY_BYTES.to_vec());
    partial.status = 206;
    for reply in [
        partial,
        TestHttpsReply::redirect(&h.source.url("/other")),
        TestHttpsReply::chunked_chunks(vec![vec![0; 40], vec![1; 30]]),
    ] {
        h.source.set_reply(&path, reply);
        assert!(!reuse("net/bad").await.status().is_success());
    }
    assert_eq!(h.source.requests(), vec![path; 6]);
    assert!(
        store::object::get_latest(db, &h.bucket, "net/bad")
            .await
            .is_err()
    );
    h.shutdown().await;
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
    ipfs_s3_gateway::store::bucket::create(state.store.db(), "restricted", None)
        .await
        .unwrap();
    let denied_target = put(
        "archive.zip",
        &[
            ("decompress-zip", "allowed/"),
            ("ipfs3-zip-direct", "full"),
            ("ipfs3-zip-target-bucket", "restricted"),
        ],
        legal_single_entry_zip(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(denied_target.status(), StatusCode::FORBIDDEN);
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
