use crate::{
    common::*,
    support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::{KuboBlockTarget, S3TestEndpoint, block_next_kubo_request, start_harness},
        sigv4::send_sigv4,
    },
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{
    error::AppError,
    s3::ops::object::{StoredObject, publish_plain_object},
    state::AppState,
    store,
};
use serde_json::{Value, json};

async fn post(h: &impl S3TestEndpoint, body: &Value) -> reqwest::Response {
    send_sigv4(
        Method::POST,
        h.endpoint(),
        h.bucket(),
        "",
        &[("ipfs3-batch", "")],
        serde_json::to_vec(body).unwrap(),
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn run(h: &impl S3TestEndpoint, body: &Value) -> Value {
    let response = post(h, body).await;
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    serde_json::from_str(&text).unwrap()
}

fn version(response: reqwest::Response) -> String {
    assert!(response.status().is_success());
    response.headers()["x-amz-version-id"]
        .to_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn restore_to_same_key_retains_all_versions_and_marker() {
    let h = start_harness(scripted(
        &[PIN_CID_ROOT, PIN_CID_ENTRY1],
        vec![
            (PIN_CID_ROOT, b"old".to_vec()),
            (PIN_CID_ENTRY1, b"new".to_vec()),
        ],
    ))
    .await;
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    let old = version(signed_put(&h, "doc", &[], b"old".to_vec(), HeaderMap::new()).await);
    let latest = version(signed_put(&h, "doc", &[], b"new".to_vec(), HeaderMap::new()).await);
    let marker = version(signed_delete_object(&h, "doc").await);
    let restored = signed_copy(&h, &format!("doc?versionId={old}"), "doc", HeaderMap::new()).await;
    assert_eq!(restored.headers()["x-amz-copy-source-version-id"], old);
    let new_id = version(restored);
    assert_eq!(version(signed_head(&h, "doc", None).await), new_id);
    assert_signed_body(&h, "doc", b"old").await;
    assert_eq!(
        signed_get_version(&h, "doc", &latest)
            .await
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        b"new"
    );
    let history = signed_list_object_versions(&h, &[])
        .await
        .text()
        .await
        .unwrap();
    let versions: Vec<_> = xml_element_values(&history, "Version")
        .into_iter()
        .map(|entry| xml_text(entry, "VersionId").unwrap())
        .collect();
    assert_eq!(versions, [new_id, latest, old]);
    let markers = xml_element_values(&history, "DeleteMarker");
    assert_eq!(markers.len(), 1);
    assert_eq!(xml_text(markers[0], "VersionId"), Some(marker));
}

#[tokio::test]
async fn preview_prefix_copy_and_move_across_versioned_buckets() {
    let h = start_harness(standard_script(2)).await;
    let dst = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: "batch-destination".into(),
    };
    store::bucket::create(h.state.store.db(), &dst.bucket, None)
        .await
        .unwrap();
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    assert_eq!(
        signed_put_bucket_versioning(&dst, "Enabled").await.status(),
        StatusCode::OK
    );
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-meta-owner", "archive".parse().unwrap());
    headers.insert("x-amz-tagging", "team=blue".parse().unwrap());
    let first = version(signed_put(&h, "p/a", &[], b"hello world".to_vec(), headers).await);
    let second =
        version(signed_put(&h, "p/b", &[], b"hello world".to_vec(), HeaderMap::new()).await);
    let mut request = json!({"operation":"copy","mode":"preview","destination_bucket":dst.bucket,"prefix":"p/","destination_prefix":"out/","max_keys":1});
    let before = h.kubo.received_requests().await.unwrap().len();
    let preview = run(&h, &request).await;
    assert_eq!(preview["items"][0]["status"], "ready");
    assert_eq!(preview["items"][0]["source_version_id"], first);
    assert_eq!(preview["next_start_after"], "p/a");
    assert_eq!(h.kubo.received_requests().await.unwrap().len(), before);
    assert_eq!(
        signed_head(&dst, "out/a", None).await.status(),
        StatusCode::NOT_FOUND
    );
    request["mode"] = json!("apply");
    let copy = run(&h, &request).await;
    assert_eq!(copy["items"][0]["status"], "copied");
    let head = signed_head(&dst, "out/a", None).await;
    assert_eq!(head.headers()["x-amz-meta-owner"], "archive");
    assert_eq!(copy["items"][0]["destination_version_id"], version(head));
    let tags = signed_get_object_tagging(&dst, "out/a")
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(
        tagging_pairs(&tags),
        vec![("team".to_owned(), "blue".to_owned())]
    );
    assert_eq!(run(&h, &request).await["items"][0]["status"], "conflict");
    request["operation"] = json!("move");
    request["start_after"] = preview["next_start_after"].clone();
    let moved = run(&h, &request).await;
    assert_eq!(moved["is_truncated"], false);
    assert_eq!(moved["items"][0]["status"], "moved");
    assert_eq!(moved["items"][0]["source_version_id"], second);
    assert!(moved["items"][0]["delete_marker_version_id"].is_string());
    assert_eq!(
        signed_head(&h, "p/b", None).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_signed_body(&dst, "out/b", b"hello world").await;
    let mut mixed = json!({"operation":"move","mode":"apply","destination_bucket":dst.bucket,"conflict":"skip","items":[{"key":"missing","destination_key":"none"},{"key":"p/a","destination_key":"out/a"}]});
    let results = run(&h, &mixed).await;
    assert_eq!(results["items"][0]["error"], "NoSuchKey");
    assert_eq!(results["items"][1]["status"], "skipped");
    assert_eq!(version(signed_head(&h, "p/a", None).await), first);
    mixed["conflict"] = json!("overwrite");
    assert_eq!(run(&h, &mixed).await["items"][1]["status"], "moved");
    assert_ne!(
        copy["items"][0]["destination_version_id"],
        version(signed_head(&dst, "out/a", None).await)
    );
}

#[tokio::test]
async fn moving_requires_delete_access_before_copy_and_listing_requires_its_own_grant() {
    let kubo = crate::support::decompress::start_kubo_harness(standard_script(1)).await;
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
actions = ['PutObject', 'GetObject', 'DeleteObject']
prefix = 'src/'
[[auth.policy]]
effect = 'allow'
user = 'test'
actions = ['CopyObject']
prefix = 'dst/'
[[auth.policy]]
effect = 'deny'
user = 'test'
actions = ['DeleteObject']
existing_tags = {{ keep = 'yes' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    let h = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "limited-batch".into(),
    };
    store::bucket::create(state.store.db(), &h.bucket, None)
        .await
        .unwrap();
    assert_eq!(
        signed_put_with_tagging(&h, "src/a", b"hello world".to_vec(), "keep=yes")
            .await
            .status(),
        StatusCode::OK
    );
    let prefix = json!({"operation":"copy","mode":"preview","destination_bucket":h.bucket,"prefix":"src/","destination_prefix":"dst/"});
    assert_eq!(post(&h, &prefix).await.status(), StatusCode::FORBIDDEN);
    let mut request = json!({"operation":"move","mode":"apply","destination_bucket":h.bucket,"items":[{"key":"src/a","destination_key":"dst/a"}]});
    assert_eq!(run(&h, &request).await["items"][0]["error"], "AccessDenied");
    assert!(matches!(
        store::object::get_latest(state.store.db(), &h.bucket, "dst/a").await,
        Err(AppError::NoSuchKey(_))
    ));
    request["operation"] = json!("copy");
    assert_eq!(run(&h, &request).await["items"][0]["status"], "copied");
}

#[tokio::test]
async fn overlap_and_duplicate_destinations_reject_the_entire_request() {
    let h = start_harness(standard_script(0)).await;
    for target in ["a", "c"] {
        let request = json!({"operation":"move","mode":"apply","destination_bucket":h.bucket,"items":[{"key":"a","destination_key":"c"},{"key":"b","destination_key":target}]});
        assert_eq!(post(&h, &request).await.status(), StatusCode::BAD_REQUEST);
    }
    let request = json!({"operation":"copy","mode":"apply","destination_bucket":h.bucket,"prefix":"p/","destination_prefix":"p/archive/"});
    assert_eq!(post(&h, &request).await.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_batch_rejects_recreated_source_or_destination() {
    for replace_source in [true, false] {
        let h = start_harness(standard_script(2)).await;
        let db = h.state.store.db();
        let dst = "batch-destination";
        store::bucket::create(db, dst, None).await.unwrap();
        for key in ["p/a", "p/b"] {
            assert_eq!(
                signed_put(&h, key, &[], b"hello world".to_vec(), HeaderMap::new())
                    .await
                    .status(),
                StatusCode::OK
            );
        }
        let mut block = block_next_kubo_request(
            &h.kubo,
            KuboBlockTarget::PinAdd,
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"Pins":[PIN_CID_ROOT]})),
        )
        .await;
        let endpoint = OwnedTestEndpoint::from(&h);
        let request = json!({"operation":"move","mode":"apply","destination_bucket":dst,"prefix":"p/","destination_prefix":"out/"});
        let task = tokio::spawn(async move { run(&endpoint, &request).await });
        block.wait_until_blocked().await;
        let (bucket, key) = if replace_source {
            for key in ["p/a", "p/b"] {
                assert!(signed_delete_object(&h, key).await.status().is_success());
            }
            (h.bucket.as_str(), "p/b")
        } else {
            (dst, "out/b")
        };
        store::bucket::delete(db, bucket).await.unwrap();
        store::bucket::create(db, bucket, Some("other"))
            .await
            .unwrap();
        let replacement = publish_plain_object(
            &h.state,
            bucket,
            key,
            None,
            None,
            &StoredObject {
                cid: PIN_CID_ENTRY1.into(),
                size: 3,
            },
            false,
        )
        .await
        .unwrap();
        block.release();
        let result = task.await.unwrap();
        let items = &result["items"];
        assert_eq!(items[1]["error"], "NoSuchBucket", "{result}");
        assert_eq!(
            store::object::get_latest(db, bucket, key).await.unwrap().id,
            replacement.object_id
        );
        if replace_source {
            assert_eq!(items[0]["status"], "copied_not_deleted", "{result}");
            assert!(matches!(
                store::object::get_latest(db, dst, "out/b").await,
                Err(AppError::NoSuchKey(_))
            ));
        } else {
            assert_eq!(items[0]["error"], "NoSuchBucket", "{result}");
            assert!(matches!(
                store::object::get_latest(db, dst, "out/a").await,
                Err(AppError::NoSuchKey(_))
            ));
            assert_signed_body(&h, "p/a", b"hello world").await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_moves_preserve_concurrent_writes_and_import_admission() {
    for (racing_key, expected) in [("source", "copied_not_deleted"), ("target", "conflict")] {
        let h = start_harness(standard_script(1)).await;
        assert_eq!(
            signed_put(&h, "source", &[], b"hello world".to_vec(), HeaderMap::new())
                .await
                .status(),
            StatusCode::OK
        );
        let mut block = block_next_kubo_request(
            &h.kubo,
            KuboBlockTarget::PinAdd,
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"Pins":[PIN_CID_ROOT]})),
        )
        .await;
        let endpoint = OwnedTestEndpoint::from(&h);
        let request = json!({"operation":"move","mode":"apply","destination_bucket":h.bucket,"items":[{"key":"source","destination_key":"target"}]});
        let task = tokio::spawn(async move { run(&endpoint, &request).await });
        block.wait_until_blocked().await;
        // The replacement has the same ETag; only the immutable object ID distinguishes it.
        let replacement = publish_plain_object(
            &h.state,
            &h.bucket,
            racing_key,
            None,
            None,
            &StoredObject {
                cid: PIN_CID_ROOT.into(),
                size: 11,
            },
            false,
        )
        .await
        .unwrap();
        seed_running_import(&h, "competing", racing_key, None).await;
        block.release();
        let result = task.await.unwrap();
        assert_eq!(result["items"][0]["status"], expected, "{result}");
        assert_import_state(&h, "competing", "running").await;
        let current = store::object::get_latest(h.state.store.db(), &h.bucket, racing_key)
            .await
            .unwrap();
        assert_eq!(current.id, replacement.object_id);
        assert_signed_body(&h, "source", b"hello world").await;
        assert_signed_body(&h, "target", b"hello world").await;
    }
}
