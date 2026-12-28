use super::{
    common::{
        FIRST_ENTRY_BYTES, PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, SECOND_ENTRY_BYTES,
        SINGLE_ENTRY_BYTES, listed_db_keys, scripted, signed_get_object_tagging, signed_head,
        signed_put, signed_put_bucket_versioning, signed_put_object_tagging, tagging_pairs,
    },
    direct_zip::mock_local_file,
};
use crate::support::decompress::{
    TestHarness, legal_single_entry_zip, legal_two_entry_zip, start_harness,
};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

async fn sync(
    h: &TestHarness,
    manifest: &Value,
    conflict: &str,
    archive: Option<&[u8]>,
) -> reqwest::Response {
    let bytes = serde_json::to_vec(manifest).unwrap();
    let (mode, body) = if let Some(zip) = archive {
        let mut body = (bytes.len() as u32).to_be_bytes().to_vec();
        body.extend(bytes);
        body.extend(zip);
        ("commit", body)
    } else {
        ("preflight", bytes)
    };
    signed_put(
        h,
        "",
        &[
            ("ipfs3-sync", mode),
            ("prefix", "sync/"),
            ("conflict", conflict),
        ],
        body,
        HeaderMap::new(),
    )
    .await
}

fn empty_zip() -> Vec<u8> {
    let mut archive = vec![0; 22];
    archive[..4].copy_from_slice(b"PK\x05\x06");
    archive
}

async fn success(response: reqwest::Response) -> Value {
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn sync_publishes_shared_content_once_and_applies_per_file_attributes() {
    let h = start_harness(scripted(&[PIN_CID_ENTRY1, PIN_CID_ENTRY2], vec![])).await;
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    let mut manifest = json!({"files":[
        {"path":"first.txt","cid":PIN_CID_ENTRY1,"size":FIRST_ENTRY_BYTES.len(),"content_type":"text/plain","metadata":{"stage":"one"},"tags":[{"key":"color","value":"blue"}],"http":{"cache_control":"max-age=100"}},
        {"path":"second.txt","cid":PIN_CID_ENTRY2,"size":SECOND_ENTRY_BYTES.len()},
        {"path":"copy.txt","cid":PIN_CID_ENTRY1,"size":FIRST_ENTRY_BYTES.len(),"tags":[{"key":"color","value":"red"}]}
    ]});
    let paths = json!(["copy.txt", "first.txt", "second.txt"]);
    assert_eq!(
        success(sync(&h, &manifest, "fail", None).await).await["missing"],
        paths
    );
    assert!(h.kubo.received_requests().await.unwrap().is_empty());
    assert!(listed_db_keys(&h).await.is_empty());
    let result = success(sync(&h, &manifest, "fail", Some(&legal_two_entry_zip())).await).await;
    assert_eq!(result["written"], paths);
    let calls = h.kubo.received_requests().await.unwrap();
    let pins = calls
        .iter()
        .filter(|r| r.url.path() == "/api/v0/pin/add")
        .collect::<Vec<_>>();
    assert_eq!(pins.len(), 2);
    for cid in [PIN_CID_ENTRY1, PIN_CID_ENTRY2] {
        assert!(
            pins.iter()
                .any(|r| r.url.query_pairs().any(|(k, v)| k == "arg" && v == cid))
        );
    }
    for (key, color) in [("sync/first.txt", "blue"), ("sync/copy.txt", "red")] {
        let xml = signed_get_object_tagging(&h, key)
            .await
            .text()
            .await
            .unwrap();
        assert_eq!(
            tagging_pairs(&xml),
            [("color".to_owned(), color.to_owned())]
        );
    }
    let head = signed_head(&h, "sync/first.txt", None).await;
    assert_eq!(head.headers()["content-type"], "text/plain");
    assert_eq!(head.headers()["x-amz-meta-stage"], "one");
    assert_eq!(head.headers()["cache-control"], "max-age=100");
    let version = head.headers()["x-amz-version-id"].clone();
    let empty = empty_zip();
    manifest["files"][0]["http"]["expires"] = Value::Null;
    assert_eq!(
        success(sync(&h, &manifest, "fail", Some(&empty)).await).await["unchanged"],
        paths
    );
    assert_eq!(
        signed_head(&h, "sync/first.txt", None).await.headers()["x-amz-version-id"],
        version
    );

    mock_local_file(&h.kubo, PIN_CID_ENTRY1, FIRST_ENTRY_BYTES.len()).await;
    manifest["files"][0]["metadata"]["stage"] = json!("two");
    manifest["files"][1] =
        json!({"path":"new.txt","cid":PIN_CID_ENTRY1,"size":FIRST_ENTRY_BYTES.len()});
    let check = success(sync(&h, &manifest, "overwrite", None).await).await;
    assert_eq!(check["conflicts"], json!(["first.txt"]));
    assert_eq!(check["unchanged"], json!(["copy.txt"]));
    assert_eq!(check["reusable"], json!(["first.txt", "new.txt"]));
    assert_eq!(
        sync(&h, &manifest, "fail", Some(&empty)).await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        signed_head(&h, "sync/new.txt", None).await.status(),
        StatusCode::NOT_FOUND
    );
    let skipped = success(sync(&h, &manifest, "skip", Some(&empty)).await).await;
    assert_eq!(skipped["written"], json!(["new.txt"]));
    assert_eq!(skipped["skipped"], json!(["first.txt"]));
    assert_eq!(
        signed_head(&h, "sync/first.txt", None).await.headers()["x-amz-version-id"],
        version
    );
    let written = success(sync(&h, &manifest, "overwrite", Some(&empty)).await).await;
    assert_eq!(written["written"], json!(["first.txt"]));
    let head = signed_head(&h, "sync/first.txt", None).await;
    assert_ne!(head.headers()["x-amz-version-id"], version);
    assert_eq!(head.headers()["x-amz-meta-stage"], "two");
    assert_eq!(
        signed_head(&h, "sync/second.txt", None).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        h.captured_add_file_bytes(),
        [FIRST_ENTRY_BYTES, SECOND_ENTRY_BYTES]
    );
}

#[tokio::test]
async fn sync_rejects_invalid_attributes_mismatches_incomplete_input_and_quota_overrun() {
    use sea_orm::ConnectionTrait;
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_PART, PIN_CID_PART],
        vec![],
    ))
    .await;
    let manifest =
        json!({"files":[{"path":"file.txt","cid":PIN_CID_PART,"size":SINGLE_ENTRY_BYTES.len()}]});
    for (name, value) in [
        ("tags", json!([{"key":"ipfs-s3:pin","value":"true"}])),
        ("metadata", json!({"ipfs-s3:http":"private"})),
        ("path", json!("../bad")),
    ] {
        let mut bad = manifest.clone();
        bad["files"][0][name] = value;
        assert_eq!(
            sync(&h, &bad, "fail", None).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    mock_local_file(&h.kubo, PIN_CID_PART, SINGLE_ENTRY_BYTES.len()).await;
    assert_eq!(
        sync(&h, &manifest, "fail", Some(&empty_zip()))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let mut archive = legal_single_entry_zip();
    assert_eq!(
        sync(&h, &manifest, "fail", Some(&archive)).await.status(),
        StatusCode::BAD_REQUEST
    );
    archive.pop();
    assert!(
        sync(&h, &manifest, "fail", Some(&archive))
            .await
            .status()
            .is_client_error()
    );
    h.state
        .store
        .db()
        .execute_unprepared("UPDATE buckets SET quota_bytes=1")
        .await
        .unwrap();
    assert_eq!(
        sync(&h, &manifest, "fail", Some(&legal_single_entry_zip()))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(listed_db_keys(&h).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sync_accepts_concurrent_verification_only_on_the_probed_node() {
    use crate::support::decompress::{KuboBlockTarget, block_next_kubo_request};
    use ipfs_s3_gateway::store::residency::{
        mark_hot_verified_in_transaction, pending_hot_residency_page,
    };
    use sea_orm::TransactionTrait;

    for (node, expected) in [
        ("currentPeer", StatusCode::OK),
        ("otherPeer", StatusCode::NOT_FOUND),
    ] {
        let h = start_harness(scripted(&[PIN_CID_PART], vec![])).await;
        let db = h.state.store.db();
        let size = SINGLE_ENTRY_BYTES.len();
        let seed = signed_put(
            &h,
            "seed",
            &[],
            SINGLE_ENTRY_BYTES.to_vec(),
            HeaderMap::new(),
        )
        .await;
        assert_eq!(seed.status(), StatusCode::OK);
        let pending = pending_hot_residency_page(db, None, 1).await.unwrap();
        let manifest = json!({"files":[{"path":"copy.txt","cid":PIN_CID_PART,"size":size}]});
        mock_local_file(&h.kubo, PIN_CID_PART, size).await;
        let mut gate = block_next_kubo_request(
            &h.kubo,
            KuboBlockTarget::PinAdd,
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"Pins":[PIN_CID_PART]})),
        )
        .await;
        let verify = async {
            gate.wait_until_blocked().await;
            let tx = db.begin().await.unwrap();
            let receipt = json!({"cid":PIN_CID_PART,"node_identity":node}).to_string();
            mark_hot_verified_in_transaction(&tx, &pending.items[0].identity, node, &receipt)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            gate.release();
        };
        let empty = empty_zip();
        let (result, ()) = tokio::join!(sync(&h, &manifest, "fail", Some(&empty)), verify);
        assert_eq!(result.status(), expected);
        assert_eq!(
            listed_db_keys(&h)
                .await
                .contains(&"sync/copy.txt".to_owned()),
            expected.is_success()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sync_rechecks_unchanged_targets_in_the_publication_transaction() {
    use crate::support::decompress::{KuboBlockTarget, block_next_kubo_request};
    let h = start_harness(scripted(&[PIN_CID_PART], vec![])).await;
    let mut manifest =
        json!({"files":[{"path":"file.txt","cid":PIN_CID_PART,"size":SINGLE_ENTRY_BYTES.len()}]});
    success(sync(&h, &manifest, "fail", Some(&legal_single_entry_zip())).await).await;
    mock_local_file(&h.kubo, PIN_CID_PART, SINGLE_ENTRY_BYTES.len()).await;
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .push(json!({"path":"copy.txt","cid":PIN_CID_PART,"size":SINGLE_ENTRY_BYTES.len()}));
    let mut gate = block_next_kubo_request(
        &h.kubo,
        KuboBlockTarget::PinAdd,
        wiremock::ResponseTemplate::new(200).set_body_json(json!({"Pins":[PIN_CID_PART]})),
    )
    .await;
    let change = async {
        gate.wait_until_blocked().await;
        let result = signed_put_object_tagging(&h, "sync/file.txt", &[("edited", "yes")]).await;
        gate.release();
        assert_eq!(result.status(), StatusCode::OK);
    };
    let empty = empty_zip();
    let (result, ()) = tokio::join!(sync(&h, &manifest, "fail", Some(&empty)), change);
    assert_eq!(result.status(), StatusCode::CONFLICT);
    assert_eq!(listed_db_keys(&h).await, ["sync/file.txt"]);
}
