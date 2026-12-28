use crate::{
    common::*,
    support::{
        decompress::{TestHarness, start_harness},
        sigv4::send_sigv4,
    },
};
use http::{HeaderMap, Method, StatusCode};
use serde_json::{Value, json};
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{path, query_param},
};

const ROOT: &str = "bafybeib4r26s6xrk5uqyy6k5lkwxmrsfecmfxluvlz44b2qnt3rottiw3u";

async fn snapshot(h: &TestHarness, body: Option<Value>) -> Value {
    let mut query = vec![("prefix", "p/")];
    if body.is_some() {
        query.extend([("ipfs3-snapshot", "restore"), ("versionId", ROOT)]);
    } else {
        query.push(("ipfs3-snapshot", "save"));
    }
    let response = send_sigv4(
        Method::POST,
        &h.endpoint,
        &h.bucket,
        "",
        &query,
        body.map(|v| serde_json::to_vec(&v).unwrap())
            .unwrap_or_default(),
        HeaderMap::new(),
        "test",
    )
    .await;
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn restore_deleted_files_with_frozen_attributes_and_independent_pins() {
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_ENTRY2],
        vec![(PIN_CID_ENTRY1, b"old".to_vec())],
    ))
    .await;
    for (name, cid) in [("p/a", PIN_CID_ENTRY1), ("p/b", PIN_CID_ENTRY2)] {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-tagging", "team=blue".parse().unwrap());
        headers.insert("x-amz-meta-owner", "alice".parse().unwrap());
        headers.insert("cache-control", "max-age=42".parse().unwrap());
        assert_eq!(
            signed_put(&h, name, &[], b"old".to_vec(), headers)
                .await
                .status(),
            StatusCode::OK
        );
        Mock::given(path("/api/v0/files/stat"))
            .and(query_param("arg", format!("/ipfs/{cid}")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"Hash":cid,"CumulativeSize":3})),
            )
            .mount(&h.kubo)
            .await;
    }
    Mock::given(path("/api/v0/dag/put"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Cid":{"/":ROOT}})))
        .mount(&h.kubo)
        .await;
    assert_eq!(snapshot(&h, None).await["version"], ROOT);
    for name in ["p/a", "p/b"] {
        assert!(signed_delete_object(&h, name).await.status().is_success());
    }
    let before = h.kubo.received_requests().await.unwrap().len();
    let preview = snapshot(&h, Some(json!({"mode":"preview"}))).await;
    assert_eq!(preview["items"][0]["status"], "ready");
    assert_eq!(h.kubo.received_requests().await.unwrap().len(), before);
    assert_latest_absent(&h, "p/a").await;
    Mock::given(path("/api/v0/pin/add"))
        .and(query_param("arg", PIN_CID_ENTRY2))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(1)
        .mount(&h.kubo)
        .await;
    let applied = snapshot(&h, Some(json!({"mode":"apply"}))).await;
    assert_eq!(applied["items"][0]["status"], "restored", "{applied}");
    assert_eq!(applied["items"][1]["status"], "error");
    assert_latest_absent(&h, "p/b").await;
    assert_signed_body(&h, "p/a", b"old").await;
    assert!(h.kubo.received_requests().await.unwrap().iter().any(|r| {
        r.url.path() == "/api/v0/pin/add"
            && r.url
                .query_pairs()
                .any(|(k, v)| k == "offline" && v == "true")
            && r.url
                .query_pairs()
                .any(|(k, v)| k == "arg" && v == PIN_CID_ENTRY1)
    }));

    let dst = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: "restore-target".into(),
    };
    crate::store::bucket::create(h.state.store.db(), &dst.bucket, None)
        .await
        .unwrap();
    assert!(
        signed_put_bucket_versioning(&dst, "Enabled")
            .await
            .status()
            .is_success()
    );
    let mut request = json!({"mode":"apply", "path":"a", "destination_bucket":dst.bucket, "destination_key":"copy"});
    let restored = snapshot(&h, Some(request.clone())).await;
    let head = signed_head(&dst, "copy", None).await;
    assert_eq!(head.headers()["x-amz-meta-owner"], "alice");
    assert_eq!(head.headers()["cache-control"], "max-age=42");
    let version = head.headers()["x-amz-version-id"].to_str().unwrap();
    assert_eq!(restored["items"][0]["destination_version_id"], version);
    let tags = signed_get_object_tagging(&dst, "copy")
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(
        tagging_pairs(&tags),
        vec![("team".to_owned(), "blue".to_owned())]
    );
    for (conflict, status) in [
        ("fail", "conflict"),
        ("skip", "skipped"),
        ("overwrite", "restored"),
    ] {
        request["conflict"] = json!(conflict);
        let response = snapshot(&h, Some(request.clone())).await;
        assert_eq!(response["items"][0]["status"], status);
    }
    assert_ne!(
        signed_head(&dst, "copy", None).await.headers()["x-amz-version-id"],
        version
    );
}
