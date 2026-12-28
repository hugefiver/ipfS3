use crate::{
    common::{PIN_CID_ENTRY1, PIN_CID_ENTRY2},
    support::{cors::start_harness, sigv4::send_sigv4},
};
use http::{HeaderMap, Method, StatusCode};
use sea_orm::ConnectionTrait;
use serde_json::{Value, json};

#[tokio::test]
async fn exported_pages_are_portable_sync_inputs() {
    let h = start_harness().await;
    h.publish_plain_object("p/a b", PIN_CID_ENTRY1, 4).await;
    h.publish_plain_object("p/z", PIN_CID_ENTRY2, 8).await;
    h.state.store.db().execute_unprepared(r#"UPDATE objects SET content_type='text/plain', metadata='{"lang":"en","ipfs-s3:http":{"cache_control":"private","expires":null},"ipfs-s3:multipart-layout":{"parts":[1]}}' WHERE key='p/a b';
    INSERT INTO object_tags (object_id,key,value) SELECT id,'ipfs-s3:zip-root','true' FROM objects WHERE key='p/a b';
    INSERT INTO object_tags (object_id,key,value) SELECT id,'color','red' FROM objects WHERE key='p/a b'"#).await.unwrap();
    let request = async |method: Method, query: &[(&str, &str)], body: Vec<u8>| {
        send_sigv4(
            method,
            &h.endpoint,
            &h.bucket,
            "",
            query,
            body,
            HeaderMap::new(),
            "test",
        )
        .await
    };
    let export = ("ipfs3-export", "manifest");
    let prefix = ("prefix", "p/");
    let first = request(Method::GET, &[export, prefix, ("max-keys", "1")], vec![]).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["x-ipfs3-next-start-after"], "a%20b");
    let bytes = first.bytes().await.unwrap();
    let page: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        page,
        json!({"files":[{"path":"a b","size":4,"cid":PIN_CID_ENTRY1,"content_type":"text/plain","metadata":{"lang":"en"},"tags":[{"key":"color","value":"red"}],"http":{"cache_control":"private"}}]})
    );
    let preview = request(
        Method::PUT,
        &[("ipfs3-sync", "preflight"), prefix],
        bytes.to_vec(),
    )
    .await;
    let status = preview.status();
    let body = preview.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["unchanged"],
        json!(["a b"])
    );
    let second = request(
        Method::GET,
        &[export, prefix, ("start-after", "a b")],
        vec![],
    )
    .await;
    assert!(!second.headers().contains_key("x-ipfs3-next-start-after"));
    assert_eq!(
        serde_json::from_slice::<Value>(&second.bytes().await.unwrap()).unwrap()["files"][0]["path"],
        "z"
    );
    assert_eq!(h.kubo_request_count().await, 0);
}

#[tokio::test]
async fn export_rejects_unrepresentable_paths_before_paging() {
    let h = start_harness().await;
    for key in [
        "root/",
        "root/z",
        "marker/d/",
        "gap/d//f",
        "conflict/a",
        "conflict/a/b",
    ] {
        h.publish_plain_object(key, PIN_CID_ENTRY1, 4).await;
    }
    for prefix in ["root/", "marker/", "gap/", "conflict/"] {
        let response = send_sigv4(
            Method::GET,
            &h.endpoint,
            &h.bucket,
            "",
            &[
                ("ipfs3-export", "manifest"),
                ("prefix", prefix),
                ("max-keys", "1"),
            ],
            vec![],
            HeaderMap::new(),
            "test",
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{prefix}");
    }
}
