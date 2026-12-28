use crate::{
    common::{OwnedTestEndpoint, signed_delete_object, signed_put_object_tagging},
    support::{
        cors::{CorsHarness, start_harness},
        sigv4::send_sigv4,
    },
};
use http::{HeaderMap, Method, StatusCode};
use serde_json::{Value, json};
use wiremock::{
    Mock, Request, ResponseTemplate,
    matchers::{path, query_param},
};

const LEAF: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
const CHILD: &str = "bafybeihrxfd2dqlx5iombahj3tfucr5kcjmev4tgfr7l5nqm57bl4rsptq";
const ROOT: &str = "bafybeib4r26s6xrk5uqyy6k5lkwxmrsfecmfxluvlz44b2qnt3rottiw3u";
const VERSION: (&str, &str) = ("versionId", ROOT);
const CURRENT: (&str, &str) = ("against", "current");

async fn request(
    h: &CorsHarness,
    method: Method,
    op: &str,
    args: &[(&str, &str)],
) -> reqwest::Response {
    let mut query = vec![("ipfs3-snapshot", op), ("prefix", "p/")];
    query.extend_from_slice(args);
    send_sigv4(
        method,
        &h.endpoint,
        &h.bucket,
        "",
        &query,
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn get(h: &CorsHarness, op: &str, args: &[(&str, &str)]) -> Value {
    let response = request(h, Method::GET, op, args).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
    response.json().await.unwrap()
}

async fn mount_builder(h: &CorsHarness) {
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{LEAF}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":LEAF,"CumulativeSize":0})),
        )
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/dag/put"))
        .respond_with(|req: &Request| {
            let cid = if String::from_utf8_lossy(&req.body).contains("tagged") {
                ROOT
            } else {
                CHILD
            };
            ResponseTemplate::new(200).set_body_json(json!({"Cid":{"/":cid}}))
        })
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/pin/add"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[ROOT]})))
        .mount(&h.kubo)
        .await;
}

#[tokio::test]
async fn browse_retains_deleted_files_and_diff_pages_only_changed_paths() {
    let h = start_harness().await;
    let endpoint = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: h.bucket.clone(),
    };
    for key in ["p/dir/猫", "p/dir2", "p/tagged"] {
        h.publish_plain_object(key, LEAF, 0).await;
    }
    mount_builder(&h).await;
    let saved = request(&h, Method::POST, "save", &[]).await;
    assert_eq!(
        saved.status(),
        StatusCode::OK,
        "{}",
        saved.text().await.unwrap()
    );
    assert_eq!(saved.json::<Value>().await.unwrap()["version"], ROOT);

    assert_eq!(
        signed_delete_object(&endpoint, "p/dir/猫").await.status(),
        StatusCode::NO_CONTENT
    );
    h.publish_plain_object("p/new", LEAF, 0).await;
    assert_eq!(
        signed_put_object_tagging(&endpoint, "p/tagged", &[("team", "blue")])
            .await
            .status(),
        StatusCode::OK
    );
    let page = get(&h, "diff", &[VERSION, CURRENT, ("max-keys", "2")]).await;
    assert_eq!(page["removed"], json!(["dir/猫"]));
    assert_eq!(page["added"], json!(["new"]));
    assert_eq!(page["modified"], json!([]));
    assert_eq!(page["next_start_after"], "new");
    let tail = get(&h, "diff", &[VERSION, CURRENT, ("start-after", "new")]).await;
    assert_eq!(tail["modified"], json!(["tagged"]));
    assert_eq!(tail["is_truncated"], false);
    for key in ["p/new", "p/dir2", "p/tagged"] {
        assert_eq!(
            signed_delete_object(&endpoint, key).await.status(),
            StatusCode::NO_CONTENT
        );
    }
    let empty = get(&h, "diff", &[VERSION, CURRENT]).await;
    assert_eq!(empty["removed"], json!(["dir/猫", "dir2", "tagged"]));
    let sub = get(&h, "browse", &[VERSION, ("path", "dir")]).await;
    assert_eq!(sub["files"].as_array().unwrap().len(), 1);
    assert_eq!(sub["files"][0]["path"], "dir/猫");
    assert_eq!(sub["files"][0]["cid"], LEAF);
    let page = get(
        &h,
        "browse",
        &[VERSION, ("start-after", "dir/猫"), ("max-keys", "1")],
    )
    .await;
    assert_eq!(page["next_start_after"], "dir2");
    let file = get(&h, "browse", &[VERSION, ("path", "tagged")]).await;
    assert_eq!(file["files"][0]["tags"], json!([]));
}

#[tokio::test]
async fn diff_compares_effective_http_properties_of_retained_files() {
    use sea_orm::ConnectionTrait;
    let h = start_harness().await;
    h.publish_plain_object("p/tagged", LEAF, 0).await;
    mount_builder(&h).await;
    let db = h.state.store.db();
    db.execute_unprepared(r#"UPDATE objects SET metadata='{"ipfs-s3:http":{"cache_control":"private"}}' WHERE key='p/tagged'"#).await.unwrap();
    assert_eq!(
        request(&h, Method::POST, "save", &[]).await.status(),
        StatusCode::OK
    );
    // Retained and current records can each contain explicit nulls for omitted headers.
    db.execute_unprepared("UPDATE directory_snapshot_details SET manifest=json_set(manifest,'$[0].http.expires',NULL)").await.unwrap();
    assert_eq!(
        get(&h, "diff", &[VERSION, CURRENT]).await["modified"],
        json!([])
    );
    db.execute_unprepared(r#"UPDATE objects SET metadata='{"ipfs-s3:http":{"cache_control":"public","expires":null}}' WHERE key='p/tagged'"#).await.unwrap();
    assert_eq!(
        get(&h, "diff", &[VERSION, CURRENT]).await["modified"],
        json!(["tagged"])
    );
}

#[tokio::test]
async fn hidden_tags_are_not_disclosed_or_dropped_and_do_not_hide_metadata_changes() {
    use crate::{
        common::{signed_get_object_tagging, tagging_pairs},
        support::cors::start_gateway,
    };
    use ipfs_s3_gateway::{
        auth::GatewayCredentials, crypto::key::MasterKey, state::AppState, store::Store,
    };
    use sea_orm::ConnectionTrait;
    use std::sync::Arc;
    let mut h = start_harness().await;
    let original = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: h.bucket.clone(),
    };
    h.publish_plain_object("p/tagged", LEAF, 0).await;
    h.state
        .store
        .db()
        .execute_unprepared("UPDATE objects SET content_type=NULL WHERE key='p/tagged'")
        .await
        .unwrap();
    assert_eq!(
        signed_put_object_tagging(&original, "p/tagged", &[("color", "red")])
            .await
            .status(),
        StatusCode::OK
    );
    mount_builder(&h).await;
    assert_eq!(
        request(&h, Method::POST, "save", &[]).await.status(),
        StatusCode::OK
    );
    h.state
        .store
        .db()
        .execute_unprepared("UPDATE objects SET content_type='text/plain' WHERE key='p/tagged'")
        .await
        .unwrap();
    let config = toml::from_str(
        r#"
        [[auth.credentials]]
        access_key = 'test'
        secret_key = 'test'
        [[auth.policy]]
        effect = 'allow'
        user = 'test'
        actions = ['ManageDirectoryRoot','ListObjectsV2','CopyObject','GetObject','PutObject']
        [[auth.policy]]
        effect = 'deny'
        user = 'test'
        actions = ['GetObjectTagging']
    "#,
    )
    .unwrap();
    let restricted = Arc::new(AppState {
        kubo: h.state.kubo.clone(),
        cold_kubo: None,
        store: Store::new(h.state.store.db().clone()),
        credentials: GatewayCredentials::from_config(&config).unwrap(),
        master_key: MasterKey::from_hex(&"0".repeat(64)).unwrap(),
        pinning: h.state.pinning.clone(),
    });
    let server = start_gateway(restricted, h.imports.clone()).await;
    h.endpoint.clone_from(&server.endpoint);
    let page = get(&h, "browse", &[VERSION]).await;
    assert!(page["files"][0].get("tags").is_none());
    assert_eq!(
        get(&h, "diff", &[VERSION, CURRENT]).await["modified"],
        json!(["tagged"])
    );
    Mock::given(path("/api/v0/pin/add"))
        .and(query_param("arg", LEAF))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[LEAF]})))
        .with_priority(1)
        .mount(&h.kubo)
        .await;
    let response = send_sigv4(
        Method::POST,
        &h.endpoint,
        &h.bucket,
        "",
        &[("ipfs3-snapshot", "restore"), ("prefix", "p/"), VERSION],
        br#"{"mode":"apply","destination_prefix":"copy/"}"#.to_vec(),
        HeaderMap::new(),
        "test",
    )
    .await;
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["items"][0]["status"], "restored", "{body}");
    assert!(body["items"][0].get("tags").is_none());
    let tags = signed_get_object_tagging(&original, "copy/tagged")
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(
        tagging_pairs(&tags),
        vec![("color".to_owned(), "red".to_owned())]
    );
}

#[tokio::test]
async fn legacy_latest_uses_offline_files_without_inventing_attributes() {
    let h = start_harness().await;
    h.publish_plain_object("p/tagged", LEAF, 0).await;
    mount_builder(&h).await;
    let latest = send_sigv4(
        Method::POST,
        &h.endpoint,
        &h.bucket,
        "",
        &[("ipfs3-directory-root", "latest"), ("prefix", "p/")],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(latest.status(), StatusCode::OK);
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{ROOT}")))
        .and(query_param("offline", "true"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":ROOT,"Type":"directory"})),
        )
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/ls"))
        .and(query_param("arg",ROOT))
        .and(query_param("offline","true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Objects":[{"Hash":ROOT,"Links":[{"Name":"tagged","Hash":LEAF,"Type":2,"Size":0}]}]})))
        .mount(&h.kubo).await;
    let legacy = get(&h, "browse", &[("versionId", "latest")]).await;
    assert_eq!(
        legacy["files"],
        json!([{"path":"tagged","cid":LEAF,"size":0}])
    );
    assert_eq!(
        request(&h, Method::POST, "save", &[]).await.status(),
        StatusCode::OK
    );
    let diff = get(&h, "diff", &[VERSION, ("against", "latest")]).await;
    assert_eq!(diff["modified"], json!([]));
    h.publish_plain_object("p/tagged", CHILD, 0).await;
    let diff = get(&h, "diff", &[("versionId", "latest"), CURRENT]).await;
    assert_eq!(diff["modified"], json!(["tagged"]));
}

#[tokio::test]
async fn snapshot_reads_reject_invalid_selectors_before_loading() {
    let h = start_harness().await;
    for (op, args) in [
        ("browse", vec![]),
        ("browse", vec![VERSION, ("path", "../other")]),
        ("browse", vec![VERSION, CURRENT]),
        ("diff", vec![VERSION]),
        ("diff", vec![VERSION, CURRENT, ("max-keys", "0")]),
    ] {
        assert_eq!(
            request(&h, Method::GET, op, &args).await.status(),
            StatusCode::BAD_REQUEST,
            "{op} {args:?}"
        );
    }
    assert_eq!(
        request(&h, Method::POST, "browse", &[VERSION])
            .await
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
}
