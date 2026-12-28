use crate::support::{
    cors::{CorsHarness, start_harness},
    sigv4::send_sigv4,
};
use http::{HeaderMap, Method, StatusCode};
use sea_orm::{ConnectionTrait, Statement};
use serde_json::{Value, json};
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{path, query_param},
};

const LEAF: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
const ROOT: &str = "bafybeib4r26s6xrk5uqyy6k5lkwxmrsfecmfxluvlz44b2qnt3rottiw3u";
const SAVE: (&str, &str) = ("ipfs3-snapshot", "save");
const LIST: (&str, &str) = ("ipfs3-snapshot", "list");
const ANNOTATE: (&str, &str) = ("ipfs3-snapshot", "annotate");

async fn request(
    h: &CorsHarness,
    method: Method,
    query: &[(&str, &str)],
    body: Option<Value>,
) -> reqwest::Response {
    let mut pairs = vec![("prefix", "p/")];
    pairs.extend_from_slice(query);
    send_sigv4(
        method,
        &h.endpoint,
        &h.bucket,
        "",
        &pairs,
        body.map(|b| b.to_string().into_bytes()).unwrap_or_default(),
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn ok(response: reqwest::Response) -> Value {
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_str(&body).unwrap()
}

async fn directory() -> CorsHarness {
    let h = start_harness().await;
    h.publish_plain_object("p/a", LEAF, 0).await;
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{LEAF}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":LEAF,"CumulativeSize":0})),
        )
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/dag/put"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Cid":{"/":ROOT}})))
        .mount(&h.kubo)
        .await;
    h
}

#[tokio::test]
async fn duplicate_saves_keep_annotations_and_page_alongside_legacy_latest() {
    let h = directory().await;
    Mock::given(path("/api/v0/pin/add"))
        .and(query_param("arg", ROOT))
        .and(query_param("recursive", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[ROOT]})))
        .mount(&h.kubo)
        .await;
    let latest = request(
        &h,
        Method::POST,
        &[("ipfs3-directory-root", "latest")],
        None,
    )
    .await;
    assert_eq!(latest.status(), StatusCode::OK);
    let legacy = ok(request(&h, Method::GET, &[LIST], None).await).await;
    assert_eq!(legacy["versions"][0]["version"], "latest");
    assert!(legacy["versions"][0]["name"].is_null());
    let db = h.state.store.db();
    assert!(
        db.query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT 1 FROM sqlite_schema WHERE name='directory_snapshot_details'"
        ))
        .await
        .unwrap()
        .is_none()
    );

    let saved = ok(request(&h, Method::POST, &[SAVE], Some(json!({"name":"release"}))).await).await;
    assert_eq!(saved["version"], ROOT);
    assert_eq!(saved["cid"], ROOT);
    let annotate = [ANNOTATE, ("versionId", ROOT)];
    ok(request(
        &h,
        Method::POST,
        &annotate,
        Some(json!({"cid":ROOT,"name":"稳定版","note":"keep"})),
    )
    .await)
    .await;
    let stale = request(
        &h,
        Method::POST,
        &annotate,
        Some(json!({"cid":LEAF,"name":"wrong"})),
    )
    .await;
    assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
    ok(request(&h, Method::POST, &[SAVE], None).await).await;

    let first = ok(request(&h, Method::GET, &[LIST, ("max-keys", "1")], None).await).await;
    assert_eq!(first["versions"][0]["name"], "稳定版");
    assert_eq!(first["versions"][0]["note"], "keep");
    assert!(first["versions"][0]["saved_at"].is_string());
    assert_eq!(first["is_truncated"], true);
    assert_eq!(first["next_start_after"], ROOT);
    let last = ok(request(&h, Method::GET, &[LIST, ("start-after", ROOT)], None).await).await;
    assert_eq!(last, legacy);

    let release = request(
        &h,
        Method::DELETE,
        &[("ipfs3-directory-root", "version"), ("versionId", ROOT)],
        None,
    )
    .await;
    assert_eq!(release.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        ok(request(&h, Method::GET, &[LIST], None).await).await,
        legacy
    );
    ok(request(&h, Method::POST, &[SAVE], Some(json!({"name":"new"}))).await).await;
    let page = ok(request(&h, Method::GET, &[LIST], None).await).await;
    assert_eq!(page["versions"][0]["name"], "new");
}

#[tokio::test]
async fn listing_requires_read_access_to_the_retained_files_after_source_deletion() {
    use crate::support::cors::start_gateway;
    use ipfs_s3_gateway::{
        auth::GatewayCredentials, crypto::key::MasterKey, state::AppState, store::Store,
    };
    use std::sync::Arc;

    let mut h = directory().await;
    Mock::given(path("/api/v0/pin/add"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[ROOT]})))
        .mount(&h.kubo)
        .await;
    ok(request(&h, Method::POST, &[SAVE], None).await).await;
    let deleted = send_sigv4(
        Method::DELETE,
        &h.endpoint,
        &h.bucket,
        "p/a",
        &[],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let config = toml::from_str(
        r#"
        [[auth.credentials]]
        access_key = 'test'
        secret_key = 'test'
        [[auth.policy]]
        effect = 'allow'
        user = 'test'
        actions = ['ManageDirectoryRoot','ListObjectsV2']
        [[auth.policy]]
        effect = 'deny'
        user = 'test'
        actions = ['GetObject']
        prefix = 'p/a'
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
    let gateway = start_gateway(restricted, h.imports.clone()).await;
    h.endpoint.clone_from(&gateway.endpoint);
    assert_eq!(
        request(&h, Method::GET, &[LIST], None).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        ok(request(&h, Method::GET, &[LIST, ("start-after", ROOT)], None).await).await["versions"],
        json!([])
    );
}

#[tokio::test]
async fn invalid_controls_and_unconfirmed_recursive_pins_leave_no_snapshot() {
    let h = directory().await;
    for (method, query, status) in [
        (Method::GET, vec![SAVE], StatusCode::METHOD_NOT_ALLOWED),
        (
            Method::POST,
            vec![SAVE, ("versionId", "latest")],
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            vec![LIST, ("max-keys", "0")],
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::POST,
            vec![ANNOTATE, ("versionId", "latest")],
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(request(&h, method, &query, None).await.status(), status);
    }
    assert_eq!(h.kubo_request_count().await, 0);
    Mock::given(path("/api/v0/pin/add"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[LEAF]})))
        .mount(&h.kubo)
        .await;
    assert!(
        request(&h, Method::POST, &[SAVE], None)
            .await
            .status()
            .is_server_error()
    );
    let page = ok(request(&h, Method::GET, &[LIST], None).await).await;
    assert_eq!(page["versions"], json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_save_cannot_publish_into_a_recreated_bucket() {
    use crate::support::decompress::{KuboBlockTarget, block_next_kubo_request};
    use ipfs_s3_gateway::store::bucket;

    let h = directory().await;
    let mut pin = block_next_kubo_request(
        &h.kubo,
        KuboBlockTarget::PinAdd,
        ResponseTemplate::new(200).set_body_json(json!({"Pins":[ROOT]})),
    )
    .await;
    let endpoint = h.endpoint.clone();
    let name = h.bucket.clone();
    let save = tokio::spawn(async move {
        send_sigv4(
            Method::POST,
            &endpoint,
            &name,
            "",
            &[SAVE, ("prefix", "p/")],
            vec![],
            HeaderMap::new(),
            "test",
        )
        .await
    });
    pin.wait_until_blocked().await;
    let deleted = send_sigv4(
        Method::DELETE,
        &h.endpoint,
        &h.bucket,
        "p/a",
        &[],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let db = h.state.store.db();
    bucket::delete(db, &h.bucket).await.unwrap();
    bucket::create(db, &h.bucket, Some("owner")).await.unwrap();
    pin.release();

    assert_eq!(save.await.unwrap().status(), StatusCode::CONFLICT);
    let page = ok(request(&h, Method::GET, &[LIST], None).await).await;
    assert_eq!(page["versions"], json!([]));
}
