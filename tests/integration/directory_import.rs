use crate::{
    common::*,
    support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::{S3TestEndpoint, start_harness},
        sigv4::send_sigv4,
    },
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{
    error::AppError,
    import::{ImportConfig, downloader::SourceDownloader, pipeline::ImportCoordinator},
    state::AppState,
    store,
};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{path, query_param},
};

const ROOT: &str = "bafybeib4r26s6xrk5uqyy6k5lkwxmrsfecmfxluvlz44b2qnt3rottiw3u";

async fn post(h: &impl S3TestEndpoint, prefix: &str, body: Value) -> reqwest::Response {
    send_sigv4(
        Method::POST,
        h.endpoint(),
        h.bucket(),
        "",
        &[("ipfs3-import-directory", ""), ("prefix", prefix)],
        serde_json::to_vec(&body).unwrap(),
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn mount_directory(kubo: &MockServer, suffix: &str) {
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{ROOT}{suffix}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":ROOT,"Type":"directory"})),
        )
        .mount(kubo)
        .await;
    Mock::given(path("/api/v0/ls"))
        .and(query_param("arg", ROOT))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"Objects":[{"Hash":ROOT,"Links":[
                {"Name":"a", "Hash":PIN_CID_ENTRY1, "Type":2, "Size":3},
                {"Name":"b", "Hash":PIN_CID_ENTRY1, "Type":2, "Size":3}
            ]}]}),
        ))
        .mount(kubo)
        .await;
}

#[tokio::test]
async fn directory_import_resolves_once_and_publishes_selected_subtree() {
    let h = start_harness(scripted(&[], vec![(PIN_CID_ENTRY1, b"abc".to_vec())])).await;
    mount_directory(&h.kubo, "/site/docs").await;
    Mock::given(path("/api/v0/name/resolve"))
        .and(query_param("arg", "/ipns/site.example"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Path":format!("/ipfs/{ROOT}/site")})),
        )
        .expect(1)
        .mount(&h.kubo)
        .await;
    let response = post(
        &h,
        "out/",
        json!({"source":"/ipns/site.example", "subpath":"docs"}),
    )
    .await;
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{text}");
    let result: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(result["cid"], ROOT);
    assert_eq!(result["subpath"], "site/docs");
    assert_eq!(result["items"][0]["status"], "imported");
    for key in ["out/a", "out/b"] {
        assert_signed_body(&h, key, b"abc").await;
    }
    let before = h.kubo.received_requests().await.unwrap().len();
    assert_eq!(
        post(&h, "out/", json!({"source":ROOT,"subpath":"../escape"}))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(h.kubo.received_requests().await.unwrap().len(), before);
}

#[tokio::test]
async fn disabled_and_unauthorized_imports_do_not_pin_or_write() {
    let kubo = MockServer::start().await;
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
actions = ['ImportObject']
prefix = 'out/'
[[auth.policy]]
effect = 'allow'
user = 'test'
actions = ['PutObject']
prefix = 'out/a'
"#,
        kubo.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let bucket = "limited-import";
    store::bucket::create(state.store.db(), bucket, None)
        .await
        .unwrap();
    let disabled = ImportConfig {
        enabled: false,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let downloader = SourceDownloader::production(Arc::new(disabled.clone()));
    let blocked = start_gateway(state.clone(), ImportCoordinator::new(disabled, downloader)).await;
    let mut h = OwnedTestEndpoint {
        endpoint: blocked.endpoint.clone(),
        bucket: bucket.into(),
    };
    assert_eq!(
        post(&h, "out/", json!({"source":ROOT})).await.status(),
        StatusCode::NOT_IMPLEMENTED
    );
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    h.endpoint = server.endpoint.clone();
    assert_eq!(
        post(&h, "other/", json!({"source":ROOT})).await.status(),
        StatusCode::FORBIDDEN
    );
    assert!(kubo.received_requests().await.unwrap().is_empty());
    mount_directory(&kubo, "").await;
    assert_eq!(
        post(&h, "out/", json!({"source":ROOT})).await.status(),
        StatusCode::FORBIDDEN
    );
    assert!(
        kubo.received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() != "/api/v0/pin/add")
    );
    assert!(matches!(
        store::object::get_latest(state.store.db(), bucket, "out/a").await,
        Err(AppError::NoSuchKey(_))
    ));
}
