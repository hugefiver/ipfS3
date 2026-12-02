use super::{HEADER, LEAF, PREFIX, SELECTOR, assert_roots, signed_owner, xml_text};
use crate::support::{
    cors::{default_import_coordinator, start_gateway},
    decompress::{KuboScript, start_kubo_harness},
    sigv4::{presign_sigv4_query, send_sigv4},
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{config::Config, state::AppState};

const BUCKET: &str = "directory-root-bucket";

#[tokio::test]
async fn root_management_requires_signed_write_access_and_reads_every_current_key() {
    let kubo = start_kubo_harness(KuboScript::repeated_add(LEAF, 2, Default::default())).await;
    let config: Config = toml::from_str(&format!(
        r#"
[kubo]
rpc_url = {:?}
[storage]
database_url = 'sqlite::memory:'
[[auth.credentials]]
access_key = 'test'
secret_key = 'test'
[[auth.credentials]]
access_key = 'reader'
secret_key = 'reader-key'
[[auth.policy]]
effect = 'allow'
user = 'test'
actions = ['CreateBucket']
[[auth.policy]]
effect = 'deny'
bucket = '{BUCKET}'
actions = ['GetObject']
existing_tags = {{ hidden = 'yes' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    let endpoint = &server.endpoint;
    let mut acl = HeaderMap::new();
    acl.insert("x-amz-acl", "public-read".parse().unwrap());
    let created = send_sigv4(Method::PUT, endpoint, BUCKET, "", &[], vec![], acl, "test").await;
    assert_eq!(created.status(), StatusCode::OK);
    put_file(endpoint, "p/a", HeaderMap::new()).await;
    let calls_before_denials = kubo.server.received_requests().await.unwrap().len();

    let client = reqwest::Client::new();
    let bucket_url = format!("{endpoint}/{BUCKET}");
    let reader_url = |method: &Method, query: &[(&str, &str)]| {
        presign_sigv4_query(
            method,
            endpoint,
            BUCKET,
            "",
            query,
            "reader",
            "reader-key",
            None,
            60,
            chrono::Utc::now(),
        )
    };
    let page = [("list-type", "2"), PREFIX, ("max-keys", "1")];
    let public = client
        .get(format!("{bucket_url}?list-type=2&prefix=p%2F"))
        .send()
        .await
        .unwrap();
    assert_eq!(public.status(), StatusCode::OK);
    let reader = client
        .get(reader_url(&Method::GET, &page))
        .send()
        .await
        .unwrap();
    assert_eq!(reader.status(), StatusCode::OK);

    let root = [(SELECTOR, "latest"), PREFIX];
    for method in [Method::POST, Method::DELETE] {
        let unsigned = client
            .request(
                method.clone(),
                format!("{bucket_url}?{SELECTOR}=latest&prefix=p%2F"),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(
            unsigned.status(),
            StatusCode::FORBIDDEN,
            "anonymous {method}"
        );
        let url = reader_url(&method, &root);
        let read_only = client.request(method.clone(), url).send().await.unwrap();
        assert_eq!(
            read_only.status(),
            StatusCode::FORBIDDEN,
            "read-only {method}"
        );
    }
    assert_eq!(
        kubo.server.received_requests().await.unwrap().len(),
        calls_before_denials
    );

    let mut tags = HeaderMap::new();
    tags.insert("x-amz-tagging", "hidden=yes".parse().unwrap());
    put_file(endpoint, "p/z", tags).await;
    let calls_after_puts = kubo.server.received_requests().await.unwrap().len();
    let ordinary = signed_owner(Method::GET, endpoint, BUCKET, "", &page).await;
    assert_eq!(ordinary.status(), StatusCode::OK);
    let xml = ordinary.text().await.unwrap();
    assert_eq!(xml_text(&xml, "Key").as_deref(), Some("p/a"));
    assert_eq!(xml_text(&xml, "IsTruncated").as_deref(), Some("true"));
    let denied = signed_owner(Method::POST, endpoint, BUCKET, "", &root).await;
    assert_eq!(
        denied.status(),
        StatusCode::FORBIDDEN,
        "tag denial beyond the first page"
    );
    assert!(!denied.headers().contains_key(HEADER));
    assert_eq!(
        kubo.server.received_requests().await.unwrap().len(),
        calls_after_puts
    );
    assert_roots(state.store.db(), BUCKET, &[]).await;
    server.shutdown().await;
}

async fn put_file(endpoint: &str, key: &str, headers: HeaderMap) {
    let response = send_sigv4(
        Method::PUT,
        endpoint,
        BUCKET,
        key,
        &[],
        b"file".to_vec(),
        headers,
        "test",
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
}
