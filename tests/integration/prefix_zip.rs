use async_zip::base::read::mem::ZipFileReader;
use http::{HeaderMap, Method, StatusCode, header::CONTENT_TYPE};
use ipfs_s3_gateway::{config::Config, state::AppState, store};
use sea_orm::ConnectionTrait;

use crate::{
    common::{
        OwnedTestEndpoint, PIN_CID_ENTRY1, PIN_CID_ENTRY2, scripted, signed_put_with_tagging,
    },
    support::{
        cors::{default_import_coordinator, start_gateway, start_harness},
        decompress::start_kubo_harness,
        sigv4::{presign_sigv4_query, send_sigv4},
    },
};

const SELECTOR: &str = "ipfs3-zip-prefix";

#[tokio::test]
async fn zip_extracts_relative_utf8_paths_from_one_literal_prefix() {
    let h = start_harness().await;
    h.seed_plain_object("p/a", PIN_CID_ENTRY1, b"first").await;
    h.seed_plain_object("p/目录/猫.txt", PIN_CID_ENTRY2, b"second")
        .await;
    for key in [
        "P/outside",
        "unsafe/../escape",
        "clash/a",
        "clash/a/b",
        "secret/file",
    ] {
        h.publish_plain_object(key, PIN_CID_ENTRY1, 5).await;
    }
    h.state
        .store
        .db()
        .execute_unprepared("UPDATE objects SET encrypted=true WHERE key='secret/file'")
        .await
        .unwrap();
    let get = async |prefix: &str| {
        send_sigv4(
            Method::GET,
            &h.endpoint,
            &h.bucket,
            "",
            &[(SELECTOR, prefix)],
            vec![],
            HeaderMap::new(),
            "test",
        )
        .await
    };
    let url = format!("{}/{}?{SELECTOR}=p%2F", h.endpoint, h.bucket);
    assert_eq!(
        reqwest::get(url).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(get("missing/").await.status(), StatusCode::NOT_FOUND);
    for prefix in ["p", "unsafe/", "clash/", "secret/"] {
        assert_eq!(
            get(prefix).await.status(),
            StatusCode::BAD_REQUEST,
            "{prefix}"
        );
    }
    assert_eq!(h.kubo_request_count().await, 0);
    let response = get("p/").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/zip");
    let reader = ZipFileReader::new(response.bytes().await.unwrap().to_vec())
        .await
        .unwrap();
    assert_eq!(reader.file().entries().len(), 2);
    for (i, (path, expected)) in [("a", "first"), ("目录/猫.txt", "second")]
        .into_iter()
        .enumerate()
    {
        let mut entry = reader.reader_with_entry(i).await.unwrap();
        assert_eq!(entry.entry().filename().as_str().unwrap(), path);
        let mut bytes = Vec::new();
        entry.read_to_end_checked(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected.as_bytes());
    }
    assert_eq!(h.kubo_request_count().await, 2);
}

#[tokio::test]
async fn a_single_denied_key_prevents_the_whole_presigned_download() {
    let kubo = start_kubo_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_ENTRY1],
        vec![(PIN_CID_ENTRY1, b"same".to_vec())],
    ))
    .await;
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
user = 'reader'
actions = ['ListObjectsV2', 'GetObject']
prefix = 'p/'
[[auth.policy]]
effect = 'deny'
user = 'reader'
actions = ['GetObject']
existing_tags = {{ hidden = 'yes' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    let h = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "zip-bucket".into(),
    };
    store::bucket::create(state.store.db(), &h.bucket, None)
        .await
        .unwrap();
    for (key, tags) in [("p/a/file", "hidden=no"), ("p/b/file", "hidden=yes")] {
        assert_eq!(
            signed_put_with_tagging(&h, key, b"same".to_vec(), tags)
                .await
                .status(),
            StatusCode::OK
        );
    }
    let get = async |prefix: &str| {
        let url = presign_sigv4_query(
            &Method::GET,
            &h.endpoint,
            &h.bucket,
            "",
            &[(SELECTOR, prefix)],
            "reader",
            "reader-key",
            None,
            60,
            chrono::Utc::now(),
        );
        reqwest::get(url).await.unwrap()
    };
    assert_eq!(get("outside/").await.status(), StatusCode::FORBIDDEN);
    assert_eq!(get("p/").await.status(), StatusCode::FORBIDDEN);
    assert!(
        kubo.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() != "/api/v0/cat")
    );
    let allowed = get("p/a/").await;
    assert_eq!(allowed.status(), StatusCode::OK);
    allowed.bytes().await.unwrap();
}
