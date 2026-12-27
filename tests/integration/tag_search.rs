use crate::{
    common::{
        OwnedTestEndpoint, signed_delete_object, signed_delete_object_version,
        signed_put_bucket_versioning, signed_put_object_tagging, signed_put_with_tagging,
        standard_script,
    },
    support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::{S3TestEndpoint, start_harness, start_kubo_harness},
        sigv4::{presign_sigv4_query, send_sigv4},
    },
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{config::Config, state::AppState, store};
use serde_json::{Value, json};

const SEARCH: [(&str, &str); 3] = [
    ("ipfs3-tag-search", ""),
    ("tag-key", "team"),
    ("tag-value", "red"),
];

async fn get(h: &impl S3TestEndpoint, query: &[(&str, &str)]) -> reqwest::Response {
    send_sigv4(
        Method::GET,
        h.endpoint(),
        h.bucket(),
        "",
        query,
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn put(h: &impl S3TestEndpoint, key: &str, tags: &str) {
    let response = signed_put_with_tagging(h, key, b"hello world".to_vec(), tags).await;
    assert_eq!(response.status(), StatusCode::OK);
}

async fn page(response: reqwest::Response) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    response.json().await.unwrap()
}

#[tokio::test]
async fn current_tags_follow_replacements_delete_markers_and_bucket_boundaries() {
    let h = start_harness(standard_script(3)).await;
    let other = OwnedTestEndpoint {
        endpoint: h.endpoint.clone(),
        bucket: "other-bucket".into(),
    };
    store::bucket::create(h.state.store.db(), &other.bucket, None)
        .await
        .unwrap();
    put(&other, "outside", "team=red").await;
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    put(&h, "doc", "team=red").await;
    assert_eq!(page(get(&h, &SEARCH).await).await["keys"], json!(["doc"]));
    put(&h, "doc", "team=blue").await;
    assert_eq!(page(get(&h, &SEARCH).await).await["keys"], json!([]));
    assert_eq!(
        signed_put_object_tagging(&h, "doc", &[("team", "red")])
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(page(get(&h, &SEARCH).await).await["keys"], json!(["doc"]));
    let deleted = signed_delete_object(&h, "doc").await;
    let marker = deleted.headers()["x-amz-version-id"].to_str().unwrap();
    assert_eq!(page(get(&h, &SEARCH).await).await["keys"], json!([]));
    assert_eq!(
        signed_delete_object_version(&h, "doc", Some(marker))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(page(get(&h, &SEARCH).await).await["keys"], json!(["doc"]));
}

#[tokio::test]
async fn rejects_unsigned_conflicting_and_duplicate_queries() {
    let h = start_harness(standard_script(0)).await;
    let url = format!(
        "{}/{}?ipfs3-tag-search&tag-key=team&tag-value=red",
        h.endpoint, h.bucket
    );
    assert_eq!(
        reqwest::get(url).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get(&h, &SEARCH[..2]).await.status(),
        StatusCode::BAD_REQUEST
    );
    for extra in [
        SEARCH[0],
        SEARCH[1],
        SEARCH[2],
        ("list-type", "2"),
        ("ipfs3-import", ""),
        ("versionId", "null"),
        ("max-keys", "0"),
        ("max-keys", "1001"),
    ] {
        let mut query = SEARCH.to_vec();
        query.push(extra);
        assert_eq!(
            get(&h, &query).await.status(),
            StatusCode::BAD_REQUEST,
            "{extra:?}"
        );
    }
}

#[tokio::test]
async fn presigned_pages_require_both_prefix_grants_and_only_count_readable_matches() {
    let kubo = start_kubo_harness(standard_script(6)).await;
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
actions = ['SearchObjectTags', 'ListObjectsV2', 'GetObject', 'GetObjectTagging']
prefix = 'p/'
[[auth.policy]]
effect = 'allow'
user = 'reader'
actions = ['ListObjectsV2']
prefix = 'list/'
[[auth.policy]]
effect = 'allow'
user = 'reader'
actions = ['SearchObjectTags']
prefix = 'search/'
[[auth.policy]]
effect = 'deny'
user = 'reader'
actions = ['GetObject']
existing_tags = {{ hidden = 'body' }}
[[auth.policy]]
effect = 'deny'
user = 'reader'
actions = ['GetObjectTagging']
existing_tags = {{ hidden = 'tags' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let server = start_gateway(state.clone(), default_import_coordinator()).await;
    let h = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "search-bucket".into(),
    };
    store::bucket::create(state.store.db(), &h.bucket, None)
        .await
        .unwrap();
    for (key, tags) in [
        ("p/a", "team=red&hidden=body"),
        ("p/b", "team=red"),
        ("p/c", "team=red&hidden=tags"),
        ("p/d", "team=red"),
        ("p/e", "team=red&hidden=body"),
        ("P/b", "team=red"),
    ] {
        put(&h, key, tags).await;
    }
    let reader = async |prefix: &str, after: &str| {
        let mut query = SEARCH.to_vec();
        query.extend([
            ("prefix", prefix),
            ("max-keys", "1"),
            ("start-after", after),
        ]);
        let url = presign_sigv4_query(
            &Method::GET,
            &h.endpoint,
            &h.bucket,
            "",
            &query,
            "reader",
            "reader-key",
            None,
            60,
            chrono::Utc::now(),
        );
        reqwest::get(url).await.unwrap()
    };
    for prefix in ["list/", "search/"] {
        assert_eq!(reader(prefix, "").await.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(
        page(reader("p/", "").await).await,
        json!({"keys":["p/b"], "is_truncated":true, "next_start_after":"p/b"})
    );
    assert_eq!(
        page(reader("p/", "p/b").await).await,
        json!({"keys":["p/d"], "is_truncated":false, "next_start_after":null})
    );
}
