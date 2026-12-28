use crate::{
    common::{
        IMPORT_TEST_CID_V0, OwnedTestEndpoint, signed_delete_object, signed_put,
        signed_put_bucket_versioning, signed_put_with_tagging, standard_script,
    },
    support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::{KuboScript, S3TestEndpoint, start_harness, start_kubo_harness},
        sigv4::{presign_sigv4_query, send_sigv4},
    },
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{config::Config, state::AppState, store};
use serde_json::{Value, json};

const SEARCH: (&str, &str) = ("ipfs3-search", "");
const USAGE: (&str, &str) = ("ipfs3-usage", "");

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

async fn page(response: reqwest::Response) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    response.json().await.unwrap()
}

#[tokio::test]
async fn search_combines_literal_filters_and_usage_counts_retained_versions() {
    let h = start_harness(KuboScript::repeated_add(
        IMPORT_TEST_CID_V0,
        4,
        Default::default(),
    ))
    .await;
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    for (key, tag) in [
        ("p_/data.txt", "red"),
        ("p_/data.txt", "blue"),
        ("p_/data2.txt", "red"),
        ("px/data.txt", "red"),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "text/plain".parse().unwrap());
        headers.insert("x-amz-tagging", format!("team={tag}").parse().unwrap());
        assert_eq!(
            signed_put(&h, key, &[], b"hello world".to_vec(), headers)
                .await
                .status(),
            StatusCode::OK
        );
    }
    let cid = IMPORT_TEST_CID_V0.parse::<cid::Cid>().unwrap();
    let v1 = cid::Cid::new_v1(cid.codec(), *cid.hash()).to_string();
    let filters = [
        SEARCH,
        ("prefix", "p_/"),
        ("name", "ata"),
        ("suffix", ".txt"),
        ("min-size", "11"),
        ("max-size", "11"),
        ("from", "2000-01-01T00:00:00Z"),
        ("to", "2100-01-01T00:00:00Z"),
        ("content-type", "text/plain"),
        ("storage-class", "STANDARD"),
        ("tag-key", "team"),
        ("tag-value", "red"),
        ("cid", &v1),
    ];
    let result = page(get(&h, &filters).await).await;
    let objects = result["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0]["key"], "p_/data2.txt");
    assert_eq!(objects[0]["size"], 11);
    assert_eq!(objects[0]["storage_class"], "STANDARD");
    for field in [
        ("name", "p_"),
        ("suffix", ".csv"),
        ("max-size", "10"),
        ("content-type", "image/png"),
        ("storage-class", "STANDARD_IA"),
        ("to", "2000-01-01T00:00:00Z"),
    ] {
        assert_eq!(
            page(get(&h, &[SEARCH, field]).await).await["objects"],
            json!([]),
            "{field:?}"
        );
    }
    assert_eq!(
        signed_delete_object(&h, "p_/data2.txt").await.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(page(get(&h, &filters).await).await["objects"], json!([]));
    assert_eq!(
        page(get(&h, &[USAGE]).await).await,
        json!({
            "current_objects":2, "current_bytes":22, "historical_objects":2, "historical_bytes":22,
            "delete_markers":1, "distinct_root_cids":1, "repeated_root_groups":1, "excess_references":3
        })
    );
}

#[tokio::test]
async fn presigned_visibility_limits_tag_filters_paging_and_bucket_usage() {
    let kubo = start_kubo_harness(standard_script(5)).await;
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
actions = ['ListObjectsV2', 'GetObject', 'ListObjectVersions']
[[auth.policy]]
effect = 'allow'
user = 'reader'
actions = ['SearchObjectTags', 'GetObjectTagging']
prefix = 'p/'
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
    store::bucket::create(state.store.db(), &h.bucket, Some("test"))
        .await
        .unwrap();
    for (key, tags) in [
        ("p/a", "team=red&hidden=body"),
        ("p/b", "team=red"),
        ("p/c", "team=red&hidden=tags"),
        ("p/d", "team=red"),
        ("p/e", "team=red&hidden=body"),
    ] {
        assert_eq!(
            signed_put_with_tagging(&h, key, b"hello world".to_vec(), tags)
                .await
                .status(),
            StatusCode::OK
        );
    }
    let reader = async |fields: &[(&str, &str)]| {
        let url = presign_sigv4_query(
            &Method::GET,
            &h.endpoint,
            &h.bucket,
            "",
            fields,
            "reader",
            "reader-key",
            None,
            60,
            chrono::Utc::now(),
        );
        reqwest::get(url).await.unwrap()
    };
    assert_eq!(reader(&[USAGE]).await.status(), StatusCode::FORBIDDEN);
    let mut fields = vec![SEARCH, ("tag-key", "team"), ("tag-value", "red")];
    assert_eq!(reader(&fields).await.status(), StatusCode::FORBIDDEN);
    fields.extend([("prefix", "p/"), ("max-keys", "1")]);
    let first = page(reader(&fields).await).await;
    assert_eq!(first["objects"][0]["key"], "p/b");
    assert_eq!(first["next_start_after"], "p/b");
    assert_eq!(first["is_truncated"], true);
    fields.push(("start-after", "p/b"));
    let last = page(reader(&fields).await).await;
    assert_eq!(last["objects"][0]["key"], "p/d");
    assert_eq!(last["is_truncated"], false);
    assert!(last["next_start_after"].is_null());
    let plain = page(reader(&[SEARCH]).await).await;
    assert_eq!(plain["objects"].as_array().unwrap().len(), 3);
    assert_eq!(plain["objects"][1]["key"], "p/c");
}

#[tokio::test]
async fn reject_unsigned_and_invalid_controls() {
    let h = start_harness(standard_script(0)).await;
    for selector in [SEARCH, USAGE] {
        let url = format!("{}/{}?{}", h.endpoint, h.bucket, selector.0);
        assert_eq!(
            reqwest::get(url).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    for extra in [
        SEARCH,
        USAGE,
        ("tag-key", "team"),
        ("cid", "bad"),
        ("from", "bad"),
        ("min-size", "-1"),
        ("max-keys", "0"),
        ("max-keys", "1001"),
    ] {
        assert_eq!(
            get(&h, &[SEARCH, extra]).await.status(),
            StatusCode::BAD_REQUEST,
            "{extra:?}"
        );
    }
    assert_eq!(
        get(&h, &[USAGE, ("prefix", "p/")]).await.status(),
        StatusCode::BAD_REQUEST
    );
}
