use crate::{
    common::{
        IMPORT_CID, IMPORT_TEST_CID_V0, OwnedTestEndpoint, scripted, signed_put,
        signed_put_bucket_versioning, signed_put_with_tagging,
    },
    support::{
        cors::{default_import_coordinator, start_gateway},
        decompress::{S3TestEndpoint, start_harness, start_kubo_harness},
        pinning::{PinningHarnessConfig, start_pinning_harness},
        sigv4::{presign_sigv4_query, send_sigv4},
    },
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{config::Config, pinning::provider::canonical_cid, state::AppState};
use serde_json::{Value, json};
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{path, query_param},
};

const STATUS: (&str, &str) = ("ipfs3-recovery", "");
const REPAIR: (&str, &str) = ("ipfs3-recovery", "repair");

async fn request(
    h: &impl S3TestEndpoint,
    method: Method,
    key: &str,
    args: &[(&str, &str)],
) -> reqwest::Response {
    send_sigv4(
        method,
        h.endpoint(),
        h.bucket(),
        key,
        args,
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn status(h: &impl S3TestEndpoint, key: &str, args: &[(&str, &str)]) -> Value {
    let res = request(h, Method::GET, key, args).await;
    assert_eq!(res.status(), StatusCode::OK);
    res.json().await.unwrap()
}

#[tokio::test]
async fn manual_retry_updates_only_the_selected_historical_version() {
    let h = start_harness(scripted(&[IMPORT_CID, IMPORT_TEST_CID_V0], vec![])).await;
    let key = "dir/file";
    assert_eq!(
        signed_put_with_tagging(&h, key, vec![], "").await.status(),
        StatusCode::OK
    );
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    let latest = signed_put_with_tagging(&h, key, b"other".to_vec(), "").await;
    let version = latest.headers()["x-amz-version-id"].to_str().unwrap();
    let exact = status(&h, key, &[STATUS, ("versionId", version)]).await;
    assert_eq!(exact["cid"], IMPORT_TEST_CID_V0);
    assert_eq!(exact["version_id"], version);
    assert_eq!(exact["storage_class"], "STANDARD");
    assert_eq!(exact["hot"], "incomplete");
    assert_eq!(exact["cold"], "unconfigured");
    assert_eq!(
        request(&h, Method::GET, "", &[STATUS, ("cid", IMPORT_CID)])
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    let old = ("versionId", "null");
    let repair = async || request(&h, Method::POST, key, &[REPAIR, old]).await;
    assert!(!repair().await.status().is_success());
    Mock::given(path("/api/v0/files/stat"))
        .respond_with(ResponseTemplate::new(503).set_body_string("private failure"))
        .up_to_n_times(1)
        .mount(&h.kubo)
        .await;
    let failed = status(&h, key, &[STATUS, old]).await;
    assert_eq!(failed["last_recovery"]["status"], "failed");
    assert_eq!(failed["hot"], "unavailable");
    assert!(!failed.to_string().contains("private failure"));

    Mock::given(path("/api/v0/id"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ID": IMPORT_TEST_CID_V0})))
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/pin/ls"))
        .and(query_param("arg", IMPORT_CID))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"Keys":{(IMPORT_CID): {"Type":"recursive"}}})),
        )
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("offline", "true"))
        .and(query_param("with-local", "true"))
        .and(query_param("arg", format!("/ipfs/{IMPORT_CID}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"Hash":IMPORT_CID, "Type":"file", "Size":0, "WithLocality":true, "Local":true}),
        ))
        .mount(&h.kubo)
        .await;
    let result = repair().await;
    assert_eq!(result.status(), StatusCode::OK);
    let result: Value = result.json().await.unwrap();
    assert_eq!(result["status"], "repaired");
    assert_eq!(result["source"], "local");
    let recovered = status(&h, key, &[STATUS, old]).await;
    assert_eq!(recovered["version_id"], "null");
    assert_eq!(recovered["cid"], IMPORT_CID);
    assert_eq!(recovered["hot"], "complete");
    assert_eq!(recovered["last_recovery"]["status"], "repaired");
    assert!(!recovered.to_string().contains(IMPORT_TEST_CID_V0));
    let current = status(&h, key, &[STATUS]).await;
    assert_eq!(current["version_id"], version);
    assert!(current["last_recovery"].is_null());
    let promoted = request(&h, Method::POST, key, &[("ipfs3-recovery", "promote")]).await;
    assert_eq!(promoted.status(), StatusCode::OK);
    assert_eq!(
        promoted.json::<Value>().await.unwrap()["status"],
        "already_hot"
    );
}

#[tokio::test]
async fn shared_cid_does_not_share_backup_references() {
    let mut config = PinningHarnessConfig::request_one();
    config.pinata_script.clear();
    config.kubo_script = scripted(&[IMPORT_CID, IMPORT_CID], vec![]);
    let h = start_pinning_harness(config).await;
    for (key, tags) in [("pinned", "ipfs-s3%3Apin=true"), ("other", "")] {
        assert_eq!(
            signed_put_with_tagging(&h, key, b"body".to_vec(), tags)
                .await
                .status(),
            StatusCode::OK
        );
    }
    let pinned = status(&h, "pinned", &[STATUS]).await;
    assert_eq!(pinned["references"].as_array().unwrap().len(), 1);
    assert_eq!(pinned["references"][0]["cid"], IMPORT_CID);
    assert_eq!(
        status(&h, "other", &[STATUS]).await["references"],
        json!([])
    );
    h.shutdown().await;
}

#[tokio::test]
async fn cid_discovery_filters_tags_and_public_write_cannot_recover() {
    let kubo =
        start_kubo_harness(scripted(&[IMPORT_TEST_CID_V0, IMPORT_TEST_CID_V0], vec![])).await;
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
actions = ['GetPinningStatus']
existing_tags = {{ visible = 'yes' }}
"#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    let server = start_gateway(state, default_import_coordinator()).await;
    let h = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "recovery-bucket".into(),
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-acl", "public-read-write".parse().unwrap());
    assert_eq!(
        signed_put(&h, "", &[], vec![], headers).await.status(),
        StatusCode::OK
    );
    for (key, tags) in [("p/a", "visible=no"), ("p/b", "visible=yes")] {
        assert_eq!(
            signed_put_with_tagging(&h, key, b"body".to_vec(), tags)
                .await
                .status(),
            StatusCode::OK
        );
    }
    let reader = async |method: Method, key: &str, args: &[(&str, &str)]| {
        let url = presign_sigv4_query(
            &method,
            &h.endpoint,
            &h.bucket,
            key,
            args,
            "reader",
            "reader-key",
            None,
            60,
            chrono::Utc::now(),
        );
        reqwest::Client::new()
            .request(method, url)
            .send()
            .await
            .unwrap()
    };
    let before = kubo.server.received_requests().await.unwrap().len();
    assert_eq!(
        reqwest::get(format!("{}/{}/p/b?ipfs3-recovery", h.endpoint, h.bucket))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        reader(Method::GET, "p/a", &[STATUS]).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        reader(Method::POST, "p/b", &[REPAIR]).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(&h, Method::POST, "p/b", &[REPAIR, STATUS])
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(kubo.server.received_requests().await.unwrap().len(), before);
    let cid = canonical_cid(IMPORT_TEST_CID_V0).unwrap();
    let res = reader(Method::GET, "", &[STATUS, ("cid", &cid), ("prefix", "p/")]).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.json::<Value>().await.unwrap()["key"], "p/b");
}
