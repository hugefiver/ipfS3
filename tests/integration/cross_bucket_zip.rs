use super::common::{
    OwnedTestEndpoint, PIN_CID_ENTRY1, PIN_CID_PART, PIN_CID_ROOT, SINGLE_ENTRY_BYTES,
    assert_s3_error, assert_signed_body, scripted, signed_get, signed_head, signed_put,
    signed_put_bucket_lifecycle_configuration_xml, signed_put_bucket_versioning,
};
use crate::support::{
    cors::{default_import_coordinator, start_gateway},
    decompress::{
        complete_multipart, create_multipart, legal_single_entry_zip, start_harness,
        start_kubo_harness, upload_part,
    },
    lifecycle::start_lifecycle_harness,
    sigv4::send_sigv4,
};
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::{config::Config, state::AppState, store};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};

const TARGET: &str = "ipfs3-zip-target-bucket";

#[tokio::test]
async fn same_key_output_expires_without_changing_versioned_archive() {
    let archive = legal_single_entry_zip();
    let mut assets = start_lifecycle_harness(scripted(
        &[PIN_CID_ROOT, PIN_CID_ENTRY1],
        vec![
            (PIN_CID_ROOT, archive.clone()),
            (PIN_CID_ENTRY1, SINGLE_ENTRY_BYTES.to_vec()),
        ],
    ))
    .await;
    let source = OwnedTestEndpoint {
        endpoint: assets.endpoint.clone(),
        bucket: "archives".into(),
    };
    store::bucket::create(assets.state.store.db(), &source.bucket, None)
        .await
        .unwrap();
    assert_eq!(
        signed_put_bucket_versioning(&source, "Enabled")
            .await
            .status(),
        StatusCode::OK
    );

    let response = signed_put(
        &source,
        "file.txt",
        &[("decompress-zip", ""), (TARGET, &assets.bucket)],
        archive.clone(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let version = &response.headers()["x-amz-version-id"];
    assert_ne!(version, "null");
    assert_signed_body(&assets, "file.txt", SINGLE_ENTRY_BYTES).await;
    assert!(
        assets.version_rows("file.txt").await[0]
            .version_id
            .is_none()
    );

    let config = "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
        <Rule><ID>expire-assets</ID><Status>Enabled</Status><Filter/>\
        <Expiration><Date>2020-01-01T00:00:00Z</Date></Expiration></Rule></LifecycleConfiguration>";
    assert_eq!(
        signed_put_bucket_lifecycle_configuration_xml(&assets, config.into())
            .await
            .status(),
        StatusCode::OK
    );
    assets.run_one_scan_page().await;
    let claim = assets.claim_one_action().await;
    assert_eq!(assets.execute_claim(&claim).await.state, "succeeded");
    assert_eq!(
        signed_get(&assets, "file.txt").await.status(),
        StatusCode::NOT_FOUND
    );
    assert!(assets.version_rows("file.txt").await.is_empty());
    let retained = signed_get(&source, "file.txt").await;
    assert_eq!(retained.status(), StatusCode::OK);
    assert_eq!(&retained.headers()["x-amz-version-id"], version);
    assert_eq!(retained.bytes().await.unwrap().as_ref(), archive.as_slice());
    assets.shutdown().await;
}

#[tokio::test]
async fn output_quota_failure_rolls_back_both_buckets() {
    let archive = legal_single_entry_zip();
    let source = start_harness(scripted(
        &[PIN_CID_ROOT, PIN_CID_ENTRY1],
        vec![(PIN_CID_ROOT, archive.clone())],
    ))
    .await;
    let db = source.state.store.db();
    let assets = OwnedTestEndpoint {
        endpoint: source.endpoint.clone(),
        bucket: "web-assets".into(),
    };
    store::bucket::create(db, &assets.bucket, None)
        .await
        .unwrap();
    db.execute_unprepared(
        "UPDATE buckets SET quota_bytes=CASE WHEN name='web-assets' THEN 1 ELSE 100000 END",
    )
    .await
    .unwrap();
    let response = signed_put(
        &source,
        "archive.zip",
        &[("decompress-zip", ""), (TARGET, &assets.bucket)],
        archive,
        HeaderMap::new(),
    )
    .await;
    assert_s3_error(response, StatusCode::FORBIDDEN, "QuotaExceeded", "").await;
    assert_eq!(
        signed_head(&source, "archive.zip", None).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        signed_head(&assets, "file.txt", None).await.status(),
        StatusCode::NOT_FOUND
    );
    let row = db
        .query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT SUM(used_bytes) AS total FROM buckets",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.try_get::<i64>("", "total").unwrap(), 0);
}

#[tokio::test]
async fn archive_owner_cannot_extract_into_denied_destination_prefix() {
    let kubo = start_kubo_harness(scripted(&[], vec![])).await;
    let config: Config = toml::from_str(&format!(
        r#"
        [kubo]
        rpc_url = {:?}
        [storage]
        database_url = 'sqlite::memory:'
        [[auth.policy]]
        effect = 'deny'
        bucket = 'assets'
        prefix = 'private/'
        actions = ['DecompressZip']
    "#,
        kubo.server.uri()
    ))
    .unwrap();
    let state = AppState::new(&config).await.unwrap();
    for bucket in ["archives", "assets"] {
        store::bucket::create(state.store.db(), bucket, Some("test"))
            .await
            .unwrap();
    }
    let server = start_gateway(state, default_import_coordinator()).await;
    let source = OwnedTestEndpoint {
        endpoint: server.endpoint.clone(),
        bucket: "archives".into(),
    };
    let response = signed_put(
        &source,
        "archive.zip",
        &[("decompress-zip", "private/"), (TARGET, "assets")],
        legal_single_entry_zip(),
        HeaderMap::new(),
    )
    .await;
    assert_s3_error(response, StatusCode::FORBIDDEN, "AccessDenied", "").await;
    assert!(kubo.server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn multipart_complete_uses_captured_destination_and_checks_replay_target() {
    let archive = legal_single_entry_zip();
    let source = start_harness(scripted(
        &[PIN_CID_PART, PIN_CID_ROOT, PIN_CID_ENTRY1],
        vec![
            (PIN_CID_PART, archive.clone()),
            (PIN_CID_ROOT, archive.clone()),
            (PIN_CID_ENTRY1, SINGLE_ENTRY_BYTES.to_vec()),
        ],
    ))
    .await;
    let assets = OwnedTestEndpoint {
        endpoint: source.endpoint.clone(),
        bucket: "assets".into(),
    };
    store::bucket::create(source.state.store.db(), &assets.bucket, None)
        .await
        .unwrap();
    assert_eq!(
        signed_put_bucket_versioning(&assets, "Enabled")
            .await
            .status(),
        StatusCode::OK
    );
    let key = "archive.zip";
    let id = create_multipart(
        &source,
        key,
        &[("decompress-zip", "out/"), (TARGET, &assets.bucket)],
    )
    .await;
    let etag = upload_part(&source, key, &id, 1, archive.clone()).await;
    let response = complete_multipart(&source, key, &id, &[(1, etag.clone())]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers().contains_key("x-amz-version-id"));
    let receipt = response.bytes().await.unwrap();
    assert_signed_body(&source, key, &archive).await;
    assert_signed_body(&assets, "out/file.txt", SINGLE_ENTRY_BYTES).await;
    let output = signed_head(&assets, "out/file.txt", None).await;
    assert_ne!(output.headers()["x-amz-version-id"], "null");
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"{etag}\"</ETag></Part></CompleteMultipartUpload>"
    );
    let replay = async |bucket: &str| {
        send_sigv4(
            Method::POST,
            &source.endpoint,
            &source.bucket,
            key,
            &[("uploadId", &id), (TARGET, bucket)],
            xml.as_bytes().to_vec(),
            HeaderMap::new(),
            "test",
        )
        .await
    };
    assert_eq!(replay(&source.bucket).await.status(), StatusCode::CONFLICT);
    let same = replay(&assets.bucket).await;
    assert_eq!(same.status(), StatusCode::OK);
    assert_eq!(same.bytes().await.unwrap(), receipt);
    assert_eq!(
        signed_head(&source, "out/file.txt", None).await.status(),
        StatusCode::NOT_FOUND
    );
}
