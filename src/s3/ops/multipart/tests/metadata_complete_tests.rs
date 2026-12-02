use super::*;
use wiremock::matchers::query_param;

fn selected_request(parts: &[(i32, &str)]) -> S3Request<CompleteMultipartUploadInput> {
    let mut request = complete_request("upload-selected", "unused");
    request.input.multipart_upload.as_mut().unwrap().parts = Some(
        parts
            .iter()
            .map(|&(number, etag)| CompletedPart {
                part_number: Some(number),
                e_tag: Some(ETag::Strong(etag.to_owned())),
                ..Default::default()
            })
            .collect(),
    );
    request
}

async fn seed_selected_parts(state: &Arc<AppState>) {
    seed_plain_upload(state, "upload-selected").await;
    for (number, cid, size) in [
        (1, "QmFirst", 5 * 1024 * 1024),
        (2, "QmUnselected", 13),
        (3, "QmLast", 4),
    ] {
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-selected",
            number,
            cid,
            size,
            cid,
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn complete_batches_only_selected_parts_and_concatenates_in_client_order() {
    let kubo = multipart_kubo(&["QmSelectedRoot"]).await;
    for (cid, body) in [
        ("QmFirst", vec![b'A'; 5 * 1024 * 1024]),
        ("QmLast", b"end!".to_vec()),
    ] {
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", cid))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
            .expect(1)
            .mount(&kubo)
            .await;
    }
    let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
    seed_selected_parts(&state).await;
    let response =
        complete_multipart_upload(&state, selected_request(&[(1, "QmFirst"), (3, "QmLast")]))
            .await
            .unwrap();
    assert_eq!(response.output.bucket.as_deref(), Some("test-bucket"));
    assert_eq!(response.output.key.as_deref(), Some("archive.zip"));
    assert_eq!(response.output.e_tag.unwrap().value(), "QmSelectedRoot");
    let object = crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
        .await
        .unwrap();
    assert_eq!(object.size, 5 * 1024 * 1024 + 4);
    assert_eq!(object.etag, "QmSelectedRoot");
    let requests = kubo.received_requests().await.unwrap();
    let add = requests
        .iter()
        .find(|request| request.url.path() == "/api/v0/add")
        .unwrap();
    assert!(add.body.windows(8).any(|bytes| bytes == b"AAAAend!"));
    assert!(!requests.iter().any(|request| {
        request
            .url
            .query_pairs()
            .any(|(name, value)| name == "arg" && value == "QmUnselected")
    }));
    assert!(matches!(
        crate::store::multipart::get_upload(state.store.db(), "upload-selected").await,
        Err(crate::error::AppError::NoSuchUpload(_))
    ));
}

#[tokio::test]
async fn async_primary_multipart_single_part_reuses_cid_without_cat_pin_or_second_add() {
    let kubo = multipart_kubo(&[PIN_ROOT_CID]).await;
    let mut config = crate::config::Config::default_for_test();
    config.storage.primary_pin_mode = crate::config::PrimaryPinMode::Async;
    config.kubo.rpc_url = kubo.uri();
    let state = AppState::new(&config).await.unwrap();
    let db = state.store.db();
    crate::store::bucket::create(db, "test-bucket", None)
        .await
        .unwrap();
    let id = create_multipart_upload(
        &state,
        multipart_create_request("test-bucket", "archive.zip"),
    )
    .await
    .unwrap()
    .output
    .upload_id
    .unwrap();
    upload_part(&state, upload_part_request(&id, b"part"))
        .await
        .unwrap();
    let jobs = Statement::from_string(db.get_database_backend(), "SELECT cid FROM primary_pins");
    assert!(db.query_all(jobs.clone()).await.unwrap().is_empty());
    let result = complete_multipart_upload(&state, complete_request(&id, PIN_ROOT_CID))
        .await
        .unwrap();
    assert_eq!(result.output.e_tag.unwrap().value(), PIN_ROOT_CID);
    assert_eq!(
        db.query_one(jobs)
            .await
            .unwrap()
            .unwrap()
            .try_get_by::<String, _>(0)
            .unwrap(),
        PIN_ROOT_CID
    );
    let calls = kubo.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].url.path(), "/api/v0/add");
}

#[tokio::test]
async fn async_primary_invalid_part_cid_never_settles_part_or_old_upload() {
    let kubo = multipart_kubo(&["invalid-cid"]).await;
    let mut cfg = crate::config::Config::default_for_test();
    cfg.storage.primary_pin_mode = crate::config::PrimaryPinMode::Async;
    cfg.kubo.rpc_url = kubo.uri();
    let state = AppState::new(&cfg).await.unwrap();
    let db = state.store.db();
    crate::store::bucket::create(db, "test-bucket", None)
        .await
        .unwrap();
    seed_plain_upload(&state, "old").await;
    assert!(
        upload_part(&state, upload_part_request("old", b"abc"))
            .await
            .is_err()
    );
    assert!(
        crate::store::multipart::list_parts(db, "old")
            .await
            .unwrap()
            .is_empty()
    );
    crate::store::multipart::upsert_part(db, "old", 1, "invalid-cid", 3, "invalid-cid")
        .await
        .unwrap();
    assert!(
        complete_multipart_upload(&state, complete_request("old", "invalid-cid"))
            .await
            .is_err()
    );
    assert!(crate::store::multipart::get_upload(db, "old").await.is_ok());
    let jobs = Statement::from_string(db.get_database_backend(), "SELECT cid FROM primary_pins");
    assert!(db.query_all(jobs).await.unwrap().is_empty());
}

#[tokio::test]
async fn complete_batch_lookup_preserves_part_validation_before_any_kubo_io() {
    let kubo = MockServer::start().await;
    let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
    seed_selected_parts(&state).await;
    for (parts, code) in [
        (vec![(1, "wrong"), (9, "missing")], "InvalidPart"),
        (vec![(1, "QmFirst"), (9, "missing")], "InvalidPart"),
        (vec![(3, "QmLast"), (1, "QmFirst")], "InvalidPartOrder"),
        (vec![(1, "QmFirst"), (1, "QmFirst")], "InvalidPartOrder"),
        (vec![(2, "QmUnselected"), (3, "QmLast")], "EntityTooSmall"),
    ] {
        let error = complete_multipart_upload_inner(&state, selected_request(&parts))
            .await
            .unwrap_err();
        assert_eq!(error.code().as_str(), code);
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-selected")
                .await
                .is_ok()
        );
        assert_eq!(
            crate::store::multipart::list_parts(state.store.db(), "upload-selected")
                .await
                .unwrap()
                .len(),
            3
        );
    }
    assert!(kubo.received_requests().await.unwrap().is_empty());
}
