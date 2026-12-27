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
    let bounds = |number| {
        crate::store::multipart::layout::bounds(
            object.metadata.as_ref(),
            object.size as u64,
            number,
        )
        .unwrap()
    };
    assert_eq!(bounds(2), None);
    assert_eq!(bounds(3), Some((5 * 1024 * 1024, object.size as u64, 2)));
    let requests = kubo.received_requests().await.unwrap();
    let add = requests
        .iter()
        .find(|request| request.url.path() == "/api/v0/add")
        .unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        add.url
            .query_pairs()
            .any(|(key, value)| key == "pin" && value == "true")
    );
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
async fn completion_checks_only_assembled_parts_even_without_client_etags() {
    let kubo = multipart_kubo(&[]).await;
    let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
    let db = state.store.db();
    seed_selected_parts(&state).await;
    let mut req = selected_request(&[(3, "QmLast")]);
    req.input
        .multipart_upload
        .as_mut()
        .unwrap()
        .parts
        .as_mut()
        .unwrap()[0]
        .e_tag = None;
    let stale = complete_multipart_upload_inner(&state, req).await.unwrap();
    crate::store::multipart::upsert_part(db, "upload-selected", 3, "QmNew", 4, "QmNew")
        .await
        .unwrap();
    let error = finalize_completed_multipart_archive(&state, &stale)
        .await
        .unwrap_err();
    assert_eq!(error.code().as_str(), "InvalidPart");

    let current = complete_multipart_upload_inner(&state, selected_request(&[(3, "QmNew")]))
        .await
        .unwrap();
    crate::store::multipart::upsert_part(db, "upload-selected", 2, "QmOther", 5, "QmOther")
        .await
        .unwrap();
    finalize_completed_multipart_archive(&state, &current)
        .await
        .unwrap();
    let object = crate::store::object::get_latest(db, "test-bucket", "archive.zip")
        .await
        .unwrap();
    assert_eq!(object.cid, "QmNew");
}

#[tokio::test]
async fn sync_pin_failure_preserves_selected_parts_and_never_publishes() {
    let kubo = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v0/add"))
        .and(query_param("pin", "true"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("{\"Hash\":\"QmUnconfirmed\"}\n{\"Message\":\"pin failed\"}\n"),
        )
        .expect(2)
        .mount(&kubo)
        .await;
    for (cid, size) in [("QmFirst", 5 * 1024 * 1024), ("QmLast", 4)] {
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", cid))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![0; size]))
            .expect(1)
            .mount(&kubo)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/api/v0/pin/add"))
        .and(query_param("arg", "QmLast"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"Pins": ["QmOther"]})),
        )
        .expect(1)
        .mount(&kubo)
        .await;
    let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
    seed_selected_parts(&state).await;
    let db = state.store.db();
    let before = crate::store::multipart::list_parts(db, "upload-selected")
        .await
        .unwrap();
    assert!(
        upload_part(&state, upload_part_request("upload-selected", b"replace"))
            .await
            .is_err()
    );
    for parts in [&[(3, "QmLast")][..], &[(1, "QmFirst"), (3, "QmLast")]] {
        assert!(
            complete_multipart_upload(&state, selected_request(parts))
                .await
                .is_err()
        );
    }
    assert_eq!(
        crate::store::multipart::list_parts(db, "upload-selected")
            .await
            .unwrap(),
        before
    );
    assert!(
        crate::store::multipart::get_upload(db, "upload-selected")
            .await
            .is_ok()
    );
    assert_eq!(
        crate::store::entities::object::Entity::find()
            .count(db)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn sync_complete_rejects_short_plaintext_cat_before_publishing() {
    let kubo = multipart_kubo(&["QmRoot"]).await;
    Mock::given(method("POST"))
        .and(path("/api/v0/cat"))
        .and(query_param("arg", "QmFirst"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"short"))
        .expect(1)
        .mount(&kubo)
        .await;
    let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
    seed_selected_parts(&state).await;
    let error =
        complete_multipart_upload(&state, selected_request(&[(1, "QmFirst"), (3, "QmLast")]))
            .await
            .unwrap_err();
    assert_eq!(error.code().as_str(), "InvalidPart");
    assert!(
        crate::store::multipart::get_upload(state.store.db(), "upload-selected")
            .await
            .is_ok()
    );
    assert_eq!(
        crate::store::entities::object::Entity::find()
            .count(state.store.db())
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn sse_c_complete_checks_second_cat_size_after_authentication() {
    for mode in [
        crate::config::PrimaryPinMode::Sync,
        crate::config::PrimaryPinMode::Async,
    ] {
        check_second_cat_size(mode).await;
    }
}

async fn check_second_cat_size(mode: crate::config::PrimaryPinMode) {
    let kubo = multipart_kubo(&[PIN_ROOT_CID]).await;
    let headers = valid_sse_c_headers();
    let key = extract_sse_c_key(&headers).unwrap();
    let responses = Mutex::new(
        [
            fixed_encrypted_chunk(&key, 1, b"part"),
            fixed_encrypted_chunk(&key, 2, b"longer"),
        ]
        .into_iter(),
    );
    Mock::given(method("POST"))
        .and(path("/api/v0/cat"))
        .and(query_param("arg", "QmPart"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(200).set_body_bytes(responses.lock().unwrap().next().unwrap())
        })
        .expect(2)
        .mount(&kubo)
        .await;
    let state = multipart_state_with_pin_mode(&kubo, mode).await;
    let mut create = multipart_create_request("test-bucket", "archive.zip");
    create.headers = headers.clone();
    let id = create_multipart_upload(&state, create)
        .await
        .unwrap()
        .output
        .upload_id
        .unwrap();
    let db = state.store.db();
    crate::store::multipart::upsert_part(db, &id, 1, "QmPart", 4, "QmPart")
        .await
        .unwrap();
    let mut complete = complete_request(&id, "QmPart");
    complete.headers = headers;
    assert_eq!(
        complete_multipart_upload(&state, complete)
            .await
            .unwrap_err()
            .code()
            .as_str(),
        "InvalidPart"
    );
    assert!(crate::store::multipart::get_part(db, &id, 1).await.is_ok());
    assert_eq!(
        crate::store::entities::object::Entity::find()
            .count(db)
            .await
            .unwrap(),
        0
    );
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
    let object = crate::store::object::get_latest(db, "test-bucket", "archive.zip")
        .await
        .unwrap();
    assert_eq!(
        crate::store::multipart::layout::bounds(object.metadata.as_ref(), 4, 1).unwrap(),
        Some((0, 4, 1))
    );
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
    assert!(
        calls[0]
            .url
            .query_pairs()
            .any(|(k, v)| k == "pin" && v == "false")
    );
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
