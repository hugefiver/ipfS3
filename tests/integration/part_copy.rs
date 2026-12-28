use super::common::{
    PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, kubo_query_args, scripted,
    signed_get_with_headers, signed_put, signed_put_bucket_versioning, sse_c_headers_for,
    xml_element_text,
};
use crate::support::decompress::{
    TestHarness, complete_multipart_with_headers, create_multipart, create_multipart_with_headers,
    send_upload_part_with_headers, start_harness, upload_part,
};
use crate::support::sigv4::send_sigv4;
use http::{HeaderMap, HeaderName, StatusCode};

async fn copy(harness: &TestHarness, upload: &str, headers: HeaderMap) -> reqwest::Response {
    send_upload_part_with_headers(harness, "destination", upload, 1, vec![], headers).await
}

async fn assert_result(response: reqwest::Response, cid: &str) {
    let status = response.status();
    let xml = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{xml}");
    assert!(xml.contains("<CopyPartResult"), "{xml}");
    assert_eq!(xml_element_text(&xml, "ETag"), format!("\"{cid}\""));
    chrono::DateTime::parse_from_rfc3339(&xml_element_text(&xml, "LastModified")).unwrap();
}

#[tokio::test]
async fn copy_old_version_checks_conditions_and_pins_whole_plain_source() {
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART],
        vec![(PIN_CID_ENTRY1, b"abcdef".to_vec())],
    ))
    .await;
    assert_eq!(
        signed_put_bucket_versioning(&h, "Enabled").await.status(),
        StatusCode::OK
    );
    let original = signed_put(&h, "source", &[], b"abcdef".to_vec(), HeaderMap::new()).await;
    let version = original.headers()["x-amz-version-id"].to_str().unwrap();
    assert_eq!(
        signed_put(&h, "source", &[], b"new".to_vec(), HeaderMap::new())
            .await
            .status(),
        StatusCode::OK
    );
    let upload = create_multipart(&h, "destination", &[]).await;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-copy-source",
        format!("/{}/source?versionId={version}", h.bucket)
            .parse()
            .unwrap(),
    );
    headers.insert("x-amz-copy-source-if-none-match", "*".parse().unwrap());
    assert_eq!(
        copy(&h, &upload, headers.clone()).await.status(),
        StatusCode::PRECONDITION_FAILED
    );
    headers.remove("x-amz-copy-source-if-none-match");
    headers.insert(
        "x-amz-copy-source-if-match",
        original.headers()["etag"].clone(),
    );
    let response = copy(&h, &upload, headers.clone()).await;
    assert_eq!(response.headers()["x-amz-copy-source-version-id"], version);
    assert_result(response, PIN_CID_ENTRY1).await;
    assert_eq!(
        kubo_query_args(&h, "/api/v0/pin/add").await,
        [PIN_CID_ENTRY1]
    );
    assert!(kubo_query_args(&h, "/api/v0/cat").await.is_empty());

    headers.insert("x-amz-copy-source-range", "bytes=1-6".parse().unwrap());
    assert_eq!(
        copy(&h, &upload, headers.clone()).await.status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    headers.insert("x-amz-copy-source-range", "bytes=1-3".parse().unwrap());
    assert_result(copy(&h, &upload, headers).await, PIN_CID_PART).await;
    assert_eq!(h.captured_add_file_bytes().last().unwrap(), b"bcd");
}

#[tokio::test]
async fn short_source_does_not_replace_an_uploaded_part() {
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_PART, PIN_CID_ENTRY2],
        vec![(PIN_CID_ENTRY1, b"short".to_vec())],
    ))
    .await;
    assert_eq!(
        signed_put(&h, "source", &[], b"longer".to_vec(), HeaderMap::new())
            .await
            .status(),
        StatusCode::OK
    );
    let mut encryption = HeaderMap::new();
    encryption.insert("x-amz-server-side-encryption", "AES256".parse().unwrap());
    let upload = create_multipart_with_headers(&h, "destination", &[], encryption).await;
    let old = upload_part(&h, "destination", &upload, 1, b"keep".to_vec()).await;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-copy-source",
        format!("/{}/source", h.bucket).parse().unwrap(),
    );
    assert_eq!(
        copy(&h, &upload, headers).await.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let listed = send_sigv4(
        reqwest::Method::GET,
        &h.endpoint,
        &h.bucket,
        "destination",
        &[("uploadId", &upload)],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let xml = listed.text().await.unwrap();
    assert_eq!(xml_element_text(&xml, "ETag"), format!("\"{old}\""));
    assert_eq!(xml_element_text(&xml, "Size"), "4");
}

#[tokio::test]
async fn encrypted_range_copy_authenticates_both_customer_keys() {
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_PART, PIN_CID_ENTRY2],
        vec![],
    ))
    .await;
    assert_eq!(
        signed_put(
            &h,
            "source",
            &[],
            b"abcdef".to_vec(),
            sse_c_headers_for([1; 32])
        )
        .await
        .status(),
        StatusCode::OK
    );
    h.set_cat_body(PIN_CID_ENTRY1, h.captured_add_file_bytes().pop().unwrap());
    let destination = sse_c_headers_for([2; 32]);
    let upload = create_multipart_with_headers(&h, "destination", &[], destination.clone()).await;
    let headers = |src, dst| {
        let mut headers = sse_c_headers_for([dst; 32]);
        for (name, value) in &sse_c_headers_for([src; 32]) {
            let name = name.as_str().replacen("x-amz-", "x-amz-copy-source-", 1);
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.clone(),
            );
        }
        headers.insert(
            "x-amz-copy-source",
            format!("/{}/source", h.bucket).parse().unwrap(),
        );
        headers.insert("x-amz-copy-source-range", "bytes=2-4".parse().unwrap());
        headers
    };
    assert_eq!(
        copy(&h, &upload, headers(2, 2)).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        copy(&h, &upload, headers(1, 1)).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert!(kubo_query_args(&h, "/api/v0/cat").await.is_empty());
    let response = copy(&h, &upload, headers(1, 2)).await;
    let digest = "x-amz-server-side-encryption-customer-key-md5";
    assert_eq!(response.headers()[digest], destination[digest]);
    assert_result(response, PIN_CID_PART).await;
    h.set_cat_body(PIN_CID_PART, h.captured_add_file_bytes().pop().unwrap());
    let completed = complete_multipart_with_headers(
        &h,
        "destination",
        &upload,
        &[(1, PIN_CID_PART.into())],
        destination.clone(),
    )
    .await;
    assert_eq!(completed.status(), StatusCode::OK);
    h.set_cat_body(PIN_CID_ENTRY2, h.captured_add_file_bytes().pop().unwrap());
    let read = signed_get_with_headers(&h, "destination", destination).await;
    assert_eq!(read.bytes().await.unwrap().as_ref(), b"cde");
}
