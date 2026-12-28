use super::common::{
    PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, PIN_CID_ROOT, scripted, signed_put,
    signed_put_bucket_versioning, sse_c_headers_for, xml_element_values,
};
use crate::support::decompress::{
    S3TestEndpoint, complete_multipart, create_multipart, start_harness, upload_part,
};
use crate::support::sigv4::send_sigv4;
use http::{HeaderMap, HeaderValue, Method, StatusCode};

const KEY: &str = "attributes.bin";

async fn attributes(
    harness: &impl S3TestEndpoint,
    version: Option<&str>,
    fields: &'static str,
    mut headers: HeaderMap,
) -> reqwest::Response {
    let mut query = vec![("attributes", "")];
    if let Some(id) = version {
        query.push(("versionId", id));
    }
    headers.insert("x-amz-object-attributes", HeaderValue::from_static(fields));
    send_sigv4(
        Method::GET,
        harness.endpoint(),
        harness.bucket(),
        KEY,
        &query,
        Vec::new(),
        headers,
        "test",
    )
    .await
}

#[tokio::test]
async fn attributes_page_sparse_parts_of_the_requested_version() {
    let first = vec![b'a'; 5 * 1024 * 1024];
    let tail = b"tail".to_vec();
    let harness = start_harness(scripted(
        &[PIN_CID_PART, PIN_CID_ENTRY1, PIN_CID_ROOT, PIN_CID_ENTRY2],
        vec![
            (PIN_CID_PART, first.clone()),
            (PIN_CID_ENTRY1, tail.clone()),
        ],
    ))
    .await;
    assert_eq!(
        signed_put_bucket_versioning(&harness, "Enabled")
            .await
            .status(),
        StatusCode::OK
    );
    let id = create_multipart(&harness, KEY, &[]).await;
    let a = upload_part(&harness, KEY, &id, 3, first).await;
    let b = upload_part(&harness, KEY, &id, 9, tail).await;
    let completed = complete_multipart(&harness, KEY, &id, &[(3, a), (9, b)]).await;
    assert_eq!(completed.status(), StatusCode::OK);
    let version = completed.headers()["x-amz-version-id"].to_str().unwrap();
    let current = signed_put(
        &harness,
        KEY,
        &[],
        b"new".to_vec(),
        sse_c_headers_for([7; 32]),
    )
    .await;
    assert_eq!(current.status(), StatusCode::OK);

    let mut wrong_owner = HeaderMap::new();
    wrong_owner.insert(
        "x-amz-expected-bucket-owner",
        HeaderValue::from_static("other"),
    );
    let denied = attributes(&harness, Some(version), "ObjectSize", wrong_owner).await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    let mut headers = HeaderMap::new();
    headers.insert("x-amz-max-parts", HeaderValue::from_static("1"));
    let page = attributes(
        &harness,
        Some(version),
        "ObjectParts, ETag, ObjectSize, StorageClass, Checksum",
        headers,
    )
    .await;
    assert_eq!(page.status(), StatusCode::OK);
    assert_eq!(page.headers()["x-amz-version-id"], version);
    assert!(page.headers().contains_key("last-modified"));
    let xml = page.text().await.unwrap();
    assert!(xml_element_values(&xml, "ETag")[0].contains(PIN_CID_ROOT));
    assert!(!xml.contains("<Checksum"));
    assert_eq!(xml_element_values(&xml, "StorageClass"), ["STANDARD"]);
    assert_eq!(xml_element_values(&xml, "ObjectSize"), ["5242884"]);
    assert_eq!(xml_element_values(&xml, "PartsCount"), ["2"]);
    assert_eq!(xml_element_values(&xml, "PartNumber"), ["3"]);
    assert_eq!(xml_element_values(&xml, "Size"), ["5242880"]);
    assert_eq!(xml_element_values(&xml, "IsTruncated"), ["true"]);
    assert_eq!(xml_element_values(&xml, "NextPartNumberMarker"), ["3"]);

    let mut headers = HeaderMap::new();
    headers.insert("x-amz-part-number-marker", HeaderValue::from_static("3"));
    let page = attributes(&harness, Some(version), "ObjectParts", headers).await;
    assert_eq!(page.status(), StatusCode::OK);
    let xml = page.text().await.unwrap();
    assert_eq!(xml_element_values(&xml, "PartNumber"), ["9"]);
    assert_eq!(xml_element_values(&xml, "Size"), ["4"]);
    assert_eq!(xml_element_values(&xml, "IsTruncated"), ["false"]);
    for field in ["ETag", "StorageClass", "ObjectSize", "NextPartNumberMarker"] {
        assert!(xml_element_values(&xml, field).is_empty());
    }

    let missing_key = attributes(&harness, None, "ObjectSize", HeaderMap::new()).await;
    assert_eq!(missing_key.status(), StatusCode::BAD_REQUEST);
    let latest = attributes(
        &harness,
        None,
        "ObjectSize,ObjectParts",
        sse_c_headers_for([7; 32]),
    )
    .await;
    assert_eq!(latest.status(), StatusCode::OK);
    assert_eq!(latest.headers()["cache-control"], "no-store");
    let xml = latest.text().await.unwrap();
    assert_eq!(xml_element_values(&xml, "ObjectSize"), ["3"]);
    assert!(!xml.contains("<ObjectParts"));
}
