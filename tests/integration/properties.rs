use super::common::{
    PIN_CID_ENTRY1, PIN_CID_ROOT, assert_s3_error, scripted, signed_copy, signed_get,
    signed_get_object_tagging, signed_head, signed_put, sse_c_headers_for, standard_script,
    xml_element_values,
};
use crate::support::{
    decompress::{complete_multipart, create_multipart_with_headers, start_harness, upload_part},
    sigv4::{presign_sigv4_query, send_sigv4},
};
use http::{HeaderMap, Method, StatusCode};

const STORED: [(&str, &str); 6] = [
    ("content-type", "text/plain"),
    ("cache-control", "max-age=60"),
    ("content-disposition", "inline"),
    ("content-language", "en"),
    ("content-encoding", "identity"),
    ("expires", "Wed, 21 Oct 2015 07:28:00 GMT"),
];

fn properties() -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (key, value) in STORED {
        headers.insert(key, value.parse().unwrap());
    }
    headers.insert("x-amz-meta-author", "Alice".parse().unwrap());
    headers
}

fn assert_stored(response: &reqwest::Response) {
    assert_eq!(response.status(), StatusCode::OK);
    for (key, value) in STORED {
        assert_eq!(response.headers()[key], value);
    }
    assert_eq!(response.headers()["x-amz-meta-author"], "Alice");
}

#[tokio::test]
async fn signed_overrides_are_request_local_and_unavailable_to_public_readers() {
    let mut h = start_harness(standard_script(1)).await;
    h.bucket = "public-properties".into();
    let mut acl = HeaderMap::new();
    acl.insert("x-amz-acl", "public-read".parse().unwrap());
    assert_eq!(
        signed_put(&h, "", &[], vec![], acl).await.status(),
        StatusCode::OK
    );
    let mut headers = properties();
    headers.insert("content-encoding", "aws-chunked, identity".parse().unwrap());
    let put = signed_put(&h, "obj", &[], b"hello world".to_vec(), headers).await;
    assert_eq!(put.status(), StatusCode::OK);

    let overrides = [
        ("response-content-type", "application/octet-stream"),
        ("response-cache-control", "no-cache"),
        (
            "response-content-disposition",
            "attachment; filename=doc.txt",
        ),
        ("response-content-language", "fr"),
        ("response-content-encoding", "custom"),
        ("response-expires", "Thu, 22 Oct 2015 07:28:00 GMT"),
    ];
    let url = presign_sigv4_query(
        &Method::GET,
        &h.endpoint,
        &h.bucket,
        "obj",
        &overrides,
        "test",
        "test",
        None,
        60,
        chrono::Utc::now(),
    );
    let get = reqwest::get(url).await.unwrap();
    let head = send_sigv4(
        Method::HEAD,
        &h.endpoint,
        &h.bucket,
        "obj",
        &overrides,
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    for response in [&get, &head] {
        assert_eq!(response.status(), StatusCode::OK);
        for (key, value) in overrides {
            assert_eq!(
                response.headers()[key.trim_start_matches("response-")],
                value
            );
        }
    }
    assert_eq!(get.bytes().await.unwrap().as_ref(), b"hello world");
    assert_stored(&signed_head(&h, "obj", None).await);
    let public = format!("{}/{}/obj", h.endpoint, h.bucket);
    assert_stored(&reqwest::get(&public).await.unwrap());
    let denied = reqwest::get(format!("{public}?response-content-type=text/html"))
        .await
        .unwrap();
    assert_s3_error(denied, StatusCode::FORBIDDEN, "AccessDenied", "").await;
}

#[tokio::test]
async fn copy_replaces_multipart_properties_independently_of_layout_and_tags() {
    let body = b"one part";
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_ROOT],
        vec![
            (PIN_CID_ENTRY1, body.to_vec()),
            (PIN_CID_ROOT, body.to_vec()),
        ],
    ))
    .await;
    let mut headers = properties();
    headers.insert("x-amz-tagging", "color=blue".parse().unwrap());
    let id = create_multipart_with_headers(&h, "src", &[], headers).await;
    let etag = upload_part(&h, "src", &id, 3, body.to_vec()).await;
    let complete = complete_multipart(&h, "src", &id, &[(3, etag)]).await;
    assert_eq!(complete.status(), StatusCode::OK);
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "text/html".parse().unwrap());
    headers.insert("x-amz-meta-editor", "Bob".parse().unwrap());
    let copy = signed_copy(&h, "src", "inherited", headers.clone()).await;
    assert_eq!(copy.status(), StatusCode::OK);
    assert_stored(&signed_get(&h, "inherited").await);

    headers.insert("x-amz-metadata-directive", "REPLACE".parse().unwrap());
    headers.insert("cache-control", "private".parse().unwrap());
    let copy = signed_copy(&h, "src", "replaced", headers).await;
    assert_eq!(copy.status(), StatusCode::OK);
    let part = send_sigv4(
        Method::HEAD,
        &h.endpoint,
        &h.bucket,
        "replaced",
        &[("partNumber", "3")],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(part.status(), StatusCode::OK);
    assert_eq!(part.headers()["x-amz-mp-parts-count"], "1");
    assert_eq!(part.headers()["content-type"], "text/html");
    assert_eq!(part.headers()["cache-control"], "private");
    assert_eq!(part.headers()["x-amz-meta-editor"], "Bob");
    for key in [
        "x-amz-meta-author",
        "content-language",
        "content-disposition",
        "content-encoding",
        "expires",
    ] {
        assert!(!part.headers().contains_key(key), "{key}");
    }
    let tags = signed_get_object_tagging(&h, "replaced")
        .await
        .text()
        .await
        .unwrap();
    assert_eq!(xml_element_values(&tags, "Value"), ["blue"]);
}

#[tokio::test]
async fn sse_c_no_store_takes_priority_over_stored_and_signed_cache_controls() {
    let h = start_harness(scripted(&[PIN_CID_ROOT], vec![])).await;
    let mut headers = sse_c_headers_for([7; 32]);
    headers.insert("cache-control", "max-age=3600".parse().unwrap());
    let put = signed_put(&h, "secret", &[], b"private".to_vec(), headers).await;
    assert_eq!(put.status(), StatusCode::OK);
    h.set_cat_body(PIN_CID_ROOT, h.captured_add_file_bytes().pop().unwrap());
    for method in [Method::GET, Method::HEAD] {
        let response = send_sigv4(
            method,
            &h.endpoint,
            &h.bucket,
            "secret",
            &[("response-cache-control", "public")],
            vec![],
            sse_c_headers_for([7; 32]),
            "test",
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
    }
}
