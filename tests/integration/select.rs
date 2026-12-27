use bytes::Buf;
use http::{HeaderMap, Method, StatusCode};
use ipfs_s3_gateway::crypto::chunker::CHUNK_SIZE;

use super::common::{
    PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_ROOT, scripted, signed_put, sse_c_headers_for,
};
use crate::support::{
    decompress::{TestHarness, start_harness},
    sigv4::send_sigv4,
};

async fn query(
    harness: &TestHarness,
    sql: &str,
    input: &str,
    output: &str,
    mut headers: HeaderMap,
) -> reqwest::Response {
    let xml = format!(
        r#"<SelectObjectContentRequest xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Expression>{}</Expression><ExpressionType>SQL</ExpressionType>
        <InputSerialization>{input}</InputSerialization>
        <OutputSerialization>{output}</OutputSerialization>
        </SelectObjectContentRequest>"#,
        quick_xml::escape::escape(sql)
    );
    headers.insert(
        http::header::CONTENT_TYPE,
        "application/xml".parse().unwrap(),
    );
    send_sigv4(
        Method::POST,
        &harness.endpoint,
        &harness.bucket,
        "data",
        &[("select", ""), ("select-type", "2")],
        xml.into_bytes(),
        headers,
        "test",
    )
    .await
}

// Read AWS event headers rather than looking for event names in arbitrary record data.
async fn events(response: reqwest::Response) -> (Vec<String>, Vec<u8>) {
    let status = response.status();
    let mut bytes = response.bytes().await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let mut kinds = Vec::new();
    let mut records = Vec::new();
    while bytes.has_remaining() {
        let length = bytes.get_u32() as usize;
        let header_len = bytes.get_u32() as usize;
        bytes.advance(4);
        let mut headers = bytes.split_to(header_len);
        let mut event = None;
        while headers.has_remaining() {
            let n = headers.get_u8() as usize;
            let key = headers.split_to(n);
            assert_eq!(headers.get_u8(), 7);
            let n = headers.get_u16() as usize;
            let value = headers.split_to(n);
            if key == ":event-type" || (key == ":message-type" && value == "error") {
                event = Some(String::from_utf8(value.to_vec()).unwrap());
            }
        }
        let payload = bytes.split_to(length - header_len - 16);
        let event = event.unwrap();
        if event == "Records" {
            records.extend_from_slice(&payload);
        }
        kinds.push(event);
        bytes.advance(4);
    }
    (kinds, records)
}

#[tokio::test]
async fn signed_select_projects_csv_and_counts_json_lines() {
    let harness = start_harness(scripted(&[PIN_CID_ENTRY1, PIN_CID_ENTRY2], vec![])).await;
    let csv = "name,price\nsmall,2\n\"猫,犬\",12\n".as_bytes().to_vec();
    assert_eq!(
        signed_put(&harness, "data", &[], csv.clone(), HeaderMap::new())
            .await
            .status(),
        StatusCode::OK
    );
    harness.set_cat_body(PIN_CID_ENTRY1, csv);
    let csv_input = "<CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV>";
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-expected-bucket-owner", "other".parse().unwrap());
    let denied = query(
        &harness,
        "SELECT * FROM S3Object",
        csv_input,
        "<CSV/>",
        headers,
    )
    .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let response = query(
        &harness,
        "SELECT s.name AS item FROM S3Object s WHERE CAST(s.price AS INT) > 5",
        csv_input,
        "<JSON/>",
        HeaderMap::new(),
    )
    .await;
    let (kinds, records) = events(response).await;
    assert_eq!(kinds, ["Records", "Stats", "End"]);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&records).unwrap(),
        serde_json::json!({"item":"猫,犬"})
    );
    let invalid = query(
        &harness,
        "DELETE FROM S3Object",
        csv_input,
        "<CSV/>",
        HeaderMap::new(),
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

    let json = b"{\"n\":3}\n{\"n\":0}\n{\"n\":4}".to_vec();
    assert_eq!(
        signed_put(&harness, "data", &[], json.clone(), HeaderMap::new())
            .await
            .status(),
        StatusCode::OK
    );
    harness.set_cat_body(PIN_CID_ENTRY2, json);
    let response = query(
        &harness,
        "SELECT COUNT(*) FROM S3Object s WHERE s.n > 1",
        "<JSON><Type>LINES</Type></JSON>",
        "<CSV/>",
        HeaderMap::new(),
    )
    .await;
    let (kinds, records) = events(response).await;
    assert_eq!(kinds, ["Records", "Stats", "End"]);
    assert_eq!(records, b"2\n");
}

#[tokio::test]
async fn select_limit_does_not_hide_a_late_encrypted_source_failure() {
    let cid = PIN_CID_ROOT;
    let harness = start_harness(scripted(&[cid], vec![])).await;
    let headers = sse_c_headers_for([7; 32]);
    let csv = b"first\n".repeat(CHUNK_SIZE / 6 + 2);
    assert_eq!(
        signed_put(&harness, "data", &[], csv, headers.clone())
            .await
            .status(),
        StatusCode::OK
    );
    let mut ciphertext = harness.captured_add_file_bytes().pop().unwrap();
    *ciphertext.last_mut().unwrap() ^= 1;
    harness.set_cat_body(cid, ciphertext);
    let sql = "SELECT * FROM S3Object LIMIT 1";
    let wrong = query(
        &harness,
        sql,
        "<CSV/>",
        "<CSV/>",
        sse_c_headers_for([8; 32]),
    )
    .await;
    assert_eq!(wrong.status(), StatusCode::FORBIDDEN);
    let (kinds, _) = events(query(&harness, sql, "<CSV/>", "<CSV/>", headers).await).await;
    assert_eq!(kinds.last().map(String::as_str), Some("error"));
    assert!(!kinds.iter().any(|kind| kind == "End"));
}
