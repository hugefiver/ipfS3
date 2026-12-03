use async_zip::base::read::mem::ZipFileReader;
use http::{HeaderMap, Method, StatusCode, header::CONTENT_TYPE};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::json;

use super::{
    common::{
        PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, SECOND_ENTRY_BYTES, listed_db_keys, scripted,
        signed_put,
    },
    direct_zip::mock_local_file,
};
use crate::support::{decompress::start_harness, sigv4::send_sigv4};

const SELECTOR: &str = "ipfs3-zip-rebuild";

#[tokio::test]
async fn rebuild_validates_all_sources_then_streams_a_zip_in_manifest_order() {
    let mut first_entry = vec![0; 256 * 1024];
    StdRng::seed_from_u64(0).fill_bytes(&mut first_entry);
    let first_entry = first_entry.as_slice();
    let h = start_harness(scripted(
        &[PIN_CID_ENTRY1, PIN_CID_ENTRY2],
        vec![
            (PIN_CID_ENTRY1, first_entry.to_vec()),
            (PIN_CID_ENTRY2, SECOND_ENTRY_BYTES.to_vec()),
        ],
    ))
    .await;
    for (name, cid, bytes) in [
        ("first", PIN_CID_ENTRY1, first_entry),
        ("download.zip", PIN_CID_ENTRY2, SECOND_ENTRY_BYTES),
    ] {
        assert_eq!(
            signed_put(&h, name, &[], bytes.to_vec(), HeaderMap::new())
                .await
                .status(),
            StatusCode::OK
        );
        mock_local_file(&h.kubo, cid, bytes.len()).await;
    }
    use sea_orm::ConnectionTrait;
    h.state
        .store
        .db()
        .execute_unprepared("PRAGMA query_only = ON")
        .await
        .unwrap();
    let before_export = h.kubo.received_requests().await.unwrap().len();
    let post = async |manifest: serde_json::Value| {
        send_sigv4(
            Method::POST,
            &h.endpoint,
            &h.bucket,
            "download.zip",
            &[(SELECTOR, "")],
            manifest.to_string().into_bytes(),
            HeaderMap::new(),
            "test",
        )
        .await
    };
    let mut files = json!({"files": [
        {"path":"z.txt", "cid":PIN_CID_ENTRY2, "size":SECOND_ENTRY_BYTES.len()},
        {"path":"a/猫.txt", "cid":PIN_CID_PART, "size":first_entry.len()}
    ]});
    let unavailable = post(files.clone()).await;
    assert_eq!(unavailable.status(), StatusCode::NOT_FOUND);
    assert!(unavailable.text().await.unwrap().contains("NoSuchKey"));
    assert!(
        h.kubo
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() != "/api/v0/cat")
    );

    files["files"][1]["cid"] = json!(PIN_CID_ENTRY1);
    let response = post(files).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/zip");
    let reader = ZipFileReader::new(response.bytes().await.unwrap().to_vec())
        .await
        .unwrap();
    assert_eq!(reader.file().entries().len(), 2);
    for (i, (name, expected)) in [("z.txt", SECOND_ENTRY_BYTES), ("a/猫.txt", first_entry)]
        .into_iter()
        .enumerate()
    {
        let mut entry = reader.reader_with_entry(i).await.unwrap();
        assert_eq!(entry.entry().compression(), async_zip::Compression::Deflate);
        assert_eq!(entry.entry().filename().as_str().unwrap(), name);
        let mut bytes = Vec::new();
        entry.read_to_end_checked(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected);
    }
    let requests = h.kubo.received_requests().await.unwrap();
    assert!(requests[before_export..].iter().all(|r| matches!(
        r.url.path(),
        "/api/v0/cat" | "/api/v0/files/stat" | "/api/v0/id"
    )));
    let cats = requests[before_export..]
        .iter()
        .filter(|r| r.url.path() == "/api/v0/cat")
        .collect::<Vec<_>>();
    assert_eq!(cats.len(), 2);
    for (r, cid) in cats.iter().zip([PIN_CID_ENTRY2, PIN_CID_ENTRY1]) {
        assert!(r.url.query_pairs().any(|(k, v)| k == "arg" && v == cid));
        assert!(
            r.url
                .query_pairs()
                .any(|(k, v)| k == "offline" && v == "true")
        );
    }
    assert_eq!(listed_db_keys(&h).await, ["download.zip", "first"]);
    assert_eq!(
        h.captured_add_file_bytes(),
        [first_entry, SECOND_ENTRY_BYTES]
    );
}

#[tokio::test]
async fn only_signed_post_with_a_standalone_empty_selector_can_export() {
    let h = start_harness(scripted(&[], vec![])).await;
    let send = async |method, bucket: &str, q: &[(&str, &str)]| {
        send_sigv4(
            method,
            &h.endpoint,
            bucket,
            "unused.zip",
            q,
            br#"{"files":[]}"#.to_vec(),
            HeaderMap::new(),
            "test",
        )
        .await
    };
    let q = [(SELECTOR, "")];
    let empty = send(Method::POST, &h.bucket, &q).await;
    assert_eq!(empty.status(), StatusCode::OK);
    assert!(
        ZipFileReader::new(empty.bytes().await.unwrap().to_vec())
            .await
            .unwrap()
            .file()
            .entries()
            .is_empty()
    );
    assert_eq!(
        send(Method::POST, "missing-bucket", &q).await.status(),
        StatusCode::NOT_FOUND
    );
    let unsigned = reqwest::Client::new()
        .post(format!("{}/{}/unused.zip?{SELECTOR}", h.endpoint, h.bucket))
        .body(r#"{"files":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(unsigned.status(), StatusCode::FORBIDDEN);
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        assert_eq!(
            send(method, &h.bucket, &q).await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
    }
    for conflict in [
        vec![(SELECTOR, "x")],
        vec![q[0], q[0]],
        vec![q[0], ("ipfs3-import", "")],
        vec![q[0], ("decompress-zip", "out")],
        vec![q[0], ("uploads", "")],
    ] {
        assert_eq!(
            send(Method::POST, &h.bucket, &conflict).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert!(listed_db_keys(&h).await.is_empty());
}
