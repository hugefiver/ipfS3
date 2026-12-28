use crate::{
    common::{assert_signed_body, signed_get, signed_put},
    support::{cors, import::start_import_harness, sigv4::send_sigv4},
};
use cid::Cid;
use http::{HeaderMap, Method, StatusCode};
use serde_json::json;
use sha2::{Digest, Sha256};
use wiremock::{
    Mock, Request, ResponseTemplate,
    matchers::{path, query_param},
};

fn cid(codec: u64, bytes: &[u8]) -> Cid {
    Cid::new_v1(
        codec,
        cid::multihash::Multihash::wrap(0x12, &Sha256::digest(bytes)).unwrap(),
    )
}

// These tiny fixtures have fixed-length CIDv1 values and single-byte record lengths.
fn archive(root: Cid, blocks: &[(Cid, &[u8])]) -> Vec<u8> {
    let mut bytes = b"\x3a\xa2\x65roots\x81\xd8\x2a\x58\x25\x00".to_vec();
    bytes.extend(root.to_bytes());
    bytes.extend(b"\x67version\x01");
    for (cid, block) in blocks {
        bytes.push(36 + block.len() as u8);
        bytes.extend(cid.to_bytes());
        bytes.extend_from_slice(block);
    }
    bytes
}

async fn mount_directory(kubo: &wiremock::MockServer, root: &str, leaf: &str) {
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("offline", "true"))
        .and(query_param("arg", format!("/ipfs/{root}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":root,"Type":"directory"})),
        )
        .mount(kubo)
        .await;
    Mock::given(path("/api/v0/ls"))
        .and(query_param("offline", "true"))
        .and(query_param("arg", root))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"Objects":[{"Hash":root,"Links":[{"Hash":leaf,"Name":"a","Type":2,"Size":3}]}]}),
        ))
        .mount(kubo)
        .await;
}

#[tokio::test]
async fn signed_car_moves_a_retained_directory_without_readding_its_inline_file() {
    let src = cors::start_harness().await;
    let file = b"\x0a\x09\x08\x02\x12\x03abc\x18\x03";
    let leaf = cid(0x70, file);
    let mut directory = vec![18, 43, 10, 36];
    directory.extend(leaf.to_bytes());
    directory.extend([18, 1, b'a', 24, file.len() as u8, 10, 2, 8, 1]);
    let root = cid(0x70, &directory);
    let car = archive(root, &[(root, &directory), (leaf, file)]);
    let root = root.to_string();
    let leaf = leaf.to_string();
    src.publish_plain_object("p/a", &leaf, 3).await;
    mount_directory(&src.kubo, &root, &leaf).await;
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{leaf}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"Hash":leaf,"CumulativeSize":file.len()})),
        )
        .mount(&src.kubo)
        .await;
    for (route, reply) in [
        ("dag/put", json!({"Cid":{"/":root}})),
        ("pin/add", json!({"Pins":[root]})),
    ] {
        Mock::given(path(format!("/api/v0/{route}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .mount(&src.kubo)
            .await;
    }
    Mock::given(path("/api/v0/dag/export"))
        .and(query_param("arg", root.as_str()))
        .and(query_param("offline", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(car.clone()))
        .expect(1)
        .mount(&src.kubo)
        .await;
    let save = send_sigv4(
        Method::POST,
        &src.endpoint,
        &src.bucket,
        "",
        &[("ipfs3-directory-root", "version"), ("prefix", "p/")],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(
        save.status(),
        StatusCode::OK,
        "{}",
        save.text().await.unwrap()
    );
    let export = send_sigv4(
        Method::GET,
        &src.endpoint,
        &src.bucket,
        "",
        &[
            ("ipfs3-export", "car"),
            ("prefix", "p/"),
            ("versionId", &root),
        ],
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await;
    assert_eq!(
        export.status(),
        StatusCode::OK,
        "{}",
        export.text().await.unwrap()
    );
    assert_eq!(export.headers()["content-type"], "application/vnd.ipld.car");
    let bytes = export.bytes().await.unwrap().to_vec();
    assert_eq!(bytes, car);

    let dst = start_import_harness(Default::default()).await;
    let incomplete = &bytes[..bytes.len() - 37 - file.len()];
    let rejected = signed_put(
        &dst,
        "",
        &[
            ("ipfs3-import-car", ""),
            ("prefix", "copy/"),
            ("root", &root),
        ],
        incomplete.to_vec(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    Mock::given(path("/api/v0/dag/import"))
        .and(query_param("pin-roots", "false"))
        .and(query_param("stats", "true"))
        .and(move |req: &Request| req.body.windows(car.len()).any(|part| part == car))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"Stats":{"BlockCount":2,"BlockBytesCount":file.len()+directory.len()}}),
        ))
        .expect(1)
        .mount(&dst.kubo)
        .await;
    mount_directory(&dst.kubo, &root, &leaf).await;
    dst.set_cat_body(&leaf, b"abc".to_vec());
    let import = signed_put(
        &dst,
        "",
        &[
            ("ipfs3-import-car", ""),
            ("prefix", "copy/"),
            ("root", &root),
        ],
        bytes,
        HeaderMap::new(),
    )
    .await;
    assert_eq!(
        import.status(),
        StatusCode::OK,
        "{}",
        import.text().await.unwrap()
    );
    let report = import.json::<serde_json::Value>().await.unwrap();
    assert_eq!(report["items"][0]["cid"], leaf);
    assert_eq!(report["items"][0]["status"], "imported");
    assert_signed_body(&dst, "copy/a", b"abc").await;
    assert!(dst.captured_add_file_bytes().is_empty());
    dst.shutdown().await;
}

#[tokio::test]
async fn file_import_requires_a_key_valid_blocks_and_complete_acknowledgement() {
    let h = start_import_harness(Default::default()).await;
    let raw = cid(0x55, b"abc");
    let root = raw.to_string();
    let body = archive(raw, &[(raw, b"abc")]);
    let query = [
        ("ipfs3-import-car", ""),
        ("root", root.as_str()),
        ("key", "file"),
    ];
    let mut truncated = body.clone();
    truncated.pop();
    let generic = b"\x0a\x03abc";
    let dag = cid(0x70, generic);
    let invalid_dag = signed_put(
        &h,
        "",
        &[
            ("ipfs3-import-car", ""),
            ("root", &dag.to_string()),
            ("key", "file"),
        ],
        archive(dag, &[(dag, generic)]),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(invalid_dag.status(), StatusCode::BAD_REQUEST);
    for invalid in [
        truncated,
        archive(raw, &[(raw, b"bad")]),
        archive(cid(0x55, b"other"), &[(raw, b"abc")]),
        archive(raw, &[]),
    ] {
        let reply = signed_put(&h, "", &query, invalid, HeaderMap::new()).await;
        assert_eq!(
            reply.status(),
            StatusCode::BAD_REQUEST,
            "{}",
            reply.text().await.unwrap()
        );
    }
    let wrong = signed_put(
        &h,
        "",
        &[
            ("ipfs3-import-car", ""),
            ("root", &root),
            ("prefix", "out/"),
        ],
        body.clone(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
    Mock::given(path("/api/v0/dag/import"))
        .and(query_param("pin-roots", "false"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"Stats":{"BlockCount":1,"BlockBytesCount":2}})),
        )
        .up_to_n_times(1)
        .mount(&h.kubo)
        .await;
    let failure = signed_put(&h, "", &query, body.clone(), HeaderMap::new()).await;
    assert!(failure.status().is_server_error());
    assert_eq!(signed_get(&h, "file").await.status(), StatusCode::NOT_FOUND);
    Mock::given(path("/api/v0/dag/import"))
        .and(query_param("pin-roots", "false"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"Stats":{"BlockCount":1,"BlockBytesCount":3}})),
        )
        .mount(&h.kubo)
        .await;
    Mock::given(path("/api/v0/files/stat"))
        .and(query_param("offline", "true"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"Hash":root,"Type":"file","Size":3})),
        )
        .mount(&h.kubo)
        .await;
    h.set_cat_body(&root, b"abc".to_vec());
    let reply = signed_put(&h, "", &query, body, HeaderMap::new()).await;
    assert_eq!(
        reply.status(),
        StatusCode::OK,
        "{}",
        reply.text().await.unwrap()
    );
    assert_signed_body(&h, "file", b"abc").await;
    h.shutdown().await;
}
