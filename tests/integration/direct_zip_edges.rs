use super::common::{
    IMPORT_TEST_CID_V0, PIN_CID_ENTRY1, SINGLE_ENTRY_BYTES, listed_db_keys, scripted, signed_put,
};
use crate::support::decompress::{legal_single_entry_zip, start_harness};
use http::{HeaderMap, StatusCode};
use ipfs_s3_gateway::{
    pinning::policy::PublicationPolicy,
    store::pinning::publication::{self, PinTargetSpec, PublicationObject, PublicationRequest},
};
use serde_json::json;

fn empty_zip64() -> Vec<u8> {
    let mut zip = b"PK\x06\x06".to_vec();
    zip.extend(44u64.to_le_bytes());
    zip.extend(45u16.to_le_bytes());
    zip.extend(45u16.to_le_bytes());
    zip.extend([0; 40]);
    zip.extend(b"PK\x06\x07");
    zip.extend([0; 12]);
    zip.extend(1u32.to_le_bytes());
    zip.extend(b"PK\x05\x06");
    zip.extend([0; 4]);
    zip.extend([255; 12]);
    zip.extend([0; 2]);
    zip
}

fn envelope(manifest: &[u8], zip: &[u8]) -> Vec<u8> {
    let mut bytes = (manifest.len() as u32).to_be_bytes().to_vec();
    bytes.extend(manifest);
    bytes.extend(zip);
    bytes
}

#[tokio::test]
async fn direct_zip_reuses_a_legacy_v0_source_and_rejects_directory_collisions() {
    let h = start_harness(scripted(&[], vec![])).await;
    let v0 = IMPORT_TEST_CID_V0;
    let cid = cid::Cid::try_from(v0).unwrap();
    let canonical = cid::Cid::new_v1(cid.codec(), *cid.hash()).to_string();
    let size = SINGLE_ENTRY_BYTES.len() as i64;
    publication::publish_object(
        h.state.store.db(),
        PublicationRequest {
            object: PublicationObject::from_put(
                uuid::Uuid::nil().to_string(),
                &h.bucket,
                "legacy",
                v0.into(),
                size,
                None,
                None,
                false,
                None,
                None,
                chrono::Utc::now(),
            ),
            tags: vec![],
            policy: PublicationPolicy {
                tags: vec![],
                leases: vec![],
            },
            object_target: PinTargetSpec {
                cid: v0.into(),
                logical_size: size,
            },
        },
        h.state.pinning.provider_limits(),
    )
    .await
    .unwrap();
    wiremock::Mock::given(wiremock::matchers::path("/api/v0/files/stat"))
        .and(wiremock::matchers::query_param(
            "arg",
            format!("/ipfs/{canonical}"),
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(
            json!({"Hash":v0, "Type":"file", "Size":size, "WithLocality":true, "Local":true}),
        ))
        .mount(&h.kubo)
        .await;
    let manifest =
        serde_json::to_vec(&json!({"files":[{"path":"a", "cid":canonical, "size":size}]})).unwrap();
    let preflight = signed_put(
        &h,
        "source.zip",
        &[("decompress-zip", "out"), ("ipfs3-zip-direct", "preflight")],
        manifest.clone(),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(
        preflight.json::<serde_json::Value>().await.unwrap(),
        json!({"missing":[]})
    );
    let commit = [("decompress-zip", "out"), ("ipfs3-zip-direct", "commit")];
    let mut conflicting = legal_single_entry_zip();
    let positions = conflicting
        .windows(8)
        .enumerate()
        .filter_map(|(i, name)| (name == b"file.txt").then_some(i))
        .collect::<Vec<_>>();
    for i in positions {
        conflicting[i..i + 8].copy_from_slice(b"a/b/c/d/");
    }
    let r = signed_put(
        &h,
        "source.zip",
        &commit,
        envelope(&manifest, &conflicting),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(listed_db_keys(&h).await, ["legacy"]);
    let r = signed_put(
        &h,
        "source.zip",
        &commit,
        envelope(&manifest, &empty_zip64()),
        HeaderMap::new(),
    )
    .await;
    let status = r.status();
    assert_eq!(status, StatusCode::OK, "{}", r.text().await.unwrap());
    assert_eq!(listed_db_keys(&h).await, ["legacy", "out/a"]);

    // The nil UUID sorts the legacy spelling before the newly published CIDv1 source.
    // Only the second physical record belongs to the current Kubo node.
    use sea_orm::{ConnectionTrait, Statement};
    let db = h.state.store.db();
    for (spelling, node) in [(v0, "oldPeer"), (canonical.as_str(), "currentPeer")] {
        let receipt = json!({"cid": spelling, "node_identity": node}).to_string();
        let updated = db.execute(Statement::from_sql_and_values(db.get_database_backend(),
            "INSERT INTO physical_residencies(tier,node_identity,verification_receipt,cid,verification_state,verified_at,created_at,updated_at) VALUES('hot',$1,$2,$3,'verified',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP) ON CONFLICT(tier,cid) DO UPDATE SET verification_state='verified',node_identity=excluded.node_identity,verification_receipt=excluded.verification_receipt,verified_at=excluded.verified_at",
            [node.into(), receipt.into(), spelling.into()])).await.unwrap();
        assert_eq!(updated.rows_affected(), 1);
    }
    wiremock::Mock::given(wiremock::matchers::path("/api/v0/id"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"ID":"currentPeer"})),
        )
        .mount(&h.kubo)
        .await;
    let r = signed_put(
        &h,
        "copy",
        &[("ipfs3-reuse-cid", v0)],
        vec![],
        HeaderMap::new(),
    )
    .await;
    let status = r.status();
    assert_eq!(status, StatusCode::OK, "{}", r.text().await.unwrap());
    assert_eq!(listed_db_keys(&h).await, ["copy", "legacy", "out/a"]);
    assert!(h.captured_add_file_bytes().is_empty());
}

fn unicode_field(name: &str) -> Vec<u8> {
    let mut bytes = 0x7075u16.to_le_bytes().to_vec();
    bytes.extend(((5 + name.len()) as u16).to_le_bytes());
    bytes.push(1);
    bytes.extend(0xe0f71625u32.to_le_bytes()); // CRC32 of the legacy spelling file.txt.
    bytes.extend(name.as_bytes());
    bytes
}

fn unicode_zip(local_name: &str, central_name: &str) -> Vec<u8> {
    let raw = legal_single_entry_zip();
    let eocd = raw.len() - 22;
    let central = u32::from_le_bytes(raw[eocd + 16..eocd + 20].try_into().unwrap()) as usize;
    let (local_extra, central_extra) = (unicode_field(local_name), unicode_field(central_name));
    let mut result = raw[..38].to_vec();
    result[28..30].copy_from_slice(&(local_extra.len() as u16).to_le_bytes());
    result.extend(&local_extra);
    result.extend(&raw[38..central]);
    let cd_start = result.len();
    result.extend(&raw[central..eocd]);
    result[cd_start + 30..cd_start + 32]
        .copy_from_slice(&(central_extra.len() as u16).to_le_bytes());
    result.extend(central_extra);
    let cd_len = result.len() - cd_start;
    result.extend(&raw[eocd..eocd + 12]);
    result.extend((cd_len as u32).to_le_bytes());
    result.extend((cd_start as u32).to_le_bytes());
    result.extend([0; 2]);
    result
}

#[tokio::test]
async fn direct_zip_agrees_on_the_local_and_central_unicode_path() {
    let h = start_harness(scripted(&[PIN_CID_ENTRY1, PIN_CID_ENTRY1], vec![])).await;
    let query = [("decompress-zip", "out"), ("ipfs3-zip-direct", "full")];
    let r = signed_put(
        &h,
        "source",
        &query,
        unicode_zip("猫.txt", "犬.txt"),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert!(listed_db_keys(&h).await.is_empty());
    let r = signed_put(
        &h,
        "source",
        &query,
        unicode_zip("猫.txt", "猫.txt"),
        HeaderMap::new(),
    )
    .await;
    let status = r.status();
    assert_eq!(status, StatusCode::OK, "{}", r.text().await.unwrap());
    assert_eq!(listed_db_keys(&h).await, ["out/猫.txt"]);
}
