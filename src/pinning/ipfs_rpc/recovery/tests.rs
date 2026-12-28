use super::{AppState, ConnectionTrait, Statement, recover};
use crate::{
    config::Config,
    pinning::ipfs_rpc::tests::{CID, OTHER},
};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path, query_param},
};

#[tokio::test]
async fn restores_only_a_live_accepted_owner_backup_and_rejects_corrupt_car() {
    let backup = MockServer::start().await;
    let local = MockServer::start().await;
    let mut config: Config = toml::from_str(&format!(
        r#"
        [[pinning.providers]]
        name = "backup"
        kind = "ipfs_rpc"
        strategy = "cid"
        api = "rpc"
        endpoint = "{}"
        token_env = "BACKUP_TOKEN"
        enabled = true
        priority = 1
        max_bytes = 1000
        max_pins = 10
        [[pinning_rpc.providers]]
        config_name = "backup"
        profile = "kubo"
        auth = "bearer"
        allow_private_network = true
        [pinning_identity]
        primary_storage_domain = "kubo:primary"
        [[pinning_identity.providers]]
        config_name = "backup"
        provider_id = "backup-id"
        display_name = "Backup"
        backend = "kubo"
        scope = "node:backup"
        storage_domain = "kubo:backup"
        credential_revision = 1
        endpoint_revision = 1
        api_profile = "kubo"
        strategy = "cid"
        secret_ref = "env:BACKUP_TOKEN"
    "#,
        backup.uri()
    ))
    .unwrap();
    config.kubo.rpc_url = local.uri();
    config.crypto.master_key = "01".repeat(32);
    let state = AppState::new_with_env(&config, |_| Some("mock".into()))
        .await
        .unwrap();
    let db = state.store.db();
    let allocation = &state.pinning.effective_config().providers[0].name;
    db.execute(Statement::from_sql_and_values(db.get_database_backend(),
        "INSERT INTO pin_resources(provider,cid,logical_size,status,handle) VALUES ($1,$2,0,'accepted',$3)",
        [allocation.clone().into(), CID.into(), format!("rpc-pin:kubo:{CID}").into()])).await.unwrap();
    db.execute(Statement::from_sql_and_values(db.get_database_backend(),
        "INSERT INTO pin_refs(owner_object_id,provider,cid,source,policy_id,content_mode,expires_at) \
         VALUES ('expired',$1,$2,'request','a','file',0), ('owner',$1,$2,'request','a','file',$3), \
                ('owner',$1,$2,'request','b','file',$3)",
        [allocation.clone().into(), CID.into(), i64::MAX.into()])).await.unwrap();
    for (owner, cid) in [("expired", CID), ("stranger", CID), ("owner", OTHER)] {
        assert!(recover(&state, owner, cid, &state.kubo).await.is_err());
    }
    db.execute_unprepared("UPDATE pin_resources SET status='pending'")
        .await
        .unwrap();
    assert!(recover(&state, "owner", CID, &state.kubo).await.is_err());
    for handle in [
        format!("rpc-pin:filebase:{CID}"),
        format!("rpc-pin:kubo:{OTHER}"),
    ] {
        db.execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            "UPDATE pin_resources SET status='accepted', handle=$1",
            [handle.into()],
        ))
        .await
        .unwrap();
        assert!(recover(&state, "owner", CID, &state.kubo).await.is_err());
    }
    db.execute_unprepared("UPDATE pin_resources SET handle='rpc-pin:kubo:' || cid")
        .await
        .unwrap();
    assert!(backup.received_requests().await.unwrap().is_empty());

    let root = CID.parse::<cid::Cid>().unwrap().to_bytes();
    let mut car = b"\x3a\xa2\x65roots\x81\xd8\x2a\x58\x25\x00".to_vec();
    car.extend(&root);
    car.extend(b"\x67version\x01\x24");
    car.extend(root);
    for bytes in [car[..car.len() - 1].to_vec(), car] {
        Mock::given(method("POST"))
            .and(path("/api/v0/dag/export"))
            .and(header("authorization", "Bearer mock"))
            .and(query_param("arg", CID))
            .and(query_param("offline", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
            .up_to_n_times(1)
            .expect(1)
            .mount(&backup)
            .await;
    }
    Mock::given(path("/api/v0/dag/import"))
        .and(query_param("pin-roots", "false"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"Stats":{"BlockCount":1,"BlockBytesCount":0}})),
        )
        .mount(&local)
        .await;
    assert!(recover(&state, "owner", CID, &state.kubo).await.is_err());
    Mock::given(path("/api/v0/pin/add"))
        .and(query_param("arg", CID))
        .and(query_param("offline", "true"))
        .and(query_param("recursive", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins":[CID]})))
        .expect(1)
        .mount(&local)
        .await;
    let node = "QmPChd2hVbrJ6i1a7aDPgS6G9X4YuJ5sS7cGqf6ZkK3vYq";
    for (route, reply) in [
        ("id", json!({"ID":node})),
        ("pin/ls", json!({"Keys":{(CID):{"Type":"recursive"}}})),
        (
            "files/stat",
            json!({"Hash":CID,"WithLocality":true,"Local":true}),
        ),
    ] {
        Mock::given(path(format!("/api/v0/{route}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .mount(&local)
            .await;
    }
    let receipt = recover(&state, "owner", CID, &state.kubo).await.unwrap();
    assert_eq!(receipt.cid, CID);
    assert_eq!(receipt.node_identity, node);
    assert!(
        local
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|req| !req.headers.contains_key("authorization"))
    );
}
