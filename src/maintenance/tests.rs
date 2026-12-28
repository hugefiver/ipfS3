use super::*;
use crate::{
    baseline_postgres as postgres,
    store::{self, Store},
};
use sea_orm::Database;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path, query_param},
};

#[tokio::test]
async fn shutdown_unblocks_repair_waiters_before_http_drain_and_leave() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let mut store = Store::open(db.clone()).await.unwrap();
    let participant = store.join_repo().await.unwrap();
    let stop = CancellationToken::new();
    let worker = start(
        participant.clone(),
        db.clone(),
        KuboClient::new("http://127.0.0.1:1".into()),
        MaintenanceConfig::default(),
        stop.clone(),
    );
    let (started, running) = tokio::sync::oneshot::channel();
    let mut repair = store
        .spawn_repair("version".into(), async move {
            started.send(()).unwrap();
            std::future::pending().await
        })
        .unwrap();
    running.await.unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(3), async {
        let (result, closed) = tokio::join!(worker, repair.changed());
        result.unwrap();
        assert!(closed.is_err());
        assert!(
            store
                .spawn_repair("late".into(), std::future::pending())
                .is_none()
        );
        assert!(
            db.query_one(Statement::from_string(
                db.get_database_backend(),
                "SELECT instance FROM repo_gateways"
            ))
            .await
            .unwrap()
            .is_some()
        );
        participant.leave().await.unwrap();
    })
    .await
    .unwrap();
}

async fn scenario(db: DatabaseConnection, peer: DatabaseConnection) {
    store::run_migrations(&db).await.unwrap();
    let mut left = Store::new(db.clone());
    let mut right = Store::new(peer);
    let a = left.join_repo().await.unwrap();
    let b = right.join_repo().await.unwrap();
    let upload = right.repo_writer().await;
    let (win_a, win_b) = tokio::join!(request_window(&db, "a"), request_window(right.db(), "b"));
    let epoch = match (win_a.unwrap(), win_b.unwrap()) {
        (true, false) => "a",
        (false, true) => "b",
        other => panic!("both owners or neither: {other:?}"),
    };
    a.observe().await.unwrap();
    b.observe().await.unwrap();
    assert!(left.try_repo_writer().is_err());
    assert!(!drained(&db, epoch).await.unwrap());
    // The short reader exits while a handshake is waiting. A try-lock sampled only
    // at fixed poll ticks can miss every idle interval between periodic claim scans.
    tokio::time::timeout(Duration::from_secs(3), async {
        let brief_scan = async {
            while right.try_repo_writer().is_ok() {
                tokio::task::yield_now().await;
            }
            drop(upload);
        };
        let (observed, ()) = tokio::join!(b.observe(), brief_scan);
        observed.unwrap();
    })
    .await
    .unwrap();
    assert!(drained(&db, epoch).await.unwrap());
    let late = Participant::join(db.clone()).await.unwrap();
    assert!(late.try_writer().is_err());
    release(&db, epoch, false).await.unwrap();
    a.observe().await.unwrap();
    assert!(left.try_repo_writer().is_ok());
    assert!(request_window(&db, "next").await.unwrap());
    a.observe().await.unwrap();
    assert!(
        !drained(&db, "next").await.unwrap(),
        "old acknowledgements cannot authorize a new RPC"
    );
    b.leave().await.unwrap();
    late.leave().await.unwrap();
    assert!(drained(&db, "next").await.unwrap());
    release(&db, "next", false).await.unwrap();
    a.observe().await.unwrap();

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v0/repo/stat"))
        .and(query_param("size-only", "true"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"RepoSize":90,"StorageMax":100})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v0/repo/gc"))
        .and(query_param("stream-errors", "true"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("{\"Key\":{\"/\":\"removed\"},\"Error\":\"\"}\n"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let kubo = KuboClient::new(server.uri());
    let config = MaintenanceConfig::default();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    db.execute_unprepared("INSERT INTO buckets(name) VALUES ('on'),('off'); INSERT INTO hot_unpin_buckets(bucket) VALUES ('on'); INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('u','o','off','k')").await.unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    db.execute_unprepared(
        "DELETE FROM multipart_uploads; INSERT INTO primary_pins(cid,state) VALUES ('x','failed')",
    )
    .await
    .unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    db.execute_unprepared("UPDATE primary_pins SET state='pinned'; INSERT INTO objects(id,bucket,key,cid,size,etag,is_latest) VALUES ('old','off','key','legacy',0,'etag',TRUE),('deleted','off','key','unreferenced',0,'etag',FALSE)").await.unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    assert!(cold::protected(&db).await.unwrap());
    let claims = store::primary_pins::claim(&db, 1, 100).await.unwrap();
    assert_eq!(claims[0].cid, "legacy");
    store::primary_pins::settle(&db, &claims[0], true, 101)
        .await
        .unwrap();
    let below_threshold = MaintenanceConfig {
        gc_pressure_percent: 91,
        ..config.clone()
    };
    tick(&a, &db, &kubo, &below_threshold).await.unwrap();
    assert!(gc_due(&db, &config).await.unwrap());
    let vanished = Participant::join(db.clone()).await.unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert!(
        gc_due(&db, &config).await.unwrap(),
        "a missing participant acknowledgement must skip GC"
    );
    vanished.leave().await.unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    tick(&a, &db, &kubo, &config).await.unwrap();
    assert!(!gc_due(&db, &config).await.unwrap());
    db.execute_unprepared("INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at) VALUES ('direct','owner','direct','t','f','off','archive','input','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at) VALUES ('direct','path','key','staged',1,CURRENT_TIMESTAMP);
        INSERT INTO import_destinations(bucket,key,generation,updated_at) VALUES ('off','archive',1,CURRENT_TIMESTAMP);
        INSERT INTO standard_mutation_leases(bucket,key,mutation_id,generation,lease_until) VALUES ('off','archive','direct',1,'2100-01-01T00:00:00Z')").await.unwrap();
    assert!(cold::protected(&db).await.unwrap());
    db.execute_unprepared("UPDATE standard_mutation_leases SET lease_until='2000-01-01T00:00:00Z'")
        .await
        .unwrap();
    assert!(!cold::protected(&db).await.unwrap());
    db.execute_unprepared("UPDATE standard_mutation_leases SET mutation_id='successor', lease_until='2100-01-01T00:00:00Z'").await.unwrap();
    assert!(!cold::protected(&db).await.unwrap());
    assert!(left.try_repo_writer().is_ok());
    server.verify().await;
}

#[tokio::test]
async fn sqlite_shared_repo_window_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path()
            .join("repo.db")
            .display()
            .to_string()
            .replace('\\', "/")
    );
    scenario(
        store::connect_database(&url).await.unwrap(),
        store::connect_database(&url).await.unwrap(),
    )
    .await;
}

#[tokio::test]
async fn unknown_gc_keeps_new_and_existing_writers_closed_but_passes_reads() {
    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;
    let mut state = crate::state::AppState::new(&crate::config::Config::default_for_test())
        .await
        .unwrap();
    let p = Arc::get_mut(&mut state)
        .unwrap()
        .store
        .join_repo()
        .await
        .unwrap();
    let db = state.store.db();
    db.execute_unprepared("INSERT INTO hot_unpin_buckets(bucket) VALUES ('on')")
        .await
        .unwrap();
    let server = MockServer::start().await;
    Mock::given(path("/api/v0/repo/stat"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"RepoSize":95,"StorageMax":100})),
        )
        .mount(&server)
        .await;
    Mock::given(path("/api/v0/repo/gc"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string("{\"Error\":\"sweep interrupted\"}\n"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let kubo = KuboClient::new(server.uri());
    let config = MaintenanceConfig::default();
    assert!(tick(&p, db, &kubo, &config).await.is_err());
    let late = Participant::join(db.clone()).await.unwrap();
    tick(&late, db, &kubo, &config).await.unwrap();
    late.observe().await.unwrap();
    assert!(late.try_writer().is_err());
    assert!(super::super::admission::owner(db).await.unwrap().is_some());
    assert!(gc_due(db, &config).await.unwrap());
    let app =
        Router::new()
            .fallback(|| async { "ok" })
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                super::super::admit_http,
            ));
    for (method, uri, status) in [
        ("GET", "/bucket/key", StatusCode::OK),
        ("HEAD", "/bucket/key", StatusCode::OK),
        ("POST", "/bucket/file?ipfs3-zip-rebuild", StatusCode::OK),
        ("PUT", "/bucket/key", StatusCode::SERVICE_UNAVAILABLE),
        (
            "POST",
            "/bucket/key?uploads&ipfs3-zip-rebuild",
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            "GET",
            "/bucket?list-type=2&ipfs3-directory%2Dcid=true",
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {uri}");
    }
}

#[tokio::test]
async fn partial_unpin_reopens_writes_and_defers_gc_until_reconciled() {
    const A: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
    const B: &str = "bafkreigh2akiscaildc6ii5zji4bq7kly5k3s7svv6q2wx2nn5rtj5xuu4";
    let db = Database::connect("sqlite::memory:").await.unwrap();
    store::run_migrations(&db).await.unwrap();
    db.execute_unprepared(&format!("INSERT INTO hot_unpin_buckets(bucket) VALUES ('on'); INSERT INTO hot_unpin_candidates(bucket,cid) VALUES ('on','{A}'),('on','{B}')")).await.unwrap();
    let p = Participant::join(db.clone()).await.unwrap();
    let server = MockServer::start().await;
    Mock::given(path("/api/v0/repo/stat"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"RepoSize":95,"StorageMax":100})),
        )
        .mount(&server)
        .await;
    Mock::given(path("/api/v0/pin/rm"))
        .respond_with(|r: &wiremock::Request| {
            let count = r.url.query_pairs().filter(|(k, _)| k == "arg").count();
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"Pins": [if count == 2 { A } else { B }]}))
        })
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(path("/api/v0/repo/gc"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .expect(1)
        .mount(&server)
        .await;
    let kubo = KuboClient::new(server.uri());
    let config = MaintenanceConfig::default();
    tick(&p, &db, &kubo, &config).await.unwrap();
    assert!(p.try_writer().is_ok());
    assert!(hot_unpin::has_unknown(&db).await.unwrap());
    assert!(gc_due(&db, &config).await.unwrap());
    db.execute_unprepared("UPDATE hot_unpin_candidates SET available_at=0")
        .await
        .unwrap();
    tick(&p, &db, &kubo, &config).await.unwrap();
    assert!(!hot_unpin::has_unknown(&db).await.unwrap());
    assert!(!gc_due(&db, &config).await.unwrap());
}

#[tokio::test]
async fn unpin_and_gc_reuse_the_maintenance_connection_across_kubo_clones() {
    use axum::{Router, extract::ConnectInfo, http::Uri};
    use std::net::SocketAddr;
    use tokio::net::TcpListener;

    let peers = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = peers.clone();
    let app = Router::new().fallback(
        move |ConnectInfo(peer): ConnectInfo<SocketAddr>, uri: Uri| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(peer);
                match uri.path() {
                    "/api/v0/pin/rm" => r#"{"Pins":[]}"#,
                    "/api/v0/repo/gc" => "",
                    path => panic!("unexpected RPC: {path}"),
                }
            }
        },
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kubo = KuboClient::new(format!("http://{}", listener.local_addr().unwrap()));
    let gc_kubo = kubo.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    let cid = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku".to_owned();
    crate::kubo::unpin_batch::remove(&kubo, &[cid])
        .await
        .unwrap();
    cold::collect(&gc_kubo).await.unwrap();
    server.abort();

    let peers = peers.lock().unwrap();
    assert_eq!(peers.len(), 2);
    assert_eq!(peers[0], peers[1]);
}

#[tokio::test]
#[ignore = "requires IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_shared_repo_window_and_gc() {
    postgres::with_schema(|db| scenario(db.clone(), db)).await;
}
