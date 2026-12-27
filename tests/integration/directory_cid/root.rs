use super::{HEADER, LEAF, ROOT, list};
use crate::common::{delete_headers, delete_xml, xml_text};
use crate::support::{
    cors::{CorsHarness, start_harness},
    decompress::{KuboBlockTarget, block_next_kubo_request},
    sigv4::send_sigv4,
};
use http::{HeaderMap, Method, StatusCode};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};
use serde_json::json;
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{method, path, query_param},
};

#[path = "root_auth.rs"]
mod auth;

const SELECTOR: &str = "ipfs3-directory-root";
const PREFIX: (&str, &str) = ("prefix", "p/");
const NEW_ROOT: &str = "bafybeihrxfd2dqlx5iombahj3tfucr5kcjmev4tgfr7l5nqm57bl4rsptq";
const ASSETS: &str = "bafybeihrxfd2dqlx5iombahj3tfucr5kcjmev4tgfr7l5nqm57bl4rspta";

async fn mount_directory_builder(kubo: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/api/v0/files/stat"))
        .and(query_param("arg", format!("/ipfs/{LEAF}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Hash": LEAF, "CumulativeSize": 0
        })))
        .mount(kubo)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v0/dag/put"))
        .and(query_param("pin", "false"))
        .respond_with(|request: &Request| {
            let dag = String::from_utf8_lossy(&request.body);
            let cid = if dag.contains("\"Name\":\"site.css\"") {
                ASSETS
            } else if dag.contains("\"Name\":\"z\"") {
                NEW_ROOT
            } else {
                ROOT
            };
            ResponseTemplate::new(200).set_body_json(json!({"Cid": {"/": cid}}))
        })
        .mount(kubo)
        .await;
}

async fn allow_pin(kubo: &MockServer, cid: &str) {
    Mock::given(method("POST"))
        .and(path("/api/v0/pin/add"))
        .and(query_param("arg", cid))
        .and(query_param("recursive", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Pins": [cid]})))
        .mount(kubo)
        .await;
}

async fn signed_owner(
    method: Method,
    endpoint: &str,
    bucket: &str,
    key: &str,
    query: &[(&str, &str)],
) -> reqwest::Response {
    send_sigv4(
        method,
        endpoint,
        bucket,
        key,
        query,
        vec![],
        HeaderMap::new(),
        "test",
    )
    .await
}

async fn root_request(
    h: &CorsHarness,
    method: Method,
    mode: &str,
    version_id: Option<&str>,
) -> reqwest::Response {
    let mut query = vec![(SELECTOR, mode), PREFIX];
    if let Some(cid) = version_id {
        query.push(("versionId", cid));
    }
    signed_owner(method, &h.endpoint, &h.bucket, "", &query).await
}

async fn assert_saved(response: reqwest::Response, cid: &str) {
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
    assert_eq!(response.headers()[HEADER], cid);
}

async fn assert_roots(db: &impl ConnectionTrait, bucket: &str, expected: &[(&str, &str)]) {
    let rows = db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT version, cid FROM directory_roots WHERE bucket = ? AND prefix = 'p/' ORDER BY version",
            [bucket.into()],
        ))
        .await
        .unwrap();
    let actual: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            (
                row.try_get("", "version").unwrap(),
                row.try_get("", "cid").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        actual
            .iter()
            .map(|(version, cid)| (version.as_str(), cid.as_str()))
            .collect::<Vec<_>>(),
        expected,
    );
}

#[tokio::test]
async fn versions_deduplicate_and_can_be_deleted_independently_from_latest() {
    let h = start_harness().await;
    let db = h.state.store.db();
    h.publish_plain_object("p/index.html", LEAF, 0).await;
    h.publish_plain_object("p/assets/site.css", LEAF, 0).await;
    mount_directory_builder(&h.kubo).await;
    allow_pin(&h.kubo, ROOT).await;
    allow_pin(&h.kubo, NEW_ROOT).await;
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO primary_pins(cid,state) VALUES ($1,'released'),($2,'pending')",
        [ROOT.into(), NEW_ROOT.into()],
    ))
    .await
    .unwrap();
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO hot_unpin_receipts(cid,state) VALUES ($1,'restoring')",
        [NEW_ROOT.into()],
    ))
    .await
    .unwrap();

    assert_saved(root_request(&h, Method::POST, "", None).await, ROOT).await;
    let requests = h.kubo.received_requests().await.unwrap();
    let mut dags = requests
        .iter()
        .filter(|r| r.url.path() == "/api/v0/dag/put")
        .map(|r| String::from_utf8_lossy(&r.body));
    assert!(dags.next().unwrap().contains("\"Name\":\"site.css\""));
    let site = dags.next().unwrap();
    assert!(
        site.contains("\"Name\":\"index.html\"")
            && site.contains("\"Name\":\"assets\"")
            && site.contains(ASSETS)
    );
    assert_roots(db, &h.bucket, &[("latest", ROOT)]).await;
    for _ in 0..2 {
        assert_saved(root_request(&h, Method::POST, "version", None).await, ROOT).await;
    }
    assert_roots(db, &h.bucket, &[(ROOT, ROOT), ("latest", ROOT)]).await;
    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO hot_unpin_buckets(bucket) VALUES ($1)",
        [h.bucket.as_str().into()],
    ))
    .await
    .unwrap();

    h.publish_plain_object("p/z", LEAF, 0).await;
    assert_saved(
        root_request(&h, Method::POST, "latest", None).await,
        NEW_ROOT,
    )
    .await;
    assert_roots(db, &h.bucket, &[(ROOT, ROOT), ("latest", NEW_ROOT)]).await;
    let candidates = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT cid FROM hot_unpin_candidates WHERE bucket=$1 AND cid IN ($2,$3)",
            [h.bucket.as_str().into(), ROOT.into(), NEW_ROOT.into()],
        ))
        .await
        .unwrap();
    let [replaced] = candidates.as_slice() else {
        panic!("replacement must release only the old root")
    };
    assert_eq!(replaced.try_get::<String>("", "cid").unwrap(), ROOT);
    let ack = db.query_one(Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT COUNT(*) AS pinned FROM primary_pins p WHERE p.cid IN ($1,$2) AND p.state='pinned'
         AND NOT EXISTS (SELECT 1 FROM hot_unpin_receipts r WHERE r.cid=p.cid)",
        [ROOT.into(), NEW_ROOT.into()],
    )).await.unwrap().unwrap();
    assert_eq!(ack.try_get::<i64>("", "pinned").unwrap(), 2);
    assert_saved(
        root_request(&h, Method::POST, "version", None).await,
        NEW_ROOT,
    )
    .await;

    for key in ["p/index.html", "p/assets/site.css", "p/z"] {
        let removed = signed_owner(Method::DELETE, &h.endpoint, &h.bucket, key, &[]).await;
        assert_eq!(removed.status(), StatusCode::NO_CONTENT);
    }
    for (mode, cid, remaining) in [
        ("latest", None, &[(ROOT, ROOT), (NEW_ROOT, NEW_ROOT)][..]),
        ("version", Some(ROOT), &[(NEW_ROOT, NEW_ROOT)][..]),
        ("version", Some(NEW_ROOT), &[][..]),
    ] {
        for _ in 0..2 {
            let response = root_request(&h, Method::DELETE, mode, cid).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
        }
        assert_roots(db, &h.bucket, remaining).await;
    }
    let candidates = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT cid FROM hot_unpin_candidates WHERE bucket=$1 AND cid IN ($2,$3) ORDER BY cid",
            [h.bucket.as_str().into(), ROOT.into(), NEW_ROOT.into()],
        ))
        .await
        .unwrap();
    let released: Vec<String> = candidates
        .into_iter()
        .map(|row| row.try_get("", "cid").unwrap())
        .collect();
    assert_eq!(released, [ROOT, NEW_ROOT]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_stays_on_the_old_root_until_kubo_confirms_the_replacement() {
    let h = start_harness().await;
    let db = h.state.store.db();
    mount_directory_builder(&h.kubo).await;
    allow_pin(&h.kubo, ROOT).await;
    h.publish_plain_object("p/a", LEAF, 0).await;
    assert_saved(root_request(&h, Method::POST, "latest", None).await, ROOT).await;

    db.execute(Statement::from_sql_and_values(
        db.get_database_backend(),
        "INSERT INTO hot_unpin_buckets(bucket) VALUES ($1)",
        [h.bucket.as_str().into()],
    ))
    .await
    .unwrap();
    h.publish_plain_object("p/z", LEAF, 0).await;
    let mut acknowledgement = block_next_kubo_request(
        &h.kubo,
        KuboBlockTarget::PinAdd,
        ResponseTemplate::new(200).set_body_json(json!({"Pins": [ROOT]})),
    )
    .await;
    let endpoint = h.endpoint.clone();
    let bucket = h.bucket.clone();
    let replacement = tokio::spawn(async move {
        signed_owner(
            Method::POST,
            &endpoint,
            &bucket,
            "",
            &[(SELECTOR, "latest"), PREFIX],
        )
        .await
    });
    acknowledgement.wait_until_blocked().await;
    assert_roots(db, &h.bucket, &[("latest", ROOT)]).await;
    acknowledgement.release();

    let response = replacement.await.unwrap();
    assert!(response.status().is_server_error());
    assert!(!response.headers().contains_key(HEADER));
    assert_roots(db, &h.bucket, &[("latest", ROOT)]).await;
    assert!(
        db.query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT 1 FROM hot_unpin_candidates WHERE bucket=$1 AND cid=$2",
            [h.bucket.as_str().into(), NEW_ROOT.into()],
        ))
        .await
        .unwrap()
        .is_some()
    );
    let requests = h.kubo.received_requests().await.unwrap();
    assert!(!requests.iter().any(|request| {
        request.url.path() == "/api/v0/pin/rm"
            && request
                .url
                .query_pairs()
                .any(|(key, value)| key == "arg" && value == ROOT)
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn releasing_an_empty_latest_slot_fences_an_older_pinned_snapshot() {
    let h = start_harness().await;
    h.publish_plain_object("p/a", LEAF, 0).await;
    mount_directory_builder(&h.kubo).await;
    let mut acknowledgement = block_next_kubo_request(
        &h.kubo,
        KuboBlockTarget::PinAdd,
        ResponseTemplate::new(200).set_body_json(json!({"Pins": [ROOT]})),
    )
    .await;
    let endpoint = h.endpoint.clone();
    let bucket = h.bucket.clone();
    let save = tokio::spawn(async move {
        signed_owner(
            Method::POST,
            &endpoint,
            &bucket,
            "",
            &[(SELECTOR, "latest"), PREFIX],
        )
        .await
    });
    acknowledgement.wait_until_blocked().await;
    let released = root_request(&h, Method::DELETE, "latest", None).await;
    acknowledgement.release();
    assert_eq!(released.status(), StatusCode::NO_CONTENT);
    assert_eq!(save.await.unwrap().status(), StatusCode::CONFLICT);
    assert_roots(h.state.store.db(), &h.bucket, &[]).await;
}

#[tokio::test]
async fn directory_root_requests_never_fall_through_to_s3_operations() {
    let h = start_harness().await;
    h.publish_plain_object("p/a", LEAF, 0).await;
    let collision = delete_xml(&["p/a"], false);
    let headers = delete_headers(&collision);
    let response = send_sigv4(
        Method::POST,
        &h.endpoint,
        &h.bucket,
        "",
        &[(SELECTOR, "latest"), PREFIX, ("delete", "")],
        collision,
        headers,
        "test",
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    for (method, key, extra, status) in [
        (
            Method::GET,
            "",
            &[("list-type", "2")][..],
            StatusCode::BAD_REQUEST,
        ),
        (Method::GET, "", &[][..], StatusCode::METHOD_NOT_ALLOWED),
        (Method::DELETE, "p/a", &[][..], StatusCode::BAD_REQUEST),
    ] {
        let mut query = vec![(SELECTOR, "latest"), PREFIX];
        query.extend_from_slice(extra);
        let response = signed_owner(method.clone(), &h.endpoint, &h.bucket, key, &query).await;
        assert_eq!(response.status(), status, "{method} {key} {query:?}");
    }
    let response = list(&h.endpoint, &h.bucket, PREFIX.1, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        xml_text(&response.text().await.unwrap(), "Key").as_deref(),
        Some("p/a")
    );
    assert_roots(h.state.store.db(), &h.bucket, &[]).await;
    assert_eq!(h.kubo_request_count().await, 0);
}
