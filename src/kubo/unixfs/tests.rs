use super::*;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ROOT: &str = "bafybeiazofrq5a7mic5pg5mzzdf33k237qssnihzxodozzlv2toksrbb7m";
const CHILD: &str = "bafybeiewi2kc3lfkiy2df5xxdxlkb6m4tp65qaeixxd6h4p2cyzggcgh5i";
const SHARD: &str = "bafybeihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
const LEAF: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";

async fn offline(server: &MockServer, operation: &str, arg: &str, value: Value) {
    Mock::given(method("POST"))
        .and(path(format!("/api/v0/{operation}")))
        .and(query_param("arg", arg))
        .and(query_param("offline", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(value))
        .mount(server)
        .await;
}

#[tokio::test]
async fn walks_shared_files_relative_to_selected_directory_and_charges_each_path() {
    let server = MockServer::start().await;
    let kubo = KuboClient::new(server.uri());
    offline(
        &server,
        "files/stat",
        &format!("/ipfs/{ROOT}/a & b"),
        json!({"Hash": CHILD,"Type":"directory"}),
    )
    .await;
    offline(
        &server,
        "ls",
        CHILD,
        json!({"Objects":[{"Hash":CHILD,"Links":[
            {"Name":"文档","Hash":SHARD,"Type":5,"Size":1000},
            {"Name":"copy","Hash":LEAF,"Type":2,"Size":7}
        ]}]}),
    )
    .await;
    offline(
        &server,
        "ls",
        SHARD,
        json!({"Objects":[{"Hash":SHARD,"Links":[
            {"Name":"file","Hash":LEAF,"Type":2,"Size":7}
        ]}]}),
    )
    .await;
    let files = walk(&kubo, ROOT, "a & b", true, 14).await.unwrap();
    assert_eq!(
        files,
        ["copy", "文档/file"].map(|path| File {
            path: path.into(),
            cid: LEAF.into(),
            size: 7,
            ..File::default()
        })
    );
    assert!(walk(&kubo, ROOT, "a & b", true, 13).await.is_err());
}

#[tokio::test]
async fn rejects_unsafe_duplicate_symlink_and_incomplete_entries() {
    let server = MockServer::start().await;
    let kubo = KuboClient::new(server.uri());
    offline(
        &server,
        "files/stat",
        &format!("/ipfs/{ROOT}"),
        json!({"Hash":ROOT,"Type":"directory"}),
    )
    .await;
    let entry = json!({"Name":"a","Hash":LEAF,"Type":2,"Size":0});
    for links in [
        json!([entry, entry]),
        json!([{"Name":"../file","Hash":LEAF,"Type":2,"Size":1}]),
        json!([{"Name":"link","Hash":CHILD,"Type":4,"Size":1}]),
        json!([{"Name":"file","Hash":LEAF,"Type":2}]),
    ] {
        let _guard = Mock::given(path("/api/v0/ls"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"Objects":[{"Hash":ROOT,"Links":links}]})),
            )
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        assert!(walk(&kubo, ROOT, "", true, 10).await.is_err());
    }
}

#[tokio::test]
async fn resolves_mutable_names_once_and_rejects_unresolved_or_unsafe_paths() {
    let server = MockServer::start().await;
    let kubo = KuboClient::new(server.uri());
    for (operation, arg, target) in [
        ("dns", "docs.example", format!("/ipfs/{ROOT}/site")),
        ("name/resolve", "/ipns/key", format!("/ipfs/{ROOT}/site")),
        ("dns", "other.example", "/ipns/unresolved".into()),
    ] {
        Mock::given(path(format!("/api/v0/{operation}")))
            .and(query_param("arg", arg))
            .and(query_param("recursive", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Path":target})))
            .expect(1)
            .mount(&server)
            .await;
    }
    for source in [
        "docs.example/assets",
        "/ipns/key/assets/",
        &format!("/ipfs/{ROOT}/site/assets"),
    ] {
        assert_eq!(
            resolve(&kubo, source).await.unwrap(),
            (ROOT.into(), "site/assets".into())
        );
    }
    for source in [
        "other.example",
        "https://docs.example",
        "docs.example/..",
        "/ipns/key//a",
    ] {
        assert!(resolve(&kubo, source).await.is_err());
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}
