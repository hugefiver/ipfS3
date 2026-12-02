use super::*;
use base64::Engine;
use std::sync::{Arc, Mutex};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{path, query_param},
};

#[tokio::test]
async fn async_primary_file_root_encodes_ordered_repeated_children_and_cumulative_sizes() {
    let server = MockServer::start().await;
    let cid = |byte: u8| {
        cid::Cid::new_v1(
            0x70,
            cid::multihash::Multihash::wrap(0x12, &[byte; 32]).unwrap(),
        )
        .to_string()
    };
    let (a, b) = (cid(1), cid(2));
    for (child, cumulative) in [(&a, 3), (&b, 5)] {
        Mock::given(path("/api/v0/files/stat"))
            .and(query_param("arg", format!("/ipfs/{child}")))
            .and(query_param("offline", "true"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"Hash":child,"CumulativeSize":cumulative})),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let nodes = Arc::new(Mutex::new(Vec::new()));
    let capture = nodes.clone();
    Mock::given(path("/api/v0/dag/put"))
        .and(query_param("pin", "false"))
        .respond_with(move |request: &wiremock::Request| {
            let start = request.body.iter().position(|&b| b == b'{').unwrap();
            let end = request.body.iter().rposition(|&b| b == b'}').unwrap();
            let node: serde_json::Value =
                serde_json::from_slice(&request.body[start..=end]).unwrap();
            let mut nodes = capture.lock().unwrap();
            nodes.push(node);
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"Cid":{"/":cid(10 + nodes.len() as u8)}}))
        })
        .expect(3)
        .mount(&server)
        .await;
    let mut parts = vec![(a.clone(), 1); FANOUT + 1];
    parts[1] = (b.clone(), 2);
    assert_eq!(
        build_file_root(&KuboClient::new(server.uri()), &parts)
            .await
            .unwrap(),
        cid(13)
    );
    let nodes = nodes.lock().unwrap();
    let children = nodes[0]["Links"].as_array().unwrap();
    assert_eq!(children.len(), FANOUT);
    for (link, (expected, _)) in children.iter().zip(&parts) {
        assert_eq!(link["Hash"]["/"].as_str(), Some(expected.as_str()));
    }
    let root = &nodes[2];
    let data = base64::engine::general_purpose::STANDARD
        .decode(root["Data"]["/"]["bytes"].as_str().unwrap())
        .unwrap();
    // File size 176; child plaintext sizes 175 and 1, encoded independently of DAG sizes.
    assert_eq!(data, [8, 2, 24, 176, 1, 32, 175, 1, 32, 1]);
    assert_eq!(root["Links"][0]["Hash"]["/"], cid(11));
    assert_eq!(root["Links"][1]["Hash"]["/"], cid(12));
    // First parent: 174 44-byte links + 356-byte Data field + 173*3 + 5 descendant bytes.
    assert_eq!(root["Links"][0]["Tsize"], 8536);
    assert_eq!(root["Links"][1]["Tsize"], 55);
}
