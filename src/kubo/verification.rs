use std::collections::BTreeMap;

use http_body_util::BodyExt as _;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::KuboClient;
use crate::error::{AppError, AppResult};

const MAX_VERIFICATION_RESPONSE_BYTES: usize = 64 * 1024;

/// Evidence that one Kubo node reported the requested CID as both a recursive
/// pin and a completely local UnixFS DAG.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocalResidencyVerificationReceipt {
    pub node_identity: String,
    pub cid: String,
}

#[derive(Deserialize)]
struct PinListResponse {
    #[serde(rename = "Keys")]
    keys: BTreeMap<String, PinListEntry>,
}

#[derive(Deserialize)]
struct PinListEntry {
    #[serde(rename = "Type")]
    pin_type: String,
}

#[derive(Deserialize)]
struct LocalStatResponse {
    #[serde(rename = "Hash")]
    hash: String,
    #[serde(rename = "WithLocality")]
    with_locality: Option<bool>,
    #[serde(rename = "Local")]
    local: Option<bool>,
}

impl KuboClient {
    /// Verify that `cid` is a complete recursive pin in this Kubo node's local
    /// blockstore, without permitting network retrieval.
    ///
    /// The pin check brackets an offline `files/stat?with-local=true` walk so a
    /// concurrent unpin cannot make a transient local walk look durable. The
    /// node identity is also checked before and after the proof. Every response
    /// uses the existing bounded control-plane client and is capped at 64 KiB.
    pub async fn verify_local_residency(
        &self,
        cid: &str,
    ) -> AppResult<LocalResidencyVerificationReceipt> {
        let expected_cid = cid::Cid::try_from(cid)
            .map_err(|_| AppError::kubo_rpc_detail("invalid CID for local verification"))?;

        let node_identity = self.local_node_identity().await?;
        self.verify_recursive_pin(&expected_cid, cid, self.http())
            .await?;
        self.verify_complete_local_dag(&expected_cid, cid, self.http())
            .await?;
        self.verify_recursive_pin(&expected_cid, cid, self.http())
            .await?;

        if self.local_node_identity().await? != node_identity {
            return Err(AppError::kubo_rpc_detail(
                "Kubo node identity changed during local verification",
            ));
        }

        Ok(LocalResidencyVerificationReceipt {
            node_identity,
            // Preserve the caller's public CID spelling. Kubo response CIDs are
            // parsed and compared by CID identity rather than string encoding.
            cid: cid.to_owned(),
        })
    }

    pub(super) async fn verify_recursive_pin(
        &self,
        expected_cid: &cid::Cid,
        requested_cid: &str,
        http: &reqwest::Client,
    ) -> AppResult<()> {
        let mut url = reqwest::Url::parse(&format!("{}/api/v0/pin/ls", self.base_url()))
            .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
        url.query_pairs_mut()
            .append_pair("arg", requested_cid)
            .append_pair("type", "recursive")
            .append_pair("offline", "true");
        let response: PinListResponse =
            bounded_control_json(http.post(url), "local verification recursive pin").await?;

        if response.keys.len() != 1 {
            return Err(AppError::kubo_rpc_detail(
                "Kubo recursive pin response omitted requested CID",
            ));
        }
        let (reported_cid, pin) = response
            .keys
            .into_iter()
            .next()
            .expect("length checked above");
        let reported_cid = cid::Cid::try_from(reported_cid.as_str())
            .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo recursive pin response"))?;
        if reported_cid != *expected_cid || pin.pin_type != "recursive" {
            return Err(AppError::kubo_rpc_detail(
                "Kubo did not report the requested recursive pin",
            ));
        }
        Ok(())
    }

    /// Reuse requires a completely local DAG, including roots still waiting for a primary pin.
    pub(crate) async fn local_reuse_file_size(&self, cid: &str) -> AppResult<Option<i64>> {
        let mut url = reqwest::Url::parse(&format!("{}/api/v0/files/stat", self.base_url()))
            .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
        url.query_pairs_mut()
            .append_pair("arg", &format!("/ipfs/{cid}"))
            .append_pair("with-local", "true")
            .append_pair("offline", "true");
        let response = self.http().post(url).send().await?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            #[derive(Deserialize)]
            struct RpcError {
                #[serde(rename = "Message")]
                message: String,
            }
            if status.is_server_error() {
                let error: RpcError = bounded_response_json(response).await?;
                let message = error.message.to_ascii_lowercase();
                if message.contains("not found")
                    || message.contains("could not find")
                    || message.contains("no link named")
                {
                    return Ok(None);
                }
            }
            return Err(AppError::kubo_rpc_status(status));
        }
        #[derive(Deserialize)]
        struct FileStat {
            #[serde(flatten)]
            locality: LocalStatResponse,
            #[serde(rename = "Type")]
            kind: String,
            #[serde(rename = "Size")]
            size: i64,
        }
        let stat: FileStat = bounded_response_json(response).await?;
        if crate::pinning::provider::canonical_cid(&stat.locality.hash)
            .ok()
            .as_deref()
            != Some(cid)
            || stat.locality.with_locality != Some(true)
            || stat.size < 0
        {
            return Err(AppError::kubo_rpc_detail("invalid local DAG stat response"));
        }
        // Kubo omits Local when some child blocks are unavailable.
        Ok((stat.locality.local == Some(true) && stat.kind == "file").then_some(stat.size))
    }

    pub(super) async fn verify_complete_local_dag(
        &self,
        expected_cid: &cid::Cid,
        requested_cid: &str,
        http: &reqwest::Client,
    ) -> AppResult<()> {
        let mut url = reqwest::Url::parse(&format!("{}/api/v0/files/stat", self.base_url()))
            .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
        let path = format!("/ipfs/{requested_cid}");
        url.query_pairs_mut()
            .append_pair("arg", path.as_str())
            .append_pair("with-local", "true")
            .append_pair("offline", "true");
        let response: LocalStatResponse =
            bounded_control_json(http.post(url), "local verification DAG stat").await?;

        let reported_cid = cid::Cid::try_from(response.hash.as_str())
            .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo local DAG response"))?;
        if reported_cid != *expected_cid
            || response.with_locality != Some(true)
            || response.local != Some(true)
        {
            return Err(AppError::kubo_rpc_detail(
                "Kubo local DAG verification was incomplete",
            ));
        }
        Ok(())
    }
}

pub(crate) async fn bounded_control_json<T: DeserializeOwned>(
    request: reqwest::RequestBuilder,
    operation: &'static str,
) -> AppResult<T> {
    let response = request
        .send()
        .await
        .map_err(|_| AppError::kubo_rpc_detail("Kubo local verification request failed"))?;
    if !response.status().is_success() {
        let status = response.status();
        tracing::warn!(operation, status = status.as_u16(), "kubo rpc call failed");
        return Err(AppError::kubo_rpc_status(status));
    }
    bounded_response_json(response).await
}

pub(super) async fn bounded_response_json<T: DeserializeOwned>(
    response: reqwest::Response,
) -> AppResult<T> {
    limited_response_json(response, MAX_VERIFICATION_RESPONSE_BYTES).await
}

pub(super) async fn limited_response_json<T: DeserializeOwned>(
    response: reqwest::Response,
    limit: usize,
) -> AppResult<T> {
    if response.headers().contains_key("x-stream-error") {
        return Err(AppError::kubo_rpc_detail(
            "Kubo local verification stream reported failure",
        ));
    }
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(AppError::kubo_rpc_detail(
            "Kubo local verification response exceeds limit",
        ));
    }

    let mut body: reqwest::Body = response.into();
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| {
            AppError::kubo_rpc_detail("Kubo local verification response stream failed")
        })?;
        match frame.into_data() {
            Ok(data) => {
                if bytes.len().saturating_add(data.len()) > limit {
                    return Err(AppError::kubo_rpc_detail(
                        "Kubo local verification response exceeds limit",
                    ));
                }
                bytes.extend_from_slice(&data);
            }
            Err(frame) => match frame.into_trailers() {
                Ok(trailers) if trailers.contains_key("x-stream-error") => {
                    return Err(AppError::kubo_rpc_detail(
                        "Kubo local verification stream reported failure",
                    ));
                }
                Ok(_) | Err(_) => {}
            },
        }
    }

    serde_json::from_slice(&bytes)
        .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo local verification response"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const CID: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
    const OTHER_CID: &str = "bafkreigh2akiscaildc6ii5zji4bq7kly5k3s7svv6q2wx2nn5rtj5xuu4";
    const NODE_ID: &str = "QmYwAPJzv5CZsnAzt8auVTL7VYhESWDFoCPTqCkiP6fKGE";

    async fn mount_identity(server: &MockServer, body: &str, expected_calls: u64) {
        Mock::given(method("POST"))
            .and(path("/api/v0/id"))
            .and(query_param("peerid-base", "b58mh"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .expect(expected_calls)
            .mount(server)
            .await;
    }

    async fn mount_recursive_pin(server: &MockServer, body: String) {
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/ls"))
            .and(query_param("arg", CID))
            .and(query_param("type", "recursive"))
            .and(query_param("offline", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .expect(2)
            .mount(server)
            .await;
    }

    async fn mount_local_stat(server: &MockServer, body: String) {
        Mock::given(method("POST"))
            .and(path("/api/v0/files/stat"))
            .and(query_param("arg", format!("/ipfs/{CID}")))
            .and(query_param("with-local", "true"))
            .and(query_param("offline", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .expect(1)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn verifies_same_node_recursive_pin_and_complete_local_dag() {
        let server = MockServer::start().await;
        mount_identity(&server, &format!(r#"{{"ID":"{NODE_ID}"}}"#), 2).await;
        mount_recursive_pin(
            &server,
            format!(r#"{{"Keys":{{"{CID}":{{"Type":"recursive"}}}}}}"#),
        )
        .await;
        mount_local_stat(
            &server,
            format!(r#"{{"Hash":"{CID}","WithLocality":true,"Local":true,"SizeLocal":42}}"#),
        )
        .await;

        let receipt = KuboClient::new(server.uri())
            .verify_local_residency(CID)
            .await
            .expect("complete recursive local residency must verify");

        assert_eq!(
            receipt,
            LocalResidencyVerificationReceipt {
                node_identity: NODE_ID.to_owned(),
                cid: CID.to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn rejects_invalid_requested_cid_without_calling_kubo() {
        let server = MockServer::start().await;
        let error = KuboClient::new(server.uri())
            .verify_local_residency("not-a-cid")
            .await
            .expect_err("invalid CID must fail closed");

        assert_eq!(error.to_string(), "kubo rpc failure");
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejects_missing_or_non_recursive_pin() {
        for pin_body in [
            r#"{"Keys":{}}"#.to_owned(),
            format!(r#"{{"Keys":{{"{CID}":{{"Type":"direct"}}}}}}"#),
        ] {
            let server = MockServer::start().await;
            mount_identity(&server, &format!(r#"{{"ID":"{NODE_ID}"}}"#), 1).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/pin/ls"))
                .respond_with(ResponseTemplate::new(200).set_body_string(pin_body))
                .expect(1)
                .mount(&server)
                .await;

            KuboClient::new(server.uri())
                .verify_local_residency(CID)
                .await
                .expect_err("missing or direct pin must fail closed");
        }
    }

    #[tokio::test]
    async fn rejects_incomplete_local_dag() {
        let server = MockServer::start().await;
        mount_identity(&server, &format!(r#"{{"ID":"{NODE_ID}"}}"#), 1).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/ls"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(format!(r#"{{"Keys":{{"{CID}":{{"Type":"recursive"}}}}}}"#)),
            )
            .expect(1)
            .mount(&server)
            .await;
        mount_local_stat(
            &server,
            format!(r#"{{"Hash":"{CID}","WithLocality":true,"Local":false,"SizeLocal":1}}"#),
        )
        .await;

        KuboClient::new(server.uri())
            .verify_local_residency(CID)
            .await
            .expect_err("a partial local DAG must fail closed");
    }

    #[tokio::test]
    async fn rejects_mismatched_reported_cid() {
        let server = MockServer::start().await;
        mount_identity(&server, &format!(r#"{{"ID":"{NODE_ID}"}}"#), 1).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/ls"))
            .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                r#"{{"Keys":{{"{OTHER_CID}":{{"Type":"recursive"}}}}}}"#
            )))
            .expect(1)
            .mount(&server)
            .await;

        KuboClient::new(server.uri())
            .verify_local_residency(CID)
            .await
            .expect_err("a different CID in the pin response must fail closed");
    }

    #[tokio::test]
    async fn rejects_invalid_response_and_http_error() {
        for response in [
            ResponseTemplate::new(200).set_body_string(r#"{"ID":"not a peer id"}"#),
            ResponseTemplate::new(200).set_body_string("not-json"),
            ResponseTemplate::new(503).set_body_string("private backend details"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/v0/id"))
                .and(query_param("peerid-base", "b58mh"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;

            let error = KuboClient::new(server.uri())
                .verify_local_residency(CID)
                .await
                .expect_err("invalid or failed identity response must fail closed");
            assert_eq!(error.to_string(), "kubo rpc failure");
            assert!(!error.to_string().contains("private backend details"));
        }
    }

    #[tokio::test]
    async fn rejects_oversized_control_response() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/id"))
            .and(query_param("peerid-base", "b58mh"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![
                b'x';
                MAX_VERIFICATION_RESPONSE_BYTES
                    + 1
            ]))
            .expect(1)
            .mount(&server)
            .await;

        KuboClient::new(server.uri())
            .verify_local_residency(CID)
            .await
            .expect_err("oversized control JSON must fail without unbounded collection");
    }

    #[tokio::test]
    async fn bounded_control_json_rejects_late_stream_error_trailer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0_u8; 1];
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-Stream-Error\r\nConnection: close\r\n\r\n{:X}\r\n{{\"ID\":\"{NODE_ID}\"}}\r\n0\r\nX-Stream-Error: late verification failure\r\n\r\n",
                        format!(r#"{{"ID":"{NODE_ID}"}}"#).len(),
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });

        KuboClient::new(endpoint)
            .local_node_identity()
            .await
            .expect_err("a successful JSON record cannot hide a late Kubo error trailer");
        server.await.unwrap();
    }
}
