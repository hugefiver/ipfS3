use std::{collections::HashSet, time::Duration};

use serde::Deserialize;

use super::{KuboClient, verification::bounded_response_json};
use crate::error::AppResult;

#[derive(Deserialize)]
struct Receipt {
    #[serde(rename = "Pins")]
    pins: Option<Vec<String>>,
    #[serde(rename = "Message")]
    message: Option<String>,
    #[serde(rename = "Code")]
    code: Option<i32>,
    #[serde(rename = "Type")]
    kind: Option<String>,
}

pub(crate) async fn remove(kubo: &KuboClient, cids: &[String]) -> AppResult<HashSet<String>> {
    let mut url = reqwest::Url::parse(&format!("{}/api/v0/pin/rm", kubo.base_url()))
        .map_err(|_| crate::error::AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
    url.query_pairs_mut()
        .extend_pairs(cids.iter().map(|cid| ("arg", cid)))
        .append_pair("recursive", "true")
        .append_pair("timeout", "5s");
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(8))
        .build()?;
    let response = match client
        .post(url)
        .header(reqwest::header::TE, "trailers")
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) if error.is_connect() => return Ok(HashSet::new()),
        Err(error) => return Err(error.into()),
    };
    let status = response.status();
    let receipt: Receipt = bounded_response_json(response).await?;
    if status == reqwest::StatusCode::OK
        && receipt.message.is_none()
        && let Some(pins) = receipt.pins
    {
        // Kubo may change multibase when formatting CIDs. CIDv0 and CIDv1 can
        // occupy distinct pin records; one acknowledgement cannot settle both.
        let returned: HashSet<_> = pins
            .iter()
            .filter_map(|s| s.parse::<cid::Cid>().ok())
            .collect();
        return Ok(cids
            .iter()
            .filter(|s| {
                s.parse::<cid::Cid>()
                    .is_ok_and(|cid| returned.contains(&cid))
            })
            .cloned()
            .collect());
    }
    if status == reqwest::StatusCode::INTERNAL_SERVER_ERROR
        && receipt.message.as_deref() == Some("not pinned or pinned indirectly")
        && receipt.code == Some(0)
        && receipt.kind.as_deref() == Some("error")
    {
        return Ok(if cids.len() == 1 {
            cids.iter().cloned().collect()
        } else {
            HashSet::new()
        });
    }
    // A proxy timeout can return a complete JSON error before the daemon has
    // stopped. Only a recognized daemon terminal result releases the write gate.
    Err(crate::error::AppError::kubo_rpc_status(status))
}
