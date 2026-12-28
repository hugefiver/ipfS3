use serde::{Deserialize, Serialize};

use super::{KuboClient, verification::bounded_control_json};
use crate::error::{AppError, AppResult};

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct KeyList {
    keys: Vec<Key>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Key {
    name: String,
    id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all(deserialize = "PascalCase"))]
pub(crate) struct Publication {
    name: String,
    value: String,
}

impl KuboClient {
    pub(crate) async fn publish_ipns(
        &self,
        alias: &str,
        name: &str,
        cid: &str,
    ) -> AppResult<Publication> {
        let http = self.maintenance_http().await?;
        let request = |endpoint: &str, args: &[(&str, &str)]| -> AppResult<_> {
            let mut url = reqwest::Url::parse(&format!("{}/api/v0/{endpoint}", self.base_url()))
                .map_err(|_| AppError::kubo_rpc_detail("invalid Kubo RPC URL"))?;
            url.query_pairs_mut()
                .append_pair("ipns-base", "base36")
                .extend_pairs(args);
            Ok(http.post(url).timeout(std::time::Duration::from_secs(300)))
        };
        let list: KeyList = bounded_control_json(request("key/list", &[])?, "key/list").await?;
        if !list
            .keys
            .iter()
            .any(|key| key.name == alias && key.id == name)
            || list
                .keys
                .iter()
                .any(|key| key.name == "self" && key.id == name)
        {
            return Err(AppError::kubo_rpc_detail("IPNS site key identity mismatch"));
        }

        let value = format!("/ipfs/{cid}");
        let result: Publication = bounded_control_json(
            request("name/publish", &[("arg", &value), ("key", alias)])?,
            "name/publish",
        )
        .await?;
        if result.name != name || result.value != value {
            return Err(AppError::kubo_rpc_detail(
                "IPNS publication receipt mismatch",
            ));
        }
        Ok(result)
    }
}
