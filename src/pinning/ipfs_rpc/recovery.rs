use super::{KuboClient, cid, streaming::Transfer};
use crate::{
    error::{AppError, AppResult, TierError},
    kubo::{LocalResidencyVerificationReceipt, car, pin},
    pinning::cluster::provider::ClusterTransferLimits,
    state::AppState,
};
use chrono::Utc;
use futures_util::TryStreamExt;
use http_body_util::BodyExt;
use sea_orm::{ConnectionTrait, Statement};

pub(crate) async fn recover(
    state: &AppState,
    owner: &str,
    cid: &str,
    destination: &KuboClient,
) -> AppResult<LocalResidencyVerificationReceipt> {
    let root = cid::parse(cid).map_err(|_| AppError::Tier(TierError::CidMismatch))?;
    let db = state.store.db();
    let sources = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT DISTINCT p.provider, p.handle, p.logical_size FROM pin_refs r \
         JOIN pin_resources p USING (provider, cid) WHERE r.owner_object_id = $1 \
         AND r.cid = $2 AND r.expires_at > $3 AND p.status = 'accepted' AND p.handle IS NOT NULL \
         ORDER BY p.provider",
            [
                owner.into(),
                cid::canonical(&root).to_string().into(),
                Utc::now().timestamp_micros().into(),
            ],
        ))
        .await?;
    for source in sources {
        let provider: String = source.try_get("", "provider")?;
        let Some(rpc) = state.pinning.kubo_backups.get(&provider) else {
            continue;
        };
        let handle: String = source.try_get("", "handle")?;
        let Ok(remote) = cid::decode(rpc.profile, &handle) else {
            continue;
        };
        if !cid::equivalent(&root, &remote) {
            continue;
        }
        let Ok(response) = rpc
            .target
            .source_response(
                "dag/export",
                &[
                    ("arg", &remote.to_string()),
                    ("offline", "true"),
                    ("progress", "false"),
                ],
            )
            .await
        else {
            continue;
        };
        let Ok(body) = Transfer::new().source_body(response, rpc.target.timeouts.idle) else {
            continue;
        };
        let stream = body.into_data_stream().map_err(std::io::Error::other);
        // The allocation counts logical data, not CAR framing or UnixFS metadata.
        let size: i64 = source.try_get("", "logical_size")?;
        let limit = size as u64 + ClusterTransferLimits::default().max_car_bytes;
        if car::import(destination, &root, stream, limit).await.is_ok() {
            pin::pin_local_root(destination, cid).await?;
            return destination.verify_local_residency(cid).await;
        }
    }
    Err(AppError::Tier(TierError::TierUnavailable))
}

#[cfg(test)]
mod tests;
