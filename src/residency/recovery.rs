use std::sync::Arc;

use sea_orm::EntityTrait;
use tokio_util::sync::CancellationToken;

use super::{KuboTier, ResolvedVersionResidency, router::TierClients};
use crate::{
    error::{AppError, AppResult, TierError},
    kubo::{
        LocalResidencyVerificationReceipt, pin::pin_local_root, tier_copy::stream_copy_verified,
    },
    pinning::ipfs_rpc,
    state::AppState,
    store::{
        entities::physical_residency,
        residency::{outcomes, recovery},
    },
};

#[derive(Clone)]
pub(crate) struct Target {
    pub bucket: String,
    pub key: String,
    pub current: bool,
    pub residency: ResolvedVersionResidency,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Action {
    Repair,
    Promote,
}

#[derive(Clone, Copy)]
pub(crate) enum RepairResult {
    Repaired,
    Stale,
    Failed,
}

pub(crate) type Repair = tokio::sync::watch::Receiver<Option<RepairResult>>;

pub(crate) fn schedule_repair(state: &Arc<AppState>, target: Target) -> Option<Repair> {
    let store = state.store.clone();
    let state = state.clone();
    store.spawn_repair(
        target.residency.identity.version_row_id.clone(),
        async move {
            match execute(&state, &target, Action::Repair).await {
                Ok(_) => RepairResult::Repaired,
                Err(AppError::StaleContentMutation) => RepairResult::Stale,
                Err(_) => {
                    tracing::warn!("automatic repair failed");
                    RepairResult::Failed
                }
            }
        },
    )
}

pub(crate) fn schedule_promotion(state: &Arc<AppState>, target: Target) {
    let store = state.store.clone();
    let state = state.clone();
    store.spawn_recovery(
        target.residency.identity.version_row_id.clone(),
        async move {
            if execute(&state, &target, Action::Promote).await.is_err() {
                tracing::warn!("automatic promotion failed");
            }
        },
    );
}

pub(crate) async fn execute(
    state: &AppState,
    target: &Target,
    action: Action,
) -> AppResult<outcomes::Outcome> {
    let db = state.store.db();
    let id = &target.residency.identity.version_row_id;
    let (operation, tier, success) = match action {
        Action::Promote if target.residency.primary.tier == KuboTier::Hot => {
            return outcomes::record(db, id, "promote", None, "already_hot").await;
        }
        Action::Promote => ("promote", KuboTier::Hot, "promoted"),
        Action::Repair => ("repair", target.residency.primary.tier, "repaired"),
    };
    let result = async {
        let (source, receipt) = transfer(state, &target.residency, tier).await?;
        recovery::commit(db, target, tier, &receipt).await?;
        Ok(source)
    }
    .await;
    match result {
        Ok(source) => outcomes::record(db, id, operation, Some(source), success).await,
        Err(error) => {
            let status = if matches!(error, AppError::StaleContentMutation) {
                "stale"
            } else {
                "failed"
            };
            if outcomes::record(db, id, operation, None, status)
                .await
                .is_err()
            {
                tracing::warn!(operation, "could not save recovery outcome");
            }
            Err(error)
        }
    }
}

async fn transfer(
    state: &AppState,
    selected: &ResolvedVersionResidency,
    tier: KuboTier,
) -> AppResult<(&'static str, LocalResidencyVerificationReceipt)> {
    let cid = &selected.identity.cid;
    let clients = TierClients {
        hot: &state.kubo,
        cold: state.cold_kubo.as_ref(),
    };
    let destination = clients.client_for_tier(tier)?;
    let opposite = |current| match current {
        KuboTier::Hot => KuboTier::Cold,
        KuboTier::Cold => KuboTier::Hot,
    };
    let other = opposite(tier);
    let alternate = opposite(selected.primary.tier);
    let alternate_node =
        physical_residency::Entity::find_by_id((alternate.as_db_str().to_owned(), cid.clone()))
            .one(state.store.db())
            .await?
            .and_then(|row| row.node_identity);
    let node = |which| {
        if which == selected.primary.tier {
            selected.physical.node_identity.as_deref()
        } else {
            alternate_node.as_deref()
        }
    };
    if let Some(expected) = node(tier)
        && destination.local_node_identity().await? != expected
    {
        return Err(AppError::Tier(TierError::NodeIdentityMismatch));
    }
    if pin_local_root(destination, cid).await.is_ok()
        && let Ok(receipt) = destination.verify_local_residency(cid).await
    {
        return Ok(("local", receipt));
    }
    if let Ok(source) = clients.client_for_tier(other)
        && let Ok(receipt) = stream_copy_verified(
            source,
            destination,
            cid,
            node(other),
            node(tier),
            &CancellationToken::new(),
        )
        .await
    {
        return Ok((other.as_db_str(), receipt));
    }
    let receipt = ipfs_rpc::recover(state, &selected.identity.object_id, cid, destination).await?;
    Ok(("backup", receipt))
}
