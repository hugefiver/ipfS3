use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection, DatabaseTransaction,
    EntityTrait, QueryFilter, QuerySelect, TransactionTrait, sea_query::Expr,
};

use crate::{
    error::{AppError, AppResult},
    kubo::LocalResidencyVerificationReceipt,
    residency::{KuboTier, ResidencyLocation, ResolvedVersionResidency, recovery::Target},
    store::{
        database_clock::database_now,
        entities::{object, object_version, residency_reference, version_residency},
        hot_unpin,
        import::ownership::lock_bucket_for_ownership,
        object_version::lock_version_by_id,
        primary_pins,
    },
};

pub(crate) async fn commit(
    db: &DatabaseConnection,
    target: &Target,
    tier: KuboTier,
    receipt: &LocalResidencyVerificationReceipt,
) -> AppResult<()> {
    let source = &target.residency;
    let id = &source.identity;
    if receipt.cid != id.cid
        || receipt.node_identity.is_empty()
        || (tier == KuboTier::Cold && source.primary.tier != tier)
    {
        return Err(AppError::StaleContentMutation);
    }
    let json = serde_json::to_string(receipt).map_err(|e| AppError::Internal(e.to_string()))?;
    let tx = db.begin().await?;
    lock_bucket_for_ownership(&tx, &target.bucket).await?;
    let version = lock_version_by_id(&tx, &id.version_row_id)
        .await?
        .ok_or(AppError::StaleContentMutation)?;
    if version.bucket != target.bucket
        || version.key != target.key
        || version.object_id.as_deref() != Some(id.object_id.as_str())
        || (target.current && !version.is_latest)
    {
        return Err(AppError::StaleContentMutation);
    }
    if tx.get_database_backend() == DatabaseBackend::Postgres {
        object::Entity::find_by_id(&id.object_id)
            .select_only()
            .column(object::Column::Id)
            .lock_exclusive()
            .into_tuple::<String>()
            .one(&tx)
            .await?
            .ok_or(AppError::StaleContentMutation)?;
    }
    super::lock_residency_frontier(
        &tx,
        std::slice::from_ref(&id.version_row_id),
        &[
            source.primary.clone(),
            ResidencyLocation::new(tier, &id.cid),
        ],
    )
    .await?;
    let live = super::resolve_version_residency(&tx, &id.version_row_id).await?;
    if live.identity != *id || live.primary != source.primary || live.revision != source.revision {
        return Err(AppError::StaleContentMutation);
    }
    super::references::store_receipt(&tx, tier, &id.cid, &receipt.node_identity, &json).await?;
    if tier == KuboTier::Hot {
        if source.primary.tier == KuboTier::Cold {
            promote(&tx, source).await?;
        }
        primary_pins::confirm(&tx, &id.cid).await?;
        hot_unpin::confirm_repin(&tx, &id.cid).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn promote(tx: &DatabaseTransaction, source: &ResolvedVersionResidency) -> AppResult<()> {
    let id = &source.identity;
    let revision = source
        .revision
        .checked_add(1)
        .ok_or_else(|| AppError::Internal("residency revision exhausted".to_owned()))?;
    let moved = residency_reference::Entity::update_many()
        .col_expr(residency_reference::Column::Tier, Expr::value("hot"))
        .filter(residency_reference::Column::OwnerKind.eq("version"))
        .filter(residency_reference::Column::OwnerId.eq(&id.version_row_id))
        .filter(residency_reference::Column::Reason.eq("retained_version"))
        .filter(residency_reference::Column::Tier.eq("cold"))
        .filter(residency_reference::Column::Cid.eq(&id.cid))
        .exec(tx)
        .await?;
    if moved.rows_affected != 1 {
        return Err(AppError::StaleContentMutation);
    }
    version_residency::Entity::update_many()
        .col_expr(version_residency::Column::PrimaryTier, Expr::value("hot"))
        .col_expr(
            version_residency::Column::StorageClass,
            Expr::value("STANDARD"),
        )
        .col_expr(version_residency::Column::Revision, Expr::value(revision))
        .col_expr(
            version_residency::Column::UpdatedAt,
            Expr::value(database_now(tx).await?),
        )
        .filter(version_residency::Column::VersionRowId.eq(&id.version_row_id))
        .exec(tx)
        .await?;
    object_version::Entity::update_many()
        .col_expr(object_version::Column::StorageTier, Expr::value("hot"))
        .filter(object_version::Column::Id.eq(&id.version_row_id))
        .exec(tx)
        .await?;
    Ok(())
}
