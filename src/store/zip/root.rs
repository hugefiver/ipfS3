use chrono::{Duration, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection,
    EntityTrait, QueryFilter, Set, TransactionTrait,
    sea_query::{Expr, OnConflict},
};

use super::{invalid, lock_batch, manifest, required, stale};
use crate::{
    error::AppResult,
    store::{
        database_clock::database_now,
        entities::{zip_batch, zip_root_build, zip_root_reference},
    },
};

#[derive(Clone, Debug)]
pub struct RootClaim {
    pub batch_id: String,
    pub revision: i64,
    pub epoch: i64,
    pub worker: String,
}

fn upload_aborted(batch: &zip_batch::Model) -> bool {
    batch.state == "open"
        && batch.source == "mpu"
        && batch.fingerprint == "pending"
        && batch.root_status == "failed"
        && batch.root_error_code.as_deref() == Some(super::ROOT_UPLOAD_ABORTED)
}

/// Start an intent BEFORE any root RPC. A takeover retains earlier intents and
/// candidates; expired workers cannot validate or publish into the new epoch.
pub async fn claim_root(
    db: &DatabaseConnection,
    id: &str,
    worker: &str,
    lease_seconds: i64,
) -> AppResult<RootClaim> {
    if !required(worker) || !(1..=3600).contains(&lease_seconds) {
        return Err(invalid());
    }
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, id).await?;
    if upload_aborted(&batch)
        || !batch.manifest_prepared
        || matches!(
            batch.root_status.as_str(),
            "complete" | "partial" | "disabled" | "empty"
        )
        || (batch.state == "published" && batch.root_status != "failed")
        || !manifest::entries(&tx, id)
            .await?
            .iter()
            .any(|item| item.cid.is_some())
    {
        return Err(stale());
    }
    let now = database_now(&tx).await?;
    // A published/failed batch still owns its live root lease. Only an
    // expired (or explicitly released) lease permits a new epoch/revision.
    if batch.root_revision > 0 {
        let previous = zip_root_build::Entity::find_by_id((
            id.to_owned(),
            batch.root_revision,
            batch.root_epoch,
        ))
        .one(&tx)
        .await?
        .ok_or_else(stale)?;
        if previous.lease_until > now {
            return Err(stale());
        }
    }
    let revision = if batch.state == "published" {
        batch.root_revision.checked_add(1).ok_or_else(invalid)?
    } else {
        batch.root_revision.max(1)
    };
    let epoch = batch.root_epoch.checked_add(1).ok_or_else(invalid)?;
    let until = now + Duration::seconds(lease_seconds);
    zip_root_build::Entity::insert(zip_root_build::ActiveModel {
        batch_id: Set(id.to_owned()),
        revision: Set(revision),
        epoch: Set(epoch),
        worker: Set(worker.to_owned()),
        lease_until: Set(until),
        status: Set("intent".into()),
        error_code: Set(None),
        created_at: Set(now),
        updated_at: Set(now),
    })
    .exec(&tx)
    .await?;
    zip_batch::ActiveModel {
        root_revision: Set(revision),
        root_epoch: Set(epoch),
        updated_at: Set(now),
        ..batch.into()
    }
    .update(&tx)
    .await?;
    tx.commit().await?;
    Ok(RootClaim {
        batch_id: id.to_owned(),
        revision,
        epoch,
        worker: worker.to_owned(),
    })
}

/// `batch` is the row for `claim.batch_id` already locked in `tx`.
pub(super) async fn current_claim<C: ConnectionTrait>(
    tx: &C,
    batch: &zip_batch::Model,
    claim: &RootClaim,
) -> AppResult<zip_root_build::Model> {
    let build =
        zip_root_build::Entity::find_by_id((claim.batch_id.clone(), claim.revision, claim.epoch))
            .one(tx)
            .await?
            .ok_or_else(stale)?;
    if upload_aborted(batch)
        || batch.root_revision != claim.revision
        || batch.root_epoch != claim.epoch
        || build.worker != claim.worker
        || build.lease_until <= database_now(tx).await?
    {
        return Err(stale());
    }
    Ok(build)
}

pub async fn renew_claim(
    db: &DatabaseConnection,
    claim: &RootClaim,
    seconds: i64,
) -> AppResult<()> {
    if !(1..=3600).contains(&seconds) {
        return Err(invalid());
    }
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, &claim.batch_id).await?;
    renew_claim_in_transaction(&tx, &batch, claim, seconds).await?;
    tx.commit().await?;
    Ok(())
}

/// Caller already holds this claim's original batch lock. Seconds retain the
/// caller's existing renewal contract; publication uses the original 600s.
pub(crate) async fn renew_claim_in_transaction<C: ConnectionTrait>(
    tx: &C,
    batch: &zip_batch::Model,
    claim: &RootClaim,
    seconds: i64,
) -> AppResult<()> {
    let build = current_claim(tx, batch, claim).await?;
    if build.status == "unknown" || build.status == "failed" {
        return Err(stale());
    }
    let now = database_now(tx).await?;
    let active = match tx.get_database_backend() {
        DatabaseBackend::Postgres => Expr::cust("lease_until > clock_timestamp()"),
        DatabaseBackend::Sqlite => Expr::cust("julianday(lease_until) > julianday('now')"),
        DatabaseBackend::MySql => Expr::cust("FALSE"),
    };
    let updated = zip_root_build::Entity::update_many()
        .col_expr(
            zip_root_build::Column::LeaseUntil,
            Expr::value(now + Duration::seconds(seconds)),
        )
        .col_expr(zip_root_build::Column::UpdatedAt, Expr::value(now))
        .filter(zip_root_build::Column::BatchId.eq(&claim.batch_id))
        .filter(zip_root_build::Column::Revision.eq(claim.revision))
        .filter(zip_root_build::Column::Epoch.eq(claim.epoch))
        .filter(zip_root_build::Column::Worker.eq(&claim.worker))
        .filter(zip_root_build::Column::Status.eq(build.status))
        .filter(active)
        .exec(tx)
        .await?;
    if updated.rows_affected != 1 {
        return Err(stale());
    }
    Ok(())
}

pub async fn mark_invoked(db: &DatabaseConnection, claim: &RootClaim) -> AppResult<()> {
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, &claim.batch_id).await?;
    let build = current_claim(&tx, &batch, claim).await?;
    if !matches!(build.status.as_str(), "intent" | "reconciling") {
        return Err(stale());
    }
    if batch.state == "published" && batch.root_status == "failed" {
        super::publication::verify_root_retry_binding(&tx, &batch).await?;
    }
    zip_root_build::ActiveModel {
        status: Set("invoked".into()),
        updated_at: Set(Utc::now()),
        ..build.into()
    }
    .update(&tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Reconcile an earlier unknown/root candidate by read-only external probing.
/// The worker must verify the full DAG/pin again before recording a receipt;
/// do not claim the prior epoch's receipt as proof for this one.
pub async fn mark_reconciling(db: &DatabaseConnection, claim: &RootClaim) -> AppResult<()> {
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, &claim.batch_id).await?;
    let build = current_claim(&tx, &batch, claim).await?;
    if build.status != "intent" {
        return Err(stale());
    }
    zip_root_build::ActiveModel {
        status: Set("reconciling".into()),
        updated_at: Set(Utc::now()),
        ..build.into()
    }
    .update(&tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Lost external Commit/HTTP response: persist unknown BEFORE releasing claim;
/// a future worker must reconcile the intent/known CID, not presume success.
pub async fn mark_unknown(db: &DatabaseConnection, claim: &RootClaim) -> AppResult<()> {
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, &claim.batch_id).await?;
    let build = current_claim(&tx, &batch, claim).await?;
    if build.status != "invoked" {
        return Err(stale());
    }
    let now = database_now(&tx).await?;
    zip_root_build::ActiveModel {
        status: Set("unknown".into()),
        lease_until: Set(now),
        updated_at: Set(now),
        ..build.into()
    }
    .update(&tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Record an externally returned CID even if the claim was superseded. This
/// never adopts or removes it; an old worker cannot overwrite current state.
pub async fn retain_candidate(
    db: &DatabaseConnection,
    claim: &RootClaim,
    node: &str,
    tier: &str,
    cid: &str,
) -> AppResult<()> {
    if !required(node) || !required(cid) || !matches!(tier, "hot" | "cold") {
        return Err(invalid());
    }
    let tx = db.begin().await?;
    lock_batch(&tx, &claim.batch_id).await?;
    let build =
        zip_root_build::Entity::find_by_id((claim.batch_id.clone(), claim.revision, claim.epoch))
            .one(&tx)
            .await?
            .ok_or_else(stale)?;
    if build.worker != claim.worker
        || !matches!(
            build.status.as_str(),
            "reconciling" | "invoked" | "unknown" | "verified"
        )
    {
        return Err(stale());
    }
    let now = Utc::now();
    let inserted = zip_root_reference::Entity::insert(zip_root_reference::ActiveModel {
        batch_id: Set(claim.batch_id.clone()),
        revision: Set(claim.revision),
        epoch: Set(claim.epoch),
        node_identity: Set(node.into()),
        tier: Set(tier.into()),
        cid: Set(cid.into()),
        state: Set("retained".into()),
        verification_receipt: Set(None),
        logical_released_at: Set(None),
        created_at: Set(now),
        updated_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([
            zip_root_reference::Column::BatchId,
            zip_root_reference::Column::Revision,
            zip_root_reference::Column::Epoch,
            zip_root_reference::Column::NodeIdentity,
            zip_root_reference::Column::Tier,
            zip_root_reference::Column::Cid,
        ])
        .do_nothing()
        .to_owned(),
    )
    .exec_without_returning(&tx)
    .await?;
    if inserted == 1 && tier == "hot" {
        crate::store::hot_unpin::reacquire(&tx, &[cid]).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Active reference for verification/adoption, not historical response replay.
pub(super) async fn reference<C: ConnectionTrait>(
    db: &C,
    claim: &RootClaim,
    node: &str,
    tier: &str,
    cid: &str,
) -> AppResult<zip_root_reference::Model> {
    zip_root_reference::Entity::find_by_id((
        claim.batch_id.clone(),
        claim.revision,
        claim.epoch,
        node.to_owned(),
        tier.to_owned(),
        cid.to_owned(),
    ))
    .filter(zip_root_reference::Column::LogicalReleasedAt.is_null())
    .one(db)
    .await?
    .ok_or_else(stale)
}

/// Only call after the worker independently verifies recursive pin and full DAG.
/// The receipt is durable but is not a substitute for the worker's external check.
pub async fn verify_root(
    db: &DatabaseConnection,
    claim: &RootClaim,
    node: &str,
    tier: &str,
    cid: &str,
    receipt: &str,
) -> AppResult<()> {
    if !required(receipt) {
        return Err(invalid());
    }
    let tx = db.begin().await?;
    let batch = lock_batch(&tx, &claim.batch_id).await?;
    let build = current_claim(&tx, &batch, claim).await?;
    if !matches!(build.status.as_str(), "invoked" | "reconciling") {
        return Err(stale());
    }
    let found = reference(&tx, claim, node, tier, cid).await?;
    if found.verification_receipt.is_some() {
        return Err(stale());
    }
    zip_root_reference::ActiveModel {
        verification_receipt: Set(Some(receipt.into())),
        updated_at: Set(Utc::now()),
        ..found.into()
    }
    .update(&tx)
    .await?;
    zip_root_build::ActiveModel {
        status: Set("verified".into()),
        updated_at: Set(Utc::now()),
        ..build.into()
    }
    .update(&tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Includes unknown, invoked, and verified intents; candidate refs come from
/// `snapshot`. A process restart never substitutes an in-memory status.
pub async fn recovery(db: &DatabaseConnection, id: &str) -> AppResult<Vec<zip_root_build::Model>> {
    let builds = zip_root_build::Entity::find()
        .filter(zip_root_build::Column::BatchId.eq(id))
        .all(db)
        .await?;
    Ok(builds
        .into_iter()
        .filter(|b| b.status != "failed")
        .collect())
}

/// Exact owner AND physical node/tier/CID existence; a same-CID different-node
/// active reference does not prove ownership. Released rows remain in history;
/// `absent` is not evidence that Kubo GC ran.
pub async fn root_existence(
    db: &DatabaseConnection,
    id: &str,
    node: &str,
    tier: &str,
    cid: &str,
) -> AppResult<&'static str> {
    let refs = zip_root_reference::Entity::find()
        .filter(zip_root_reference::Column::BatchId.eq(id))
        .filter(zip_root_reference::Column::NodeIdentity.eq(node))
        .filter(zip_root_reference::Column::Tier.eq(tier))
        .filter(zip_root_reference::Column::Cid.eq(cid))
        .filter(zip_root_reference::Column::LogicalReleasedAt.is_null())
        .all(db)
        .await?;
    Ok(if refs.iter().any(|r| r.state == "adopted") {
        "adopted"
    } else if !refs.is_empty() {
        "retained"
    } else {
        "absent"
    })
}
