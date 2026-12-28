use sea_orm::{
    ActiveValue::Set, ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseTransaction,
    EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Statement,
    sea_query::OnConflict,
};

use crate::{
    error::{AppError, AppResult},
    residency::{
        KuboTier, PhysicalResidencySnapshot, PhysicalVerification, ReferenceReason,
        ReferenceSummary, ResidencyLocation, ResolvedVersionResidency, StorageClass,
        VerificationState, VersionResidencyIdentity, model::corrupt,
    },
    store::{
        database_clock::database_now,
        entities::{
            object, object_version, physical_residency, residency_reference, version_residency,
        },
    },
};

const OWNER_VERSION: &str = "version";
const OWNER_TRANSITION: &str = "transition";

/// Verified bindings are shared by CID and must never be rebound.
pub(crate) async fn apply_hot_publication_verification<C: ConnectionTrait>(
    txn: &C,
    cid: &str,
    verification: &PhysicalVerification,
) -> AppResult<()> {
    let PhysicalVerification::Verified {
        node_identity,
        receipt,
    } = verification
    else {
        return Err(AppError::InvalidArgument(
            "hot publication requires verified residency".to_owned(),
        ));
    };
    if node_identity.is_empty() || receipt.is_empty() {
        return Err(AppError::InvalidArgument(
            "verified residency requires node identity and receipt".to_owned(),
        ));
    }

    store_receipt(txn, KuboTier::Hot, cid, node_identity, receipt)
        .await
        .map(|_| ())
}

pub async fn attach_hot_in_transaction<C: ConnectionTrait>(
    txn: &C,
    identity: &VersionResidencyIdentity,
    verification: &PhysicalVerification,
) -> AppResult<ResolvedVersionResidency> {
    validate_identity(identity)?;
    let (version, object) = lock_and_validate_version(txn, identity).await?;
    if version.storage_tier != "hot" {
        return Err(corrupt("cannot attach a hot residency to a cold version"));
    }
    let now = database_now(txn).await?;
    attach_physical_hot(txn, &identity.cid, verification, now).await?;

    let residency = version_residency::Entity::find_by_id(&identity.version_row_id)
        .one(txn)
        .await?;
    if let Some(existing) = residency {
        validate_existing_version_residency(&existing, identity)?;
    } else {
        version_residency::Entity::insert(version_residency::ActiveModel {
            version_row_id: Set(version.id.clone()),
            object_id: Set(object.id.clone()),
            primary_tier: Set(KuboTier::Hot.as_db_str().to_owned()),
            storage_class: Set(StorageClass::Standard.as_db_str().to_owned()),
            cid: Set(object.cid.clone()),
            revision: Set(1),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(txn)
        .await?;
    }

    residency_reference::Entity::insert(residency_reference::ActiveModel {
        owner_kind: Set(OWNER_VERSION.to_owned()),
        owner_id: Set(version.id.clone()),
        reason: Set(ReferenceReason::RetainedVersion.as_db_str().to_owned()),
        version_row_id: Set(version.id),
        object_id: Set(object.id),
        tier: Set(KuboTier::Hot.as_db_str().to_owned()),
        cid: Set(object.cid),
        created_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([
            residency_reference::Column::OwnerKind,
            residency_reference::Column::OwnerId,
            residency_reference::Column::Reason,
            residency_reference::Column::Tier,
            residency_reference::Column::Cid,
        ])
        .do_nothing()
        .to_owned(),
    )
    .exec_without_returning(txn)
    .await?;

    crate::store::hot_unpin::reacquire(txn, &[&identity.cid]).await?;
    resolve_version_residency(txn, &identity.version_row_id).await
}

pub async fn resolve_version_residency<C: ConnectionTrait>(
    db: &C,
    version_row_id: &str,
) -> AppResult<ResolvedVersionResidency> {
    if version_row_id.is_empty() {
        return Err(corrupt("empty version identity"));
    }
    use super::{RESIDENCY_COLUMNS, RESIDENCY_JOINS, decode_residency};
    use sea_orm::FromQueryResult;
    let row = db
        .query_one(Statement::from_sql_and_values(
            db.get_database_backend(),
            format!(
                "SELECT o.*, {RESIDENCY_COLUMNS} FROM object_versions v JOIN objects o
            ON o.id=v.object_id AND o.bucket=v.bucket AND o.key=v.key {RESIDENCY_JOINS}
            WHERE v.id=$1 AND v.kind='object'"
            ),
            [version_row_id.into()],
        ))
        .await?
        .ok_or_else(|| corrupt("residency owner version is missing"))?;
    decode_residency(
        &row,
        version_row_id,
        &object::Model::from_query_result(&row, "")?,
    )
}

pub async fn release_version_reference_in_transaction<C: ConnectionTrait>(
    txn: &C,
    version_row_id: &str,
) -> AppResult<bool> {
    let Some(residency) = version_residency::Entity::find_by_id(version_row_id)
        .one(txn)
        .await?
    else {
        return Ok(false);
    };
    let deleted = residency_reference::Entity::delete_many()
        .filter(residency_reference::Column::OwnerKind.eq(OWNER_VERSION))
        .filter(residency_reference::Column::OwnerId.eq(version_row_id))
        .filter(
            residency_reference::Column::Reason.eq(ReferenceReason::RetainedVersion.as_db_str()),
        )
        .filter(residency_reference::Column::VersionRowId.eq(version_row_id))
        .filter(residency_reference::Column::ObjectId.eq(residency.object_id))
        .filter(residency_reference::Column::Tier.eq(residency.primary_tier))
        .filter(residency_reference::Column::Cid.eq(residency.cid))
        .exec(txn)
        .await?;
    Ok(deleted.rows_affected == 1)
}

pub async fn attach_transition_hold_in_transaction(
    txn: &DatabaseTransaction,
    transition_id: &str,
    reason: ReferenceReason,
    identity: &VersionResidencyIdentity,
    location: &ResidencyLocation,
) -> AppResult<bool> {
    if transition_id.is_empty()
        || !matches!(
            reason,
            ReferenceReason::TransitionStaging | ReferenceReason::TransitionCleanupHold
        )
    {
        return Err(AppError::InvalidArgument(
            "invalid transition residency hold".to_owned(),
        ));
    }
    validate_identity(identity)?;
    lock_and_validate_version(txn, identity).await?;
    if physical_residency::Entity::find_by_id((
        location.tier.as_db_str().to_owned(),
        location.cid.clone(),
    ))
    .one(txn)
    .await?
    .is_none()
    {
        return Err(corrupt("transition hold physical residency is missing"));
    }
    let now = database_now(txn).await?;
    let inserted = residency_reference::Entity::insert(residency_reference::ActiveModel {
        owner_kind: Set(OWNER_TRANSITION.to_owned()),
        owner_id: Set(transition_id.to_owned()),
        reason: Set(reason.as_db_str().to_owned()),
        version_row_id: Set(identity.version_row_id.clone()),
        object_id: Set(identity.object_id.clone()),
        tier: Set(location.tier.as_db_str().to_owned()),
        cid: Set(location.cid.clone()),
        created_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([
            residency_reference::Column::OwnerKind,
            residency_reference::Column::OwnerId,
            residency_reference::Column::Reason,
            residency_reference::Column::Tier,
            residency_reference::Column::Cid,
        ])
        .do_nothing()
        .to_owned(),
    )
    .exec_without_returning(txn)
    .await?;
    if inserted == 1 && location.tier == KuboTier::Hot {
        crate::store::hot_unpin::reacquire(txn, &[&location.cid]).await?;
    }
    Ok(inserted == 1)
}

pub async fn release_transition_hold_in_transaction(
    txn: &DatabaseTransaction,
    transition_id: &str,
    reason: ReferenceReason,
    location: &ResidencyLocation,
) -> AppResult<bool> {
    if transition_id.is_empty()
        || !matches!(
            reason,
            ReferenceReason::TransitionStaging | ReferenceReason::TransitionCleanupHold
        )
    {
        return Err(AppError::InvalidArgument(
            "invalid transition residency hold".to_owned(),
        ));
    }
    if location.tier == KuboTier::Hot {
        crate::store::hot_unpin::release_from(txn,
            "SELECT o.bucket,r.cid FROM residency_references r JOIN objects o ON o.id=r.object_id
             WHERE r.owner_kind='transition' AND r.owner_id=$1 AND r.reason=$2 AND r.tier='hot' AND r.cid=$3",
            vec![transition_id.into(), reason.as_db_str().into(), location.cid.as_str().into()]).await?;
    }
    let deleted = residency_reference::Entity::delete_many()
        .filter(residency_reference::Column::OwnerKind.eq(OWNER_TRANSITION))
        .filter(residency_reference::Column::OwnerId.eq(transition_id))
        .filter(residency_reference::Column::Reason.eq(reason.as_db_str()))
        .filter(residency_reference::Column::Tier.eq(location.tier.as_db_str()))
        .filter(residency_reference::Column::Cid.eq(&location.cid))
        .exec(txn)
        .await?;
    Ok(deleted.rows_affected == 1)
}

/// Locks residency rows in deterministic version/reference/physical order.
/// Callers must acquire existing version, owner, and lease frontiers first.
pub async fn lock_residency_frontier(
    txn: &DatabaseTransaction,
    version_row_ids: &[String],
    locations: &[ResidencyLocation],
) -> AppResult<()> {
    let mut version_row_ids = version_row_ids.to_vec();
    version_row_ids.sort();
    version_row_ids.dedup();
    let mut locations = locations.to_vec();
    locations.sort();
    locations.dedup();

    for version_row_id in &version_row_ids {
        let query = version_residency::Entity::find_by_id(version_row_id);
        if txn.get_database_backend() == DatabaseBackend::Postgres {
            query.lock_exclusive().one(txn).await?;
        } else {
            query.one(txn).await?;
        }
    }
    if !version_row_ids.is_empty() {
        let mut query = residency_reference::Entity::find()
            .filter(residency_reference::Column::VersionRowId.is_in(version_row_ids))
            .order_by_asc(residency_reference::Column::VersionRowId)
            .order_by_asc(residency_reference::Column::OwnerKind)
            .order_by_asc(residency_reference::Column::OwnerId)
            .order_by_asc(residency_reference::Column::Reason)
            .order_by_asc(residency_reference::Column::Tier)
            .order_by_asc(residency_reference::Column::Cid);
        if txn.get_database_backend() == DatabaseBackend::Postgres {
            query = query.lock_exclusive();
        }
        query.all(txn).await?;
    }
    for location in &locations {
        let query = physical_residency::Entity::find_by_id((
            location.tier.as_db_str().to_owned(),
            location.cid.clone(),
        ));
        if txn.get_database_backend() == DatabaseBackend::Postgres {
            query.lock_exclusive().one(txn).await?;
        } else {
            query.one(txn).await?;
        }
    }
    Ok(())
}

/// Returns authoritative known references for observability and fencing only.
/// No count returned by this function authorizes deletion or unpinning.
pub async fn reference_summary_in_transaction(
    txn: &DatabaseTransaction,
    location: &ResidencyLocation,
) -> AppResult<ReferenceSummary> {
    let count_reason = |reason: ReferenceReason| {
        residency_reference::Entity::find()
            .filter(residency_reference::Column::Tier.eq(location.tier.as_db_str()))
            .filter(residency_reference::Column::Cid.eq(&location.cid))
            .filter(residency_reference::Column::Reason.eq(reason.as_db_str()))
            .count(txn)
    };
    let explicit = count_reason(ReferenceReason::RetainedVersion).await?;
    let implicit =
        if location.tier == KuboTier::Hot {
            txn.query_one(Statement::from_sql_and_values(txn.get_database_backend(),
            "SELECT count(*) AS retained FROM object_versions v JOIN objects o ON o.id=v.object_id
             WHERE v.storage_tier='hot' AND o.cid=$1 AND NOT EXISTS (
                SELECT 1 FROM version_residencies r WHERE r.version_row_id=v.id)",
            [location.cid.clone().into()])).await?.expect("aggregate always returns one row")
            .try_get::<i64>("", "retained")? as u64
        } else {
            0
        };
    let retained_versions = explicit + implicit;
    let transition_staging_holds = count_reason(ReferenceReason::TransitionStaging).await?;
    let transition_cleanup_holds = count_reason(ReferenceReason::TransitionCleanupHold).await?;

    // Hot retention follows live demand, including references still waiting for quota.
    let (active_lease_targets, active_lease_owners) = if location.tier == KuboTier::Hot {
        let now = database_now(txn).await?.timestamp_micros();
        // Resource keys normalize CIDv0 to CIDv1; object metadata keeps the original spelling.
        let target = crate::pinning::provider::canonical_resource_cid(&location.cid).ok();
        let counts = txn.query_one(Statement::from_sql_and_values(
            txn.get_database_backend(),
            "SELECT (SELECT COUNT(*) FROM pin_refs WHERE cid = $1 AND expires_at > $2) AS targets, \
                    (SELECT COUNT(DISTINCT r.owner_object_id) FROM pin_refs r JOIN objects o ON o.id = r.owner_object_id \
                     WHERE o.cid = $3 AND r.expires_at > $2) AS owners",
            [target.into(), now.into(), location.cid.clone().into()],
        )).await?.expect("aggregate counts always return a row");
        (
            counts.try_get::<i64>("", "targets")? as u64,
            counts.try_get::<i64>("", "owners")? as u64,
        )
    } else {
        (0, 0)
    };

    Ok(ReferenceSummary {
        retained_versions,
        transition_staging_holds,
        transition_cleanup_holds,
        active_lease_targets,
        active_lease_owners,
    })
}

pub async fn mark_hot_verified_in_transaction(
    txn: &DatabaseTransaction,
    identity: &VersionResidencyIdentity,
    node_identity: &str,
    receipt: &str,
) -> AppResult<bool> {
    if node_identity.is_empty() || receipt.is_empty() {
        return Err(AppError::InvalidArgument(
            "verified residency requires node identity and receipt".to_owned(),
        ));
    }
    let (version, _) = lock_and_validate_version(txn, identity).await?;
    if version.storage_tier != "hot" {
        return Err(corrupt("verification owner is no longer hot"));
    }
    store_receipt(txn, KuboTier::Hot, &identity.cid, node_identity, receipt).await
}

pub(super) async fn store_receipt<C: ConnectionTrait>(
    txn: &C,
    tier: KuboTier,
    cid: &str,
    node_identity: &str,
    receipt: &str,
) -> AppResult<bool> {
    let written = txn.execute(Statement::from_sql_and_values(txn.get_database_backend(),
        "INSERT INTO physical_residencies(tier,cid,node_identity,verification_state,verification_receipt,verified_at,created_at,updated_at)
         VALUES ($1,$2,$3,'verified',$4,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
         ON CONFLICT(tier,cid) DO UPDATE SET node_identity=excluded.node_identity,
            verification_state='verified', verification_receipt=excluded.verification_receipt,
            verified_at=excluded.verified_at, updated_at=excluded.updated_at
         WHERE physical_residencies.verification_state IN ('pending','failed')", [tier.as_db_str().into(),cid.into(),node_identity.into(),receipt.into()])).await?;
    if written.rows_affected() == 1 {
        return Ok(true);
    }
    let existing =
        physical_residency::Entity::find_by_id((tier.as_db_str().to_owned(), cid.to_owned()))
            .one(txn)
            .await?
            .ok_or_else(|| corrupt("verification physical residency is missing"))?;
    if existing.verification_state == "verified"
        && existing.node_identity.as_deref() == Some(node_identity)
        && existing.verification_receipt.as_deref() == Some(receipt)
    {
        Ok(false)
    } else {
        Err(corrupt("conflicting physical verification receipt"))
    }
}

async fn lock_and_validate_version<C: ConnectionTrait>(
    txn: &C,
    identity: &VersionResidencyIdentity,
) -> AppResult<(object_version::Model, object::Model)> {
    let query = object_version::Entity::find_by_id(&identity.version_row_id);
    let version = if txn.get_database_backend() == DatabaseBackend::Postgres {
        query.lock_exclusive().one(txn).await?
    } else {
        query.one(txn).await?
    }
    .ok_or_else(|| corrupt("residency owner version is missing"))?;
    if version.kind != "object" || version.object_id.as_deref() != Some(&identity.object_id) {
        return Err(corrupt(
            "delete marker or mismatched version cannot own residency",
        ));
    }
    let object = object::Entity::find_by_id(&identity.object_id)
        .one(txn)
        .await?
        .ok_or_else(|| corrupt("residency object is missing"))?;
    if object.cid != identity.cid || object.bucket != version.bucket || object.key != version.key {
        return Err(corrupt(
            "residency identity does not match immutable object metadata",
        ));
    }
    Ok((version, object))
}

async fn attach_physical_hot<C: ConnectionTrait>(
    txn: &C,
    cid: &str,
    verification: &PhysicalVerification,
    now: chrono::DateTime<chrono::Utc>,
) -> AppResult<()> {
    if matches!(verification, PhysicalVerification::Verified { .. }) {
        return apply_hot_publication_verification(txn, cid, verification).await;
    }
    physical_residency::Entity::insert(physical_residency::ActiveModel {
        tier: Set(KuboTier::Hot.as_db_str().to_owned()),
        cid: Set(cid.to_owned()),
        node_identity: Set(None),
        verification_state: Set("pending".into()),
        verification_receipt: Set(None),
        verified_at: Set(None),
        created_at: Set(now),
        updated_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([
            physical_residency::Column::Tier,
            physical_residency::Column::Cid,
        ])
        .do_nothing()
        .to_owned(),
    )
    .exec_without_returning(txn)
    .await?;

    Ok(())
}

fn validate_identity(identity: &VersionResidencyIdentity) -> AppResult<()> {
    if identity.version_row_id.is_empty()
        || identity.object_id.is_empty()
        || identity.cid.is_empty()
    {
        Err(AppError::InvalidArgument(
            "residency identity fields must not be empty".to_owned(),
        ))
    } else {
        Ok(())
    }
}

fn validate_existing_version_residency(
    existing: &version_residency::Model,
    identity: &VersionResidencyIdentity,
) -> AppResult<()> {
    if existing.object_id == identity.object_id
        && existing.cid == identity.cid
        && existing.primary_tier == KuboTier::Hot.as_db_str()
        && existing.storage_class == StorageClass::Standard.as_db_str()
        && existing.revision > 0
    {
        Ok(())
    } else {
        Err(corrupt("conflicting version residency attach"))
    }
}

pub(crate) fn physical_snapshot(
    row: physical_residency::Model,
) -> AppResult<PhysicalResidencySnapshot> {
    let tier = KuboTier::from_db_str(&row.tier)?;
    let verification_state = VerificationState::from_db_str(&row.verification_state)?;
    let valid_shape = match verification_state {
        VerificationState::Verified => {
            row.node_identity
                .as_deref()
                .is_some_and(|value| !value.is_empty())
                && row
                    .verification_receipt
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                && row.verified_at.is_some()
        }
        VerificationState::Pending | VerificationState::Failed => {
            row.node_identity.is_none()
                && row.verification_receipt.is_none()
                && row.verified_at.is_none()
        }
    };
    if !valid_shape {
        return Err(corrupt("invalid physical verification shape"));
    }
    Ok(PhysicalResidencySnapshot {
        location: ResidencyLocation::new(tier, row.cid),
        verification_state,
        node_identity: row.node_identity,
        verification_receipt: row.verification_receipt,
        verified_at: row.verified_at,
    })
}
