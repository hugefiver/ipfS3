use sea_orm::{FromQueryResult, QueryResult};

use crate::{
    error::AppResult,
    residency::{
        KuboTier, PhysicalResidencySnapshot, ResidencyLocation, ResolvedVersionResidency,
        StorageClass, VerificationState, VersionResidencyIdentity, model::corrupt,
    },
    store::entities::{object, physical_residency},
};

pub(crate) const RESIDENCY_COLUMNS: &str =
    "v.storage_tier, r.object_id AS r_object, r.cid AS r_cid,
    r.primary_tier, r.storage_class, r.revision,
    p.tier AS p_tier, p.cid AS p_cid, p.verification_state AS p_verification_state,
    p.node_identity AS p_node_identity, p.verification_receipt AS p_verification_receipt,
    p.verified_at AS p_verified_at, p.created_at AS p_created_at, p.updated_at AS p_updated_at";

pub(crate) const RESIDENCY_JOINS: &str =
    "LEFT JOIN version_residencies r ON r.version_row_id = v.id
    LEFT JOIN physical_residencies p ON p.tier = v.storage_tier AND p.cid = o.cid";

pub(crate) fn decode_residency(
    row: &QueryResult,
    version: &str,
    object: &object::Model,
) -> AppResult<ResolvedVersionResidency> {
    let tier = KuboTier::from_db_str(&row.try_get::<String>("", "storage_tier")?)?;
    let storage_class = match tier {
        KuboTier::Hot => StorageClass::Standard,
        KuboTier::Cold => StorageClass::StandardIa,
    };
    let stored: Option<String> = row.try_get("", "r_object")?;
    let revision = if let Some(owner) = &stored {
        let revision: i64 = row.try_get("", "revision")?;
        if owner != &object.id
            || row.try_get::<String>("", "r_cid")? != object.cid
            || row.try_get::<String>("", "primary_tier")? != tier.as_db_str()
            || row.try_get::<String>("", "storage_class")? != storage_class.as_db_str()
            || revision <= 0
        {
            return Err(corrupt(
                "residency identity does not match version metadata",
            ));
        }
        revision
    } else if tier == KuboTier::Hot {
        1
    } else {
        return Err(corrupt("cold version has no published residency"));
    };
    let primary = ResidencyLocation::new(tier, &object.cid);
    let physical = if row.try_get::<Option<String>>("", "p_tier")?.is_some() {
        super::physical_snapshot(physical_residency::Model::from_query_result(row, "p_")?)?
    } else if tier == KuboTier::Hot && stored.is_none() {
        PhysicalResidencySnapshot {
            location: primary.clone(),
            verification_state: VerificationState::Pending,
            node_identity: None,
            verification_receipt: None,
            verified_at: None,
        }
    } else {
        return Err(corrupt("primary physical residency is missing"));
    };
    Ok(ResolvedVersionResidency {
        identity: VersionResidencyIdentity::new(version, &object.id, &object.cid),
        primary,
        storage_class,
        revision,
        physical,
    })
}
