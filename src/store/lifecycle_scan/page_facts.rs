use std::collections::{BTreeMap, BTreeSet};

use sea_orm::{ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter};

use crate::{
    error::{AppError, AppResult},
    residency::model::{KuboTier, StorageClass, VerificationState, corrupt},
    store::{
        entities::{object, object_version, physical_residency, version_residency},
        object_version::{VersionKind, version_kind},
    },
};

// Two binds per physical location; keep both statement size and predicate depth
// bounded even at the maximum scan page size.
const FACTS_BATCH_SIZE: usize = 200;

/// Candidate-only observations, never authority to execute lifecycle actions.
pub(super) struct PageFacts {
    residencies: BTreeMap<String, version_residency::Model>,
    physical: BTreeMap<(String, String), physical_residency::Model>,
}

impl PageFacts {
    pub(super) async fn load<C: ConnectionTrait>(
        db: &C,
        rows: &[(object_version::Model, Option<object::Model>)],
    ) -> AppResult<Self> {
        let ids: Vec<_> = rows
            .iter()
            .filter(|(row, _)| row.kind == "object")
            .map(|(row, _)| row.id.clone())
            .collect();
        let mut residencies = BTreeMap::new();
        for batch in ids.chunks(FACTS_BATCH_SIZE) {
            for row in version_residency::Entity::find()
                .filter(version_residency::Column::VersionRowId.is_in(batch.iter().cloned()))
                .all(db)
                .await?
            {
                residencies.insert(row.version_row_id.clone(), row);
            }
        }
        let locations: Vec<_> = rows
            .iter()
            .filter_map(|(row, object)| {
                object
                    .as_ref()
                    .map(|o| (row.storage_tier.clone(), o.cid.clone()))
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut physical = BTreeMap::new();
        for batch in locations.chunks(FACTS_BATCH_SIZE) {
            let condition = batch
                .iter()
                .fold(Condition::any(), |condition, (tier, cid)| {
                    condition.add(
                        Condition::all()
                            .add(physical_residency::Column::Tier.eq(tier.clone()))
                            .add(physical_residency::Column::Cid.eq(cid.clone())),
                    )
                });
            for row in physical_residency::Entity::find()
                .filter(condition)
                .all(db)
                .await?
            {
                physical.insert((row.tier.clone(), row.cid.clone()), row);
            }
        }
        Ok(Self {
            residencies,
            physical,
        })
    }

    pub(super) fn evaluate(
        &self,
        row: &object_version::Model,
        joined_object: Option<&object::Model>,
    ) -> AppResult<(Option<StorageClass>, bool)> {
        if version_kind(row)? == VersionKind::DeleteMarker {
            return Ok((None, false));
        }
        let object = joined_object.ok_or_else(|| {
            AppError::Internal("lifecycle content version has no object".to_owned())
        })?;
        if row.object_id.as_deref() != Some(&object.id)
            || row.bucket != object.bucket
            || row.key != object.key
        {
            return Err(AppError::Internal(
                "lifecycle content owner mismatch".to_owned(),
            ));
        }
        let tier = KuboTier::from_db_str(&row.storage_tier)?;
        let storage_class = match tier {
            KuboTier::Hot => StorageClass::Standard,
            KuboTier::Cold => StorageClass::StandardIa,
        };
        let residency = self.residencies.get(&row.id);
        if let Some(residency) = residency {
            if residency.object_id != object.id
                || residency.cid != object.cid
                || residency.primary_tier != row.storage_tier
                || residency.storage_class != storage_class.as_db_str()
                || residency.revision <= 0
            {
                return Err(corrupt(
                    "residency identity does not match version metadata",
                ));
            }
        } else if tier == KuboTier::Cold {
            return Err(corrupt("cold version has no published residency"));
        }
        let verification = match self
            .physical
            .get(&(row.storage_tier.clone(), object.cid.clone()))
        {
            Some(physical) => {
                crate::store::residency::physical_snapshot(physical.clone())?.verification_state
            }
            None if residency.is_none() => VerificationState::Pending,
            None => return Err(corrupt("primary physical residency is missing")),
        };
        Ok((
            Some(storage_class),
            tier == KuboTier::Hot && verification == VerificationState::Verified,
        ))
    }
}
