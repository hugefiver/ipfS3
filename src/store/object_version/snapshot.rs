use sea_orm::{ConnectionTrait, FromQueryResult, QueryResult, Statement, Value};

use super::{
    BucketVersioningState, ObjectReadSnapshot, PublicVersionId, ResolvedVersion, VersionKind,
    VersionSelector, invalid_version_index, no_such_key, no_such_version,
};
use crate::{
    error::{AppError, AppResult},
    pinning::tags::ObjectTag,
    residency::{
        KuboTier, ResolvedVersionResidency, StorageClass, VersionResidencyIdentity, model::corrupt,
    },
    store::{
        entities::{object, physical_residency},
        residency::physical_snapshot,
    },
};

pub(crate) async fn read_snapshot_projected<C: ConnectionTrait>(
    db: &C,
    bucket: &str,
    key: &str,
    selector: &VersionSelector,
    include_tags: bool,
) -> AppResult<ObjectReadSnapshot> {
    let mut values: Vec<Value> = vec![bucket.into(), key.into()];
    let selection = match selector {
        VersionSelector::Current => "v.is_latest = TRUE",
        VersionSelector::Exact(PublicVersionId::Null) => "v.version_id IS NULL",
        VersionSelector::Exact(PublicVersionId::Opaque(id)) => {
            values.push(id.as_str().into());
            "v.version_id = $3"
        }
    };
    let marker_projection = if matches!(selector, VersionSelector::Current) {
        ", CASE WHEN v.kind = 'delete_marker' THEN EXISTS (SELECT 1 FROM objects m \
         WHERE m.bucket = v.bucket AND m.key = v.key AND m.is_latest = TRUE) ELSE FALSE END AS marker_conflict"
    } else {
        ""
    };
    let (tag_columns, tag_join, order) = if include_tags {
        (
            ", t.key AS tag_key, t.value AS tag_value",
            "LEFT JOIN object_tags t ON t.object_id = o.id",
            "ORDER BY t.key",
        )
    } else {
        ("", "", "")
    };
    let sql = format!(
        "SELECT b.versioning_status, v.id AS v_id, v.version_id, v.kind,
        v.object_id, v.is_latest AS v_latest, v.sequence, v.lifecycle_age_started_at,
        v.became_noncurrent_at, v.created_at AS v_created, o.*,
        r.object_id AS r_object, r.cid AS r_cid, r.primary_tier, r.storage_class, r.revision,
        p.tier AS p_tier, p.cid AS p_cid, p.verification_state AS p_verification_state,
        p.node_identity AS p_node_identity, p.verification_receipt AS p_verification_receipt,
        p.verified_at AS p_verified_at, p.created_at AS p_created_at, p.updated_at AS p_updated_at
        {marker_projection} {tag_columns}
        FROM (SELECT name, versioning_status FROM buckets WHERE name = $1) b
        LEFT JOIN object_versions v ON v.bucket = b.name AND v.key = $2 AND {selection}
        LEFT JOIN objects o ON o.id = v.object_id
        LEFT JOIN version_residencies r ON r.version_row_id = v.id
        LEFT JOIN physical_residencies p ON p.tier = r.primary_tier AND p.cid = r.cid
        {tag_join} {order}"
    );
    let rows = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            sql,
            values,
        ))
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| AppError::NoSuchBucket(bucket.to_owned()))?;
    let versioning_state = BucketVersioningState::from_db_value(
        row.try_get::<Option<String>>("", "versioning_status")?
            .as_deref(),
    )?;
    let current = matches!(selector, VersionSelector::Current);
    if let VersionSelector::Exact(id) = selector {
        if versioning_state == BucketVersioningState::Unversioned {
            return Err(AppError::InvalidArgument(
                "version IDs are unavailable for an unversioned bucket".to_owned(),
            ));
        }
        if let PublicVersionId::Opaque(value) = id {
            PublicVersionId::parse_s3(value)?;
        }
    }
    let id = row
        .try_get::<Option<String>>("", "v_id")?
        .ok_or_else(|| match selector {
            VersionSelector::Current => no_such_key(bucket, key),
            VersionSelector::Exact(id) => no_such_version(bucket, key, id),
        })?;
    let public_id = row.try_get::<Option<String>>("", "version_id")?;
    let public_id = match public_id {
        Some(id) => PublicVersionId::parse_s3(&id).map_err(|_| invalid_version_index())?,
        None => PublicVersionId::Null,
    };
    let kind: String = row.try_get("", "kind")?;
    let object_id: Option<String> = row.try_get("", "object_id")?;
    let (kind, object, residency) = match (kind.as_str(), object_id) {
        ("object", Some(_)) => {
            let object =
                object::Model::from_query_result(row, "").map_err(|_| invalid_version_index())?;
            if object.bucket != bucket || object.key != key || (current && !object.is_latest) {
                return Err(invalid_version_index());
            }
            let residency = decode_residency(row, &id, &object)?;
            (VersionKind::Object, Some(object), Some(residency))
        }
        ("delete_marker", None) if !current || !row.try_get::<bool>("", "marker_conflict")? => {
            (VersionKind::DeleteMarker, None, None)
        }
        _ => return Err(invalid_version_index()),
    };
    let version = ResolvedVersion::new(
        id,
        key.to_owned(),
        public_id.as_s3_str().to_owned(),
        kind,
        object,
        row.try_get("", "v_latest")?,
        row.try_get("", "sequence")?,
        row.try_get("", "lifecycle_age_started_at")?,
        row.try_get("", "became_noncurrent_at")?,
        row.try_get("", "v_created")?,
    )?;
    let mut tags = Vec::new();
    if include_tags {
        for row in rows {
            if let Some(key) = row.try_get::<Option<String>>("", "tag_key")? {
                tags.push(ObjectTag::new(key, row.try_get::<String>("", "tag_value")?));
            }
        }
    }
    Ok(ObjectReadSnapshot {
        version,
        versioning_state,
        residency,
        tags,
    })
}

fn decode_residency(
    row: &QueryResult,
    version: &str,
    object: &object::Model,
) -> AppResult<ResolvedVersionResidency> {
    let owner: Option<String> = row.try_get("", "r_object")?;
    let owner = owner.ok_or_else(|| corrupt("content version has no residency"))?;
    if version.is_empty() || owner != object.id {
        return Err(corrupt("residency owner is not the exact content version"));
    }
    let cid: String = row.try_get("", "r_cid")?;
    if cid != object.cid {
        return Err(corrupt(
            "residency identity does not match immutable object metadata",
        ));
    }
    let tier = KuboTier::from_db_str(&row.try_get::<String>("", "primary_tier")?)?;
    let storage_class = StorageClass::from_db_str(&row.try_get::<String>("", "storage_class")?)?;
    let revision = row.try_get("", "revision")?;
    if !matches!(
        (tier, storage_class),
        (KuboTier::Hot, StorageClass::Standard) | (KuboTier::Cold, StorageClass::StandardIa)
    ) || revision <= 0
    {
        return Err(corrupt("invalid primary residency"));
    }
    let physical = physical_residency::Model::from_query_result(row, "p_")
        .map_err(|_| corrupt("primary physical residency is missing"))?;
    let physical = physical_snapshot(physical)?;
    Ok(ResolvedVersionResidency {
        identity: VersionResidencyIdentity::new(version, owner, cid),
        primary: physical.location.clone(),
        storage_class,
        revision,
        physical,
    })
}
