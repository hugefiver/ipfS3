use sea_orm::{ConnectionTrait, FromQueryResult, Statement, Value};

use super::{
    BucketVersioningState, ObjectReadSnapshot, PublicVersionId, ResolvedVersion, VersionKind,
    VersionSelector, invalid_version_index, no_such_key, no_such_version,
};
use crate::{
    error::{AppError, AppResult},
    pinning::tags::ObjectTag,
    store::{
        entities::object,
        residency::{RESIDENCY_COLUMNS, RESIDENCY_JOINS, decode_residency},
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
        {RESIDENCY_COLUMNS} {tag_columns}
        FROM (SELECT name, versioning_status FROM buckets WHERE name = $1) b
        LEFT JOIN object_versions v ON v.bucket = b.name AND v.key = $2 AND {selection}
        LEFT JOIN objects o ON o.id = v.object_id
        {RESIDENCY_JOINS}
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
            if object.bucket != bucket || object.key != key {
                return Err(invalid_version_index());
            }
            let residency = decode_residency(row, &id, &object)?;
            (VersionKind::Object, Some(object), Some(residency))
        }
        ("delete_marker", None) => (VersionKind::DeleteMarker, None, None),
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
