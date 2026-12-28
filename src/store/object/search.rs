use std::collections::HashMap;

use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QuerySelect, Statement,
};

use crate::{
    error::AppResult,
    pinning::{provider::canonical_cid, tags::ObjectTag},
    store::entities::{object, object_tag, object_version},
};

pub(crate) const BATCH_SIZE: usize = 250;

#[derive(sea_orm::DerivePartialModel)]
#[sea_orm(entity = "object::Entity", from_query_result)]
pub(crate) struct Row {
    pub id: String,
    pub key: String,
    pub cid: String,
    pub size: i64,
    pub content_type: Option<String>,
    pub created_at: DateTime<Utc>,
}

pub(crate) async fn batch(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    after: &str,
) -> AppResult<Vec<Row>> {
    Ok(super::listing_query(
        db.get_database_backend(),
        bucket,
        Some(prefix),
        Some(after),
        BATCH_SIZE as u64,
    )
    .select_only()
    .into_partial_model::<Row>()
    .all(db)
    .await?)
}

pub(crate) async fn tags(
    db: &impl ConnectionTrait,
    rows: &[Row],
) -> AppResult<HashMap<String, Vec<ObjectTag>>> {
    let mut tags = HashMap::<String, Vec<ObjectTag>>::new();
    let records = object_tag::Entity::find()
        .filter(object_tag::Column::ObjectId.is_in(rows.iter().map(|r| r.id.as_str())))
        .all(db)
        .await?;
    for tag in records {
        tags.entry(tag.object_id)
            .or_default()
            .push(ObjectTag::new(tag.key, tag.value));
    }
    Ok(tags)
}

#[derive(Default, serde::Serialize)]
pub(crate) struct Usage {
    current_objects: i64,
    current_bytes: i64,
    historical_objects: i64,
    historical_bytes: i64,
    delete_markers: u64,
    distinct_root_cids: usize,
    repeated_root_groups: usize,
    excess_references: i64,
}

pub(crate) async fn usage(db: &impl ConnectionTrait, bucket: &str) -> AppResult<Usage> {
    let mut usage = Usage {
        delete_markers: object_version::Entity::find()
            .filter(object_version::Column::Bucket.eq(bucket))
            .filter(object_version::Column::Kind.eq("delete_marker"))
            .count(db)
            .await?,
        ..Usage::default()
    };
    // Retired legacy rows are not retained versions. Include only the current
    // projection for keys that predate the version index.
    let groups = db
        .query_all(Statement::from_sql_and_values(
            db.get_database_backend(),
            "WITH content AS (
            SELECT o.cid, o.size, v.is_latest FROM object_versions v
            JOIN objects o ON o.id = v.object_id
            WHERE v.bucket = $1 AND v.kind = 'object'
            UNION ALL
            SELECT o.cid, o.size, o.is_latest FROM objects o
            WHERE o.bucket = $1 AND o.is_latest = TRUE AND NOT EXISTS (
                SELECT 1 FROM object_versions v WHERE v.bucket = o.bucket AND v.key = o.key
            )
        ) SELECT cid, is_latest, COUNT(*) AS n, CAST(SUM(size) AS BIGINT) AS bytes
          FROM content GROUP BY cid, is_latest",
            [bucket.into()],
        ))
        .await?;
    let mut roots = HashMap::<String, i64>::new();
    for group in groups {
        let count: i64 = group.try_get("", "n")?;
        let bytes: i64 = group.try_get("", "bytes")?;
        if group.try_get("", "is_latest")? {
            usage.current_objects += count;
            usage.current_bytes += bytes;
        } else {
            usage.historical_objects += count;
            usage.historical_bytes += bytes;
        }
        let cid: String = group.try_get("", "cid")?;
        *roots.entry(canonical_cid(&cid).unwrap_or(cid)).or_default() += count;
    }
    usage.distinct_root_cids = roots.len();
    usage.repeated_root_groups = roots.values().filter(|&&n| n > 1).count();
    usage.excess_references = usage.current_objects + usage.historical_objects - roots.len() as i64;
    Ok(usage)
}
