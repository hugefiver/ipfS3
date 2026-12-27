use std::collections::HashMap;

use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Expr, Query},
};

use crate::{
    error::AppResult,
    pinning::tags::ObjectTag,
    store::entities::{object, object_tag},
};

pub(crate) const BATCH_SIZE: usize = 250;

pub(crate) struct Match {
    pub key: String,
    pub tags: Vec<ObjectTag>,
}

pub(crate) async fn batch(
    db: &impl ConnectionTrait,
    bucket: &str,
    prefix: &str,
    after: &str,
    tag: &ObjectTag,
) -> AppResult<Vec<Match>> {
    let rows = object::Entity::find()
        .select_only()
        .columns([object::Column::Id, object::Column::Key])
        .filter(object::Column::Bucket.eq(bucket))
        .filter(super::key_prefix(db.get_database_backend(), prefix))
        .filter(object::Column::Key.gt(after))
        .filter(super::current_content())
        .filter(Expr::exists(
            Query::select()
                .column(object_tag::Column::ObjectId)
                .from(object_tag::Entity)
                .and_where(
                    Expr::col((object_tag::Entity, object_tag::Column::ObjectId))
                        .equals((object::Entity, object::Column::Id)),
                )
                .and_where(object_tag::Column::Key.eq(&tag.key))
                .and_where(object_tag::Column::Value.eq(&tag.value))
                .to_owned(),
        ))
        .order_by_asc(object::Column::Key)
        .limit(BATCH_SIZE as u64)
        .into_tuple::<(String, String)>()
        .all(db)
        .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let tags = object_tag::Entity::find()
        .filter(object_tag::Column::ObjectId.is_in(rows.iter().map(|(id, _)| id.as_str())))
        .all(db)
        .await?;
    let mut by_id = HashMap::<String, Vec<ObjectTag>>::new();
    for tag in tags {
        by_id
            .entry(tag.object_id)
            .or_default()
            .push(ObjectTag::new(tag.key, tag.value));
    }
    Ok(rows
        .into_iter()
        .map(|(id, key)| Match {
            key,
            tags: by_id
                .remove(&id)
                .expect("matching tag in the same read snapshot"),
        })
        .collect())
}
