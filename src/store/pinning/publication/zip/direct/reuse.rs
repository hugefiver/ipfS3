use std::collections::{BTreeMap, BTreeSet};

use futures_util::{StreamExt, TryStreamExt};
use sea_orm::{
    AccessMode, ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, IsolationLevel,
    QueryFilter, Statement, TransactionTrait, Value,
};

use crate::{
    error::{AppError, AppResult},
    iam::{Action, Context, Decision, Resource, Scope},
    pinning::tags::ObjectTag,
    state::AppState,
    store::entities::object_tag,
};

#[derive(PartialEq, Eq)]
struct Source {
    spelling: String,
    size: i64,
    node: Option<String>,
}

#[derive(Default)]
pub(crate) struct Reusable {
    sources: BTreeMap<String, Source>,
    local_node: String,
}

impl Reusable {
    pub(crate) fn size(&self, cid: &str) -> Option<i64> {
        self.sources.get(cid).map(|source| source.size)
    }

    pub(super) async fn reauthorize(
        &self,
        db: &impl ConnectionTrait,
        bucket: &str,
        scope: &Scope<'_>,
    ) -> AppResult<()> {
        let current = authorized(
            db,
            bucket,
            scope,
            self.sources.keys().map(String::as_str).collect(),
        )
        .await?;
        if self.sources.iter().any(|(cid, selected)| {
            !current.get(cid).is_some_and(|sources| {
                sources.iter().any(|source| {
                    // Backfill may verify a pending root on the probed node while we pin it.
                    source == selected
                        || (selected.node.is_none()
                            && source.node.as_ref() == Some(&self.local_node)
                            && source.spelling == selected.spelling
                            && source.size == selected.size)
                })
            })
        }) {
            return Err(miss());
        }
        Ok(())
    }
}

pub(crate) fn miss() -> AppError {
    AppError::NoSuchKey("reusable content unavailable".into())
}

pub(crate) async fn probe(
    state: &AppState,
    bucket: &str,
    user: &str,
    cids: BTreeSet<&str>,
) -> AppResult<Reusable> {
    if cids.is_empty() {
        return Ok(Reusable::default());
    }
    let db = state.store.db();
    let tx = if db.get_database_backend() == DatabaseBackend::Postgres {
        db.begin_with_config(
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
        .await?
    } else {
        db.begin().await?
    };
    let scope = crate::access::bucket_scope(state, &tx, Some(user), bucket).await?;
    let sources = authorized(&tx, bucket, &scope, cids).await?;
    tx.commit().await?;
    if sources.is_empty() {
        return Ok(Reusable::default());
    }
    let local_node = state.kubo.local_node_identity().await?;
    let node = &local_node;
    let hits = futures_util::stream::iter(sources)
        .map(|(cid, mut candidates)| async move {
            candidates.retain(|source| source.node.as_ref().is_none_or(|id| id == node));
            if candidates.is_empty() {
                return Ok::<_, AppError>(None);
            }
            let size = state.kubo.local_reuse_file_size(&cid).await?;
            Ok(candidates
                .into_iter()
                .find(|source| Some(source.size) == size)
                .map(|source| (cid, source)))
        })
        .buffer_unordered(8)
        .try_filter_map(|entry| async { Ok(entry) })
        .try_collect()
        .await?;
    Ok(Reusable {
        sources: hits,
        local_node,
    })
}

async fn authorized(
    db: &impl ConnectionTrait,
    bucket: &str,
    scope: &Scope<'_>,
    cids: BTreeSet<&str>,
) -> AppResult<BTreeMap<String, Vec<Source>>> {
    let requested = cids.into_iter().collect::<Vec<_>>();
    let mut hits = BTreeMap::<String, Vec<Source>>::new();
    for chunk in requested.chunks(400) {
        // Legacy imports may retain a CIDv0 spelling in all residency and object rows.
        let mut aliases = BTreeMap::new();
        for &canonical in chunk {
            aliases.insert(canonical.to_owned(), canonical);
            let cid = cid::Cid::try_from(canonical)
                .map_err(|_| AppError::InvalidArgument("invalid file CID".into()))?;
            if cid.codec() == 0x70
                && let Ok(v0) = cid::Cid::new_v0(*cid.hash())
            {
                aliases.insert(v0.to_string(), canonical);
            }
        }
        let slots = (3..=aliases.len() + 2)
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT o.id, o.key, o.cid, o.size, COALESCE(p.verification_state,'pending') AS verification_state, p.node_identity
            FROM objects o JOIN object_versions v ON v.object_id = o.id AND v.bucket = o.bucket AND v.key = o.key AND v.is_latest = TRUE AND v.kind = 'object' AND v.storage_tier = 'hot'
            LEFT JOIN physical_residencies p ON p.tier = 'hot' AND p.cid = o.cid
            WHERE o.id > $1 AND o.bucket = $2 AND o.cid IN ({slots}) AND o.encrypted = FALSE AND (p.cid IS NULL OR p.verification_state IN ('pending', 'verified'))
            ORDER BY o.id LIMIT 256");
        let mut cursor = String::new();
        let mut found_spellings = 0;
        loop {
            let values = [Value::from(cursor.as_str()), Value::from(bucket)]
                .into_iter()
                .chain(aliases.keys().map(|cid| Value::from(cid.as_str())));
            let rows = db
                .query_all(Statement::from_sql_and_values(
                    db.get_database_backend(),
                    &sql,
                    values,
                ))
                .await?;
            let count = rows.len();
            let mut page_tags = None;
            for row in &rows {
                cursor = row.try_get("", "id")?;
                let spelling: String = row.try_get("", "cid")?;
                let cid = aliases[&spelling];
                if hits
                    .get(cid)
                    .is_some_and(|sources| sources.iter().any(|s| s.spelling == spelling))
                {
                    continue;
                }
                let key: String = row.try_get("", "key")?;
                let context = Context {
                    action: Action::GetObject,
                    resource: Resource::Object(&key),
                    version: None,
                    request_tags: None,
                    existing_tags: None,
                };
                let allowed = match scope.decision(&context) {
                    Decision::Allow => true,
                    Decision::Deny => false,
                    Decision::NeedsExistingTags => {
                        let by_id = match &page_tags {
                            Some(tags) => tags,
                            None => page_tags.insert(source_page_tags(db, &rows).await?),
                        };
                        scope.allows(&Context {
                            existing_tags: Some(by_id.get(&cursor).map_or(&[], Vec::as_slice)),
                            ..context
                        })
                    }
                };
                if allowed {
                    let verified: String = row.try_get("", "verification_state")?;
                    let node = if verified == "verified" {
                        Some(row.try_get("", "node_identity")?)
                    } else {
                        None
                    };
                    hits.entry(cid.to_owned()).or_default().push(Source {
                        spelling,
                        size: row.try_get("", "size")?,
                        node,
                    });
                    found_spellings += 1;
                }
            }
            if count < 256 || found_spellings == aliases.len() {
                break;
            }
        }
    }
    Ok(hits)
}

async fn source_page_tags(
    db: &impl ConnectionTrait,
    page: &[sea_orm::QueryResult],
) -> AppResult<BTreeMap<String, Vec<ObjectTag>>> {
    let ids = page
        .iter()
        .map(|r| r.try_get::<String>("", "id"))
        .collect::<Result<Vec<_>, _>>()?;
    let mut grouped = BTreeMap::<_, Vec<_>>::new();
    for tag in object_tag::Entity::find()
        .filter(object_tag::Column::ObjectId.is_in(ids))
        .all(db)
        .await?
    {
        grouped
            .entry(tag.object_id)
            .or_default()
            .push(ObjectTag::new(tag.key, tag.value));
    }
    Ok(grouped)
}
