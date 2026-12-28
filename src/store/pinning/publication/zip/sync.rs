use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::PublicationObject;
use crate::{
    error::{AppError, AppResult},
    iam::{Action, Context, Resource, Scope},
    pinning::{provider::canonical_cid, tags::ObjectTag},
    store::{
        entities::{object, object_tag},
        manifest::File,
    },
    zip::batch::{FinalZipManifest, ManifestFile},
};
use sea_orm::{ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, sea_query::Expr};

#[derive(PartialEq, Eq)]
pub(crate) enum Conflict {
    Fail,
    Skip,
    Overwrite,
}

pub(crate) struct Batch {
    pub files: BTreeMap<String, File>,
    pub conflict: Conflict,
}

#[derive(Default)]
pub(crate) struct Selection {
    pub writes: BTreeSet<String>,
    pub unchanged: Vec<String>,
    pub conflicts: Vec<String>,
}

impl Batch {
    pub(crate) fn new(prefix: &str, files: Vec<File>, conflict: Conflict) -> AppResult<Self> {
        let mut by_key = BTreeMap::new();
        for mut file in files {
            file.validate()?;
            file.normalize_http();
            if file
                .metadata
                .as_ref()
                .and_then(|m| m.as_object())
                .is_some_and(|m| m.is_empty())
            {
                file.metadata = None;
            }
            file.tags
                .get_or_insert_default()
                .sort_by(|a, b| a.key.cmp(&b.key));
            by_key.insert(format!("{prefix}{}", file.path), file);
        }
        Ok(Self {
            files: by_key,
            conflict,
        })
    }

    pub(crate) fn check_conflicts(&self, selection: &Selection) -> AppResult<()> {
        if self.conflict == Conflict::Fail && !selection.conflicts.is_empty() {
            return Err(AppError::StaleContentMutation);
        }
        Ok(())
    }

    pub(crate) async fn select(
        &self,
        db: &impl ConnectionTrait,
        bucket: &str,
        scope: &Scope<'_>,
    ) -> AppResult<Selection> {
        let mut selected = Selection::default();
        for (key, file) in &self.files {
            for action in [Action::PutObject, Action::DecompressZip] {
                if !scope.allows(&Context {
                    action,
                    resource: Resource::Object(key),
                    version: None,
                    request_tags: file.tags.as_deref(),
                    existing_tags: None,
                }) {
                    return Err(AppError::AccessDenied("sync destination denied".into()));
                }
            }
            selected.writes.insert(key.clone());
        }
        let keys = self.files.keys().collect::<Vec<_>>();
        for chunk in keys.chunks(400) {
            let rows = object::Entity::find()
                .filter(object::Column::Bucket.eq(bucket))
                .filter(object::Column::Key.is_in(chunk.iter().map(|key| key.as_str())))
                .filter(Condition::any().add(crate::store::object::legacy_current()).add(Expr::cust(
                    "EXISTS (SELECT 1 FROM object_versions v WHERE v.bucket=objects.bucket AND v.key=objects.key AND v.object_id=objects.id AND v.is_latest=TRUE AND v.kind='object')"
                )))
                .all(db).await?;
            if rows.is_empty() {
                continue;
            }
            let mut tags = HashMap::<String, Vec<ObjectTag>>::new();
            for tag in object_tag::Entity::find()
                .filter(object_tag::Column::ObjectId.is_in(rows.iter().map(|o| o.id.as_str())))
                .all(db)
                .await?
            {
                tags.entry(tag.object_id)
                    .or_default()
                    .push(ObjectTag::new(tag.key, tag.value));
            }
            for row in rows {
                let existing = tags.remove(&row.id).unwrap_or_default();
                for action in [Action::GetObject, Action::GetObjectTagging] {
                    if !scope.allows(&Context {
                        action,
                        resource: Resource::Object(&row.key),
                        version: None,
                        request_tags: None,
                        existing_tags: Some(&existing),
                    }) {
                        return Err(AppError::AccessDenied("sync comparison denied".into()));
                    }
                }
                let file = &self.files[&row.key];
                let cid = canonical_cid(&row.cid).unwrap_or(row.cid);
                let current = File::from_parts(
                    file.path.clone(),
                    cid,
                    row.size,
                    row.content_type,
                    row.metadata,
                    Some(existing),
                );
                if !row.encrypted && current == *file {
                    selected.writes.remove(&row.key);
                    selected.unchanged.push(file.path.clone());
                } else {
                    selected.conflicts.push(file.path.clone());
                    if self.conflict != Conflict::Overwrite {
                        selected.writes.remove(&row.key);
                    }
                }
            }
        }
        selected.unchanged.sort_unstable();
        selected.conflicts.sort_unstable();
        Ok(selected)
    }

    pub(crate) fn outputs(
        &self,
        bucket: &str,
        selection: &Selection,
    ) -> (Vec<PublicationObject>, FinalZipManifest) {
        let mut objects = Vec::with_capacity(selection.writes.len());
        let mut manifest = FinalZipManifest::default();
        for key in &selection.writes {
            let file = &self.files[key];
            objects.push(PublicationObject::from_put(
                uuid::Uuid::new_v4().to_string(),
                bucket,
                key,
                file.cid.clone(),
                file.size,
                file.content_type.clone(),
                file.stored_metadata(),
                false,
                None,
                None,
                chrono::Utc::now(),
            ));
            manifest.successful.push(ManifestFile {
                relative_path: file.path.clone(),
                object_key: key.clone(),
                cid: file.cid.clone(),
                size: file.size,
            });
        }
        (objects, manifest)
    }
}
