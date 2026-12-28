use std::collections::BTreeSet;

use crate::store::import::ownership;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseTransaction, IsolationLevel, TransactionTrait,
};

use super::{PinTargetSpec, PublicationObject, objects, sync};
use crate::{
    access,
    error::{AppError, AppResult},
    iam::{Action, Context, Resource, Scope},
    pinning::{
        decision::{DecisionEffect, DecisionOrigin, ExtensionDecision, WarningCode},
        policy::{PublicationContext, PublicationPolicy},
        tags::{ObjectTag, PinControl},
    },
    state::AppState,
    store::{
        object_version::PublicationResult, pinning::resources,
        zip::publication_lease::PublicationLease,
    },
    zip::batch::FinalZipManifest,
};

pub(crate) mod reuse;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReuseSource<'a> {
    Bucket(&'a str),
    Local,
    Network,
}

pub(crate) struct Destination<'a> {
    pub user: &'a str,
    pub bucket: &'a str,
    pub key: &'a str,
    pub zip_prefix: Option<&'a str>,
    pub cross_bucket_zip: bool,
    pub incarnation: &'a str,
    pub reuse_source: ReuseSource<'a>,
    pub tags: &'a [ObjectTag],
    pub sync: Option<&'a sync::Batch>,
}

impl Destination<'_> {
    fn tags_for(&self, key: &str) -> &[ObjectTag] {
        match self.sync {
            Some(batch) => batch.files[key].tags.as_deref().unwrap_or_default(),
            None => self.tags,
        }
    }

    pub(crate) fn authorize(&self, scope: &Scope<'_>, output: Option<&str>) -> AppResult<()> {
        let allows = |action, resource| {
            scope.allows(&Context {
                action,
                resource,
                version: None,
                request_tags: Some(self.tags),
                existing_tags: None,
            })
        };
        let allowed = match (self.zip_prefix, output) {
            (Some(_), Some(key)) if !self.cross_bucket_zip && key == self.key => {
                return Err(AppError::InvalidArgument(
                    "ZIP output collides with the source key".into(),
                ));
            }
            (Some(_), Some(key)) => {
                allows(Action::DecompressZip, Resource::Object(key))
                    && allows(Action::PutObject, Resource::Object(key))
            }
            (Some(prefix), None) => allows(Action::DecompressZip, Resource::Prefix(prefix)),
            (None, _) => {
                allows(Action::PutObject, Resource::Object(self.key))
                    && match self.reuse_source {
                        ReuseSource::Bucket(_) => true,
                        ReuseSource::Local => {
                            allows(Action::ImportObject, Resource::Object(self.key))
                        }
                        ReuseSource::Network => {
                            allows(Action::ReuseNetworkCid, Resource::Object(self.key))
                        }
                    }
            }
        };
        if allowed {
            Ok(())
        } else {
            Err(AppError::AccessDenied("access denied".into()))
        }
    }
}

pub(crate) struct Published {
    pub versions: Vec<(String, PublicationResult)>,
    pub warning: Option<WarningCode>,
    pub unchanged: Vec<String>,
    pub skipped: Vec<String>,
}

pub(crate) async fn publish(
    state: &AppState,
    dest: &Destination<'_>,
    objects: &[PublicationObject],
    manifest: &FinalZipManifest,
    hits: &reuse::Reusable,
) -> AppResult<Published> {
    if dest.reuse_source == ReuseSource::Local {
        crate::kubo::pin::pin_local_root(&state.kubo, &objects[0].cid).await?;
    } else if state.pinning.effective_config().primary_pin_mode
        != crate::config::PrimaryPinMode::Async
    {
        let roots = objects
            .iter()
            .map(|object| object.cid.as_str())
            .collect::<BTreeSet<_>>();
        let mut pins = Vec::with_capacity(8);
        for cid in roots {
            pins.push(crate::kubo::pin::pin_add(&state.kubo, cid));
            if pins.len() == 8 {
                futures_util::future::try_join_all(pins.drain(..)).await?;
            }
        }
        futures_util::future::try_join_all(pins).await?;
    }
    let db = state.store.db();
    for retry in 0..=super::super::MAX_TRANSACTION_RETRIES {
        // Source ACL, existing tags and current residency must describe a single database snapshot.
        let tx = if db.get_database_backend() == DatabaseBackend::Postgres {
            db.begin_with_config(Some(IsolationLevel::RepeatableRead), None)
                .await?
        } else {
            db.begin().await?
        };
        match write(&tx, state, dest, objects, manifest, hits).await {
            Ok((result, pin_work)) => {
                tx.commit().await?;
                if pin_work {
                    state.pinning.notify_pin_work();
                }
                return Ok(result);
            }
            Err(error) => {
                tx.rollback().await?;
                if retry == super::super::MAX_TRANSACTION_RETRIES
                    || !super::super::is_retryable_transaction_conflict(&error)
                {
                    return Err(error);
                }
                super::super::publication_retry_delay(retry).await;
            }
        }
    }
    unreachable!()
}

async fn write(
    tx: &DatabaseTransaction,
    state: &AppState,
    dest: &Destination<'_>,
    files: &[PublicationObject],
    manifest: &FinalZipManifest,
    hits: &reuse::Reusable,
) -> AppResult<(Published, bool)> {
    crate::store::import::ownership::lock_bucket_for_ownership(tx, dest.bucket).await?;
    let (scope, incarnation) =
        access::put_bucket_scope(state, tx, Some(dest.user), dest.bucket).await?;
    if incarnation.as_deref() != Some(dest.incarnation) {
        return Err(AppError::StaleContentMutation);
    }
    let mut ordered: Vec<_> = files.iter().collect();
    let (unchanged, skipped) = if let Some(batch) = dest.sync {
        let selection = batch.select(tx, dest.bucket, &scope).await?;
        batch.check_conflicts(&selection)?;
        ordered.retain(|o| selection.writes.contains(&o.key));
        // A previously unchanged or skipped key now needs content we did not prepare.
        if ordered.len() != selection.writes.len() {
            return Err(AppError::StaleContentMutation);
        }
        let skipped = if batch.conflict == sync::Conflict::Skip {
            selection.conflicts
        } else {
            Vec::new()
        };
        (selection.unchanged, skipped)
    } else {
        dest.authorize(&scope, None)?;
        for object in files {
            dest.authorize(&scope, Some(&object.key))?;
        }
        (Vec::new(), Vec::new())
    };
    if ordered.is_empty() && dest.sync.is_some() {
        return Ok((
            Published {
                versions: Vec::new(),
                unchanged,
                skipped,
                warning: None,
            },
            false,
        ));
    }
    if let ReuseSource::Bucket(bucket) = dest.reuse_source {
        let source_scope = if bucket == dest.bucket {
            scope
        } else {
            access::bucket_scope(state, tx, Some(dest.user), bucket).await?
        };
        hits.reauthorize(tx, bucket, &source_scope).await?;
    }
    ordered.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    let now = crate::store::database_clock::database_now(tx).await?;
    let keys = ordered
        .iter()
        .map(|o| o.key.clone())
        .collect::<BTreeSet<_>>();
    let source = (dest.zip_prefix.is_some() && !dest.cross_bucket_zip && dest.sync.is_none())
        .then_some(dest.key);
    ownership::admit_zip_outputs_in_transaction(tx, dest.bucket, source, &keys, now).await?;
    let versioning = crate::store::bucket::lock_versioning_state(tx, dest.bucket).await?;
    let mut maintenance = PublicationLease::start(tx, None, "").await?;
    let rows = objects::write_set(
        tx,
        dest.bucket,
        ordered,
        manifest,
        versioning,
        now,
        &mut maintenance,
    )
    .await?;
    let mut decisions = Vec::with_capacity(files.len());
    let mut leases = Vec::new();
    let mut warning = None;
    for bound in rows.outputs {
        let origin = DecisionOrigin::new(dest.user, &bound.object_id);
        let (policy, decision) = if dest.zip_prefix.is_some() {
            let lease = if state
                .pinning
                .decompress_zip_config()
                .auto_pin_outputs
                .unwrap_or(false)
            {
                state
                    .pinning
                    .zip_output_rules()
                    .direct_output_intent(dest.bucket, &bound.key)
                    .map_err(|e| AppError::InvalidPinningRequest(e.to_string()))?
            } else {
                None
            };
            let policy = PublicationPolicy {
                tags: Vec::new(),
                leases: lease.into_iter().collect(),
            };
            let decision = ExtensionDecision::capture(
                origin,
                DecisionEffect::NoIntent,
                None,
                PinControl::Absent,
                &policy,
            )
            .map_err(super::invalid_publication)?;
            (policy, decision)
        } else {
            state.pinning.policy().evaluate_publication_decision(
                PublicationContext {
                    bucket: dest.bucket,
                    key: &bound.key,
                    tags: dest.tags_for(&bound.key),
                    is_decompress_zip: false,
                },
                origin,
            )?
        };
        warning = warning.or(decision.warning);
        for intent in policy.leases {
            leases.push((
                bound.object_id.clone(),
                PinTargetSpec {
                    cid: bound.cid.clone(),
                    logical_size: bound.logical_size,
                },
                intent,
            ));
        }
        decisions.push((bound, decision));
    }
    objects::finish_set(
        tx,
        &rows.fresh,
        decisions.into_iter(),
        now,
        &mut maintenance,
    )
    .await?;
    let tags = rows
        .results
        .iter()
        .flat_map(|(key, result)| {
            dest.tags_for(key)
                .iter()
                .map(move |tag| (&result.object_id, tag))
        })
        .collect::<Vec<_>>();
    for chunk in tags.chunks(300) {
        use crate::store::entities::object_tag;
        use sea_orm::{EntityTrait, Set};
        object_tag::Entity::insert_many(chunk.iter().map(|&(id, tag)| object_tag::ActiveModel {
            object_id: Set(id.clone()),
            key: Set(tag.key.clone()),
            value: Set(tag.value.clone()),
        }))
        .exec_without_returning(tx)
        .await?;
    }
    resources::attach_many(tx, &leases, state.pinning.provider_limits(), now).await?;
    if dest.reuse_source != ReuseSource::Local
        && state.pinning.effective_config().primary_pin_mode == crate::config::PrimaryPinMode::Async
    {
        let roots: Vec<_> = files
            .iter()
            .filter(|file| keys.contains(&file.key))
            .map(|file| file.cid.as_str())
            .collect();
        crate::store::primary_pins::enqueue(tx, &roots).await?;
    }
    Ok((
        Published {
            versions: rows.results,
            warning,
            unchanged,
            skipped,
        },
        !leases.is_empty(),
    ))
}
