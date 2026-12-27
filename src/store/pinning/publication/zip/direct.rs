use std::collections::BTreeSet;

use crate::store::import::ownership;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseTransaction, IsolationLevel, TransactionTrait,
};

use super::{PinTargetSpec, PublicationObject, objects};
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
        object_version::PublicationResult,
        pinning::{resources, tags},
        zip::publication_lease::PublicationLease,
    },
    zip::batch::FinalZipManifest,
};

pub(crate) mod reuse;

pub(crate) struct Destination<'a> {
    pub user: &'a str,
    pub bucket: &'a str,
    pub key: &'a str,
    pub zip_prefix: Option<&'a str>,
    pub network_incarnation: Option<&'a str>,
    pub tags: &'a [ObjectTag],
}

impl Destination<'_> {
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
            (Some(_), Some(key)) if key == self.key => {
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
                    && (self.network_incarnation.is_none()
                        || allows(Action::ReuseNetworkCid, Resource::Object(self.key)))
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
}

pub(crate) async fn publish(
    state: &AppState,
    dest: &Destination<'_>,
    objects: &[PublicationObject],
    manifest: &FinalZipManifest,
    hits: &reuse::Reusable,
) -> AppResult<Published> {
    if state.pinning.effective_config().primary_pin_mode != crate::config::PrimaryPinMode::Async {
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
    if let Some(expected) = dest.network_incarnation
        && incarnation.as_deref() != Some(expected)
    {
        return Err(AppError::StaleContentMutation);
    }
    dest.authorize(&scope, None)?;
    for object in files {
        dest.authorize(&scope, Some(&object.key))?;
    }
    hits.reauthorize(tx, dest.bucket, &scope).await?;
    let mut ordered: Vec<_> = files.iter().collect();
    ordered.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    let now = crate::store::database_clock::database_now(tx).await?;
    let keys = ordered
        .iter()
        .map(|o| o.key.clone())
        .collect::<BTreeSet<_>>();
    let guards = if dest.zip_prefix.is_some() {
        let ids = ordered
            .iter()
            .map(|o| (o.key.clone(), o.id.clone()))
            .collect();
        ownership::admit_zip_outputs_without_source_in_transaction(
            tx,
            dest.bucket,
            dest.key,
            &keys,
            &ids,
            now,
        )
        .await?
    } else {
        vec![
            ownership::admit_content_mutation_in_transaction(
                tx,
                dest.bucket,
                dest.key,
                None,
                crate::import::SupersedeReason::PutObject,
                now,
            )
            .await?,
        ]
    };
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
    for (bound, guard) in rows.outputs.into_iter().zip(&guards) {
        let origin = DecisionOrigin::new(dest.user, &guard.mutation_id);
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
                    tags: dest.tags,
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
    if !dest.tags.is_empty() {
        tags::replace_object_tags(tx, &files[0].id, dest.tags).await?;
    }
    resources::attach_many(tx, &leases, state.pinning.provider_limits(), now).await?;
    if state.pinning.effective_config().primary_pin_mode == crate::config::PrimaryPinMode::Async {
        let roots: Vec<_> = files.iter().map(|file| file.cid.as_str()).collect();
        crate::store::primary_pins::enqueue(tx, &roots).await?;
    }
    if dest.zip_prefix.is_some() {
        let keys: Vec<_> = keys.into_iter().collect();
        ownership::complete_zip_output_guards_in_transaction(
            tx,
            dest.bucket,
            dest.key,
            &keys,
            &guards,
            now,
        )
        .await?;
    } else {
        ownership::complete_standard_mutation_in_transaction(tx, &guards[0], now).await?;
    }
    Ok((
        Published {
            versions: rows.results,
            warning,
        },
        !leases.is_empty(),
    ))
}
