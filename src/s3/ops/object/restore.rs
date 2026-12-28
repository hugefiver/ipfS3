use super::*;
use crate::store::{manifest::File, pinning::publication};
use http_body_util::BodyExt;
use s3s::{Body, s3_error};
use serde::{Deserialize, Serialize};

#[derive(Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Conflict {
    #[default]
    Fail,
    Skip,
    Overwrite,
}

pub(crate) enum Source {
    Snapshot { preview: bool },
    Import { offline: bool },
}

pub(crate) async fn parse<T: serde::de::DeserializeOwned>(body: &mut Body) -> S3Result<T> {
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|_| s3_error!(IncompleteBody))?.into_data() {
            if bytes.len() + data.len() > 16 * 1024 {
                return Err(s3_error!(EntityTooLarge));
            }
            bytes.extend_from_slice(&data);
        }
    }
    serde_json::from_slice(&bytes).map_err(|_| s3_error!(InvalidArgument))
}

#[derive(Serialize)]
pub(crate) struct Outcome {
    path: String,
    destination_key: String,
    cid: String,
    status: &'static str,
    destination_version_id: Option<String>,
    error: Option<String>,
}

pub(crate) struct Destination<'a> {
    pub(crate) bucket: String,
    scope: Scope<'a>,
    incarnation: String,
    principal: String,
    target: String,
    single: bool,
}

impl<'a> Destination<'a> {
    pub(crate) async fn new(
        state: &'a AppState,
        req: &S3Request<Body>,
        bucket: &str,
        prefix: Option<&str>,
        key: Option<&str>,
    ) -> S3Result<Self> {
        crate::s3::ops::storage_class::require_standard_write_headers(&req.headers)?;
        if req
            .headers
            .keys()
            .any(|name| name.as_str().starts_with("x-amz-server-side-encryption"))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let target = match (prefix, key) {
            (Some(p), None) if p.is_empty() || p.ends_with('/') => p,
            (None, Some(k)) if !k.is_empty() => k,
            _ => return Err(s3_error!(InvalidArgument)),
        };
        if target.len() > 1024 || target.contains('\0') {
            return Err(s3_error!(InvalidArgument));
        }
        let principal = principal_id(state, req)?;
        let (scope, incarnation) =
            access::put_bucket_scope(state, state.store.db(), Some(&principal), bucket).await?;
        Ok(Self {
            bucket: bucket.to_owned(),
            scope,
            principal,
            incarnation: incarnation.ok_or_else(|| s3_error!(NoSuchBucket))?,
            target: target.to_owned(),
            single: key.is_some(),
        })
    }

    pub(crate) fn authorize_import(&self) -> S3Result<()> {
        if self.single {
            self.authorize_key(Action::ImportObject, &self.target, &[])
        } else {
            access::authorize_scope(
                &self.scope,
                Action::ImportObject,
                Resource::Prefix(&self.target),
            )
        }
    }

    fn authorize_key(&self, action: Action, key: &str, tags: &[ObjectTag]) -> S3Result<()> {
        for action in [action, Action::PutObject] {
            check_object_policy(
                &self.scope,
                &object_access_context(action, key, None),
                Some(tags),
                None,
            )?;
        }
        Ok(())
    }

    pub(crate) async fn run(
        &self,
        state: &Arc<AppState>,
        files: Vec<File>,
        source: Source,
        conflict: Conflict,
    ) -> S3Result<Vec<Outcome>> {
        if self.single && files.len() != 1 {
            return Err(s3_error!(InvalidArgument));
        }
        let mut outputs = Vec::with_capacity(files.len());
        for file in &files {
            let key = if self.single {
                self.target.clone()
            } else {
                format!("{}{}", self.target, file.path)
            };
            if key.len() > 1024 {
                return Err(s3_error!(
                    InvalidArgument,
                    "destination key exceeds 1024 bytes"
                ));
            }
            if matches!(source, Source::Import { .. }) {
                if self.single != file.path.is_empty() {
                    return Err(s3_error!(InvalidArgument));
                }
                if !self.single {
                    self.authorize_key(Action::ImportObject, &key, &[])?;
                }
            }
            outputs.push(key);
        }
        let mut results = Vec::with_capacity(files.len());
        for (file, key) in files.into_iter().zip(outputs) {
            let (status, destination_version_id, error) =
                match self.write(state, &file, &key, &source, &conflict).await {
                    Ok((status, id)) => (status, id, None),
                    Err(error) => ("error", None, Some(error.code().as_str().to_owned())),
                };
            results.push(Outcome {
                path: file.path,
                destination_key: key,
                cid: file.cid,
                status,
                destination_version_id,
                error,
            });
        }
        Ok(results)
    }

    async fn write(
        &self,
        state: &Arc<AppState>,
        file: &File,
        key: &str,
        source: &Source,
        conflict: &Conflict,
    ) -> S3Result<(&'static str, Option<String>)> {
        let tags = file.tags.as_deref().unwrap_or_default();
        if matches!(source, Source::Snapshot { .. }) {
            self.authorize_key(Action::CopyObject, key, tags)?;
        }
        let id = uuid::Uuid::new_v4().to_string();
        let (policy, decision) =
            capture_publication_decision(state, &self.bucket, key, tags, &self.principal, &id)?;
        let overwrite = *conflict == Conflict::Overwrite;
        let collision = if *conflict == Conflict::Skip {
            "skipped"
        } else {
            "conflict"
        };
        let db = state.store.db();
        if !overwrite {
            match crate::store::object::get_latest(db, &self.bucket, key).await {
                Ok(_) => return Ok((collision, None)),
                Err(AppError::NoSuchKey(_)) => (),
                Err(error) => return Err(error.into()),
            }
        }
        match source {
            Source::Snapshot { preview: true } => return Ok(("ready", None)),
            Source::Import { offline: false } => {
                crate::kubo::pin::pin_primary_root(&state.kubo, &file.cid).await?
            }
            _ => crate::kubo::pin::pin_local_root(&state.kubo, &file.cid).await?,
        }
        let notify = !policy.leases.is_empty();
        let request = PublicationRequest {
            object: PublicationObject::from_put(
                id,
                &self.bucket,
                key,
                file.cid.clone(),
                file.size,
                file.content_type.clone(),
                file.stored_metadata(),
                false,
                None,
                None,
                chrono::Utc::now(),
            ),
            tags: policy.tags.clone(),
            policy,
            object_target: PinTargetSpec {
                cid: file.cid.clone(),
                logical_size: file.size,
            },
        };
        let published = match publication::batch::publish(
            db,
            request,
            None,
            decided_publish(state, &decision),
            &self.incarnation,
            overwrite,
        )
        .await
        {
            Ok(result) => result,
            Err(AppError::InvalidArgument(code))
                if code == crate::error::WRITE_PRECONDITION_FAILED =>
            {
                return Ok((collision, None));
            }
            Err(error) => return Err(error.into()),
        };
        if notify {
            state.pinning.notify_pin_work();
        }
        let status = match source {
            Source::Snapshot { .. } => "restored",
            Source::Import { .. } => "imported",
        };
        Ok((status, published.version_id))
    }
}
