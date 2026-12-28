use std::{
    collections::{BTreeSet, HashSet},
    io,
    sync::Arc,
};

use futures_util::TryStreamExt;
use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use serde_json::json;
use tokio_util::io::StreamReader;

use super::{Destination, ReuseSource, direct, manifest, reuse};
use crate::{
    access,
    error::AppError,
    s3::{ops::object, query, route::signed_bucket},
    state::AppState,
    store::{
        manifest::File,
        pinning::publication::zip::sync::{Batch, Conflict},
    },
};

pub(crate) async fn call(
    state: &Arc<AppState>,
    req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    if req.method != Method::PUT {
        return Err(s3_error!(MethodNotAllowed));
    }
    let bucket = signed_bucket(&req)?;
    let user = object::principal_id(state, &req)?;
    super::check_headers(&req)?;
    if req.headers.contains_key("x-amz-tagging") {
        return Err(s3_error!(InvalidRequest, "use per-file tags"));
    }
    let invalid = || s3_error!(InvalidArgument, "invalid sync controls");
    let (mut commit, mut prefix, mut conflict) = (None, None, None);
    for (name, value) in query::authenticated_business_query_pairs(&req.uri)? {
        match name.as_str() {
            "ipfs3-sync" if commit.is_none() => {
                commit = Some(match value.as_str() {
                    "commit" => true,
                    "preflight" => false,
                    _ => return Err(invalid()),
                })
            }
            "prefix"
                if prefix.is_none()
                    && !value.contains("//")
                    && !value.chars().any(char::is_control) =>
            {
                prefix = Some(crate::zip::sanitize::normalize_target_prefix(&value)?);
            }
            "conflict" if conflict.is_none() => {
                conflict = Some(match value.as_str() {
                    "fail" => Conflict::Fail,
                    "skip" => Conflict::Skip,
                    "overwrite" => Conflict::Overwrite,
                    _ => return Err(invalid()),
                })
            }
            _ => return Err(invalid()),
        }
    }
    let commit = commit.ok_or_else(invalid)?;
    let prefix = prefix.unwrap_or_default();
    let mut reader = StreamReader::new(req.input.map_err(io::Error::other));
    let mut manifest = manifest::read_json::<File>(&mut reader, commit).await?;
    manifest::validate_files(
        manifest
            .files
            .iter_mut()
            .map(|f| (f.path.as_str(), &mut f.cid, f.size)),
        &prefix,
        state.pinning.zip_extraction_limits(),
    )?;
    let batch = Batch::new(&prefix, manifest.files, conflict.unwrap_or(Conflict::Fail))?;
    let tx = crate::s3::ops::storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, incarnation) = access::put_bucket_scope(state, &tx, Some(&user), &bucket).await?;
    let incarnation = incarnation.ok_or_else(|| AppError::NoSuchBucket(bucket.clone()))?;
    let selection = batch.select(&tx, &bucket, &scope).await?;
    tx.commit().await.map_err(AppError::from)?;
    let dest = Destination {
        user: &user,
        bucket: &bucket,
        key: "",
        zip_prefix: None,
        cross_bucket_zip: false,
        incarnation: &incarnation,
        reuse_source: ReuseSource::Bucket(&bucket),
        tags: &[],
        sync: Some(&batch),
    };
    if !commit {
        let cids = selection
            .writes
            .iter()
            .map(|key| batch.files[key].cid.as_str())
            .collect();
        let hits = reuse::probe(state, &bucket, &user, cids).await?;
        let mut missing = Vec::new();
        let mut reusable = Vec::new();
        for key in &selection.writes {
            let file = &batch.files[key];
            if hits.size(&file.cid) == Some(file.size) {
                reusable.push(&file.path);
            } else {
                missing.push(&file.path);
            }
        }
        return super::json(
            &json!({"missing": missing, "reusable": reusable, "unchanged":selection.unchanged, "conflicts":selection.conflicts}),
        );
    }
    batch.check_conflicts(&selection)?;
    let expected = batch
        .files
        .values()
        .map(|f| (f.path.as_str(), (f.cid.as_str(), f.size)))
        .collect();
    let extracted = super::read_archive(state, &prefix, reader, Some(expected), |_| Ok(())).await?;
    // A verified upload also supplies other manifest paths with the same content.
    let uploaded: HashSet<_> = extracted.iter().map(|e| (e.cid.as_str(), e.size)).collect();
    let omitted: BTreeSet<_> = selection
        .writes
        .iter()
        .map(|key| &batch.files[key])
        .filter(|f| !uploaded.contains(&(f.cid.as_str(), f.size)))
        .map(|f| f.cid.as_str())
        .collect();
    let hits = reuse::probe(state, &bucket, &user, omitted).await?;
    let (objects, rows) = batch.outputs(&bucket, &selection);
    if objects.iter().any(|o| {
        !uploaded.contains(&(o.cid.as_str(), o.logical_size))
            && hits.size(&o.cid) != Some(o.logical_size)
    }) {
        return Err(reuse::miss().into());
    }
    let published = direct::publish(state, &dest, &objects, &rows, &hits).await?;
    let written: Vec<_> = published
        .versions
        .iter()
        .map(|(key, _)| &batch.files[key].path)
        .collect();
    super::json(
        &json!({"written":written, "unchanged":published.unchanged,"skipped":published.skipped}),
    )
}
