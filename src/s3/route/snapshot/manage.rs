use std::{collections::HashMap, sync::Arc};

use futures_util::StreamExt;
use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use serde::Deserialize;
use serde_json::json;

use crate::{
    access,
    error::AppError,
    kubo::{directory::DirectoryFile, pin::pin_primary_root},
    s3::ops::{object::directory_cid, storage_class::begin_read_snapshot},
    state::AppState,
    store::{directory_roots::details, hot_unpin},
};

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Labels {
    cid: Option<String>,
    name: Option<String>,
    note: Option<String>,
}

pub(super) async fn call(
    state: &Arc<AppState>,
    mut req: S3Request<Body>,
    bucket: &str,
    prefix: &str,
    op: &str,
    mut args: HashMap<String, String>,
) -> S3Result<S3Response<Body>> {
    let invalid = || s3_error!(InvalidArgument, "invalid snapshot controls");
    let method = if op == "list" {
        Method::GET
    } else {
        Method::POST
    };
    if req.method != method {
        return Err(s3_error!(MethodNotAllowed));
    }
    let mut body = Vec::new();
    while let Some(chunk) = req.input.next().await {
        let chunk = chunk.map_err(|_| s3_error!(IncompleteBody))?;
        if body.len() + chunk.len() > 16 * 1024 {
            return Err(s3_error!(EntityTooLarge));
        }
        body.extend_from_slice(&chunk);
    }
    if op == "list" {
        let after = args.remove("start-after").unwrap_or_default();
        let limit = args
            .remove("max-keys")
            .map(|n| n.parse::<usize>())
            .transpose()
            .map_err(|_| invalid())?
            .unwrap_or(100);
        if !body.is_empty()
            || !args.is_empty()
            || !(1..=1000).contains(&limit)
            || after.contains('\0')
        {
            return Err(invalid());
        }
        let tx = begin_read_snapshot(state.store.db()).await?;
        let (scope, _) = access::existing_bucket_scope(state, &tx, &req, bucket).await?;
        directory_cid::authorize_retention(&scope, prefix)?;
        let mut versions = details::list(&tx, bucket, prefix, &after, limit as i64 + 1).await?;
        tx.commit().await.map_err(AppError::from)?;
        let truncated = versions.len() > limit;
        versions.truncate(limit);
        if !scope.is_unrestricted() {
            for entry in &versions {
                let authorized = super::load(state, &req, bucket, prefix, &entry.version).await?;
                if authorized.cid != entry.cid {
                    return Err(AppError::StaleContentMutation.into());
                }
            }
        }
        let next = truncated.then(|| &versions.last().unwrap().version);
        return super::json(
            &json!({"versions":versions,"is_truncated":truncated,"next_start_after":next}),
        );
    }
    let labels: Labels = if body.is_empty() {
        Labels::default()
    } else if body.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{') {
        serde_json::from_slice(&body).map_err(|_| invalid())?
    } else {
        return Err(invalid());
    };
    if labels
        .name
        .iter()
        .chain(&labels.note)
        .any(|s| s.contains('\0'))
    {
        return Err(invalid());
    }
    let db = state.store.db();
    if op == "annotate" {
        let version = args.remove("versionId").ok_or_else(invalid)?;
        let cid = labels.cid.ok_or_else(invalid)?;
        if !args.is_empty()
            || cid::Cid::try_from(cid.as_str()).is_err()
            || (version != "latest" && cid::Cid::try_from(version.as_str()).is_err())
        {
            return Err(invalid());
        }
        let (scope, incarnation) =
            access::put_bucket_scope(state, db, access::subject(state, &req)?, bucket).await?;
        let incarnation = incarnation.ok_or_else(|| AppError::NoSuchBucket(bucket.to_owned()))?;
        directory_cid::authorize_retention(&scope, prefix)?;
        if !scope.is_unrestricted()
            && super::load(state, &req, bucket, prefix, &version)
                .await?
                .cid
                != cid
        {
            return Err(s3_error!(PreconditionFailed));
        }
        details::annotate(
            db,
            (bucket, &incarnation),
            prefix,
            &version,
            &cid,
            labels.name,
            labels.note,
        )
        .await?;
        return super::json(&json!({"version":version,"cid":cid}));
    }
    if !args.is_empty() || labels.cid.is_some() {
        return Err(invalid());
    }
    let (incarnation, files) = super::capture(state, &req, bucket, prefix).await?;
    if files.is_empty() {
        return Err(s3_error!(NoSuchKey));
    }
    let entries = files
        .iter()
        .map(|file| DirectoryFile {
            path: file.path.clone(),
            cid: file.cid.clone(),
        })
        .collect::<Vec<_>>();
    let cid = directory_cid::build_cid(&state.kubo, &entries)
        .await?
        .to_string();
    hot_unpin::enqueue(db, bucket, &cid).await?;
    pin_primary_root(&state.kubo, &cid).await?;
    details::save(
        db,
        (bucket, &incarnation),
        prefix,
        &cid,
        labels.name,
        labels.note,
        &files,
    )
    .await?;
    super::json(&json!({"version":cid,"cid":cid}))
}
