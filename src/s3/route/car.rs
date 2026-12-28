use std::{collections::HashMap, io, sync::Arc, time::Duration};

use futures_util::TryStreamExt;
use http::{HeaderValue, Method, header};
use s3s::{Body, S3Request, S3Response, S3Result, dto::StreamingBlob, s3_error};

use super::{content_import, signed_bucket, snapshot};
use crate::{
    access,
    import::pipeline::ImportCoordinator,
    kubo::{car, unixfs},
    rate_limit::DownloadBudget,
    s3::query,
    state::AppState,
};

pub(super) async fn call(
    state: &Arc<AppState>,
    imports: &ImportCoordinator,
    req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    let bucket = signed_bucket(&req)?;
    if access::has_zip_controls(&req.headers, &req.uri)
        || req.headers.keys().any(|name| {
            let name = name.as_str();
            name.starts_with("x-amz-server-side-encryption")
                || name.starts_with("x-amz-meta-")
                || name.starts_with("x-amz-grant-")
                || matches!(
                    name,
                    "range"
                        | "x-amz-acl"
                        | "x-amz-tagging"
                        | "x-amz-storage-class"
                        | "x-amz-copy-source"
                )
        })
    {
        return Err(s3_error!(InvalidArgument));
    }
    let mut args = HashMap::new();
    for (name, value) in query::authenticated_business_query_pairs(&req.uri)? {
        if args.insert(name, value).is_some() {
            return Err(s3_error!(InvalidArgument, "duplicate parameter"));
        }
    }
    let prefix = args.remove("prefix");
    if let Some(format) = args.remove("ipfs3-export") {
        if format != "car" {
            return Err(s3_error!(InvalidArgument));
        }
        if req.method != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        let version = args
            .remove("versionId")
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        let prefix = prefix
            .filter(|p| p.ends_with('/'))
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        if !args.is_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let root = snapshot::load(state, &req, &bucket, &prefix, &version)
            .await?
            .cid;
        let body = StreamingBlob::wrap(car::export(&state.kubo, &root).await?);
        let body = match req.extensions.get::<DownloadBudget>() {
            Some(budget) => budget.wrap(body),
            None => body,
        };
        let mut response = S3Response::new(body.into());
        response.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/vnd.ipld.car"),
        );
        return Ok(response);
    }
    if req.method != Method::PUT {
        return Err(s3_error!(MethodNotAllowed));
    }
    let key = args.remove("key");
    let root = args
        .remove("root")
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let cid = cid::Cid::try_from(root.as_str()).map_err(|_| s3_error!(InvalidArgument))?;
    if !matches!(cid.codec(), 0x55 | 0x70)
        || (cid.codec() == 0x55 && key.is_none())
        || args.remove("ipfs3-import-car").as_deref() != Some("")
        || !args.is_empty()
    {
        return Err(s3_error!(InvalidArgument));
    }
    let dest = content_import::authorize(
        state,
        imports,
        &req,
        &bucket,
        prefix.as_deref(),
        key.as_deref(),
    )
    .await?;
    let config = &imports.config().raw;
    let max = config.max_download_bytes;
    if req
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > max)
    {
        return Err(s3_error!(EntityTooLarge));
    }
    let transfer = async {
        car::import(&state.kubo, &cid, req.input.map_err(io::Error::other), max).await?;
        let root = cid.to_string();
        let files = unixfs::walk(&state.kubo, &root, "", true, max).await?;
        dest.publish(state, &root, files, true, Default::default(), "")
            .await
    };
    tokio::time::timeout(Duration::from_secs(config.job_timeout_secs), transfer)
        .await
        .map_err(|_| s3_error!(RequestTimeout))?
}
