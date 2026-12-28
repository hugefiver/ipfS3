use std::{sync::Arc, time::Duration};

use crate::{
    access,
    error::AppError,
    import::pipeline::ImportCoordinator,
    kubo::unixfs,
    s3::{
        ops::object::restore::{Conflict, Destination, Source, parse},
        query,
    },
    state::AppState,
    store::manifest::File,
};
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    source: String,
    subpath: Option<String>,
    #[serde(default)]
    conflict: Conflict,
}

pub(super) async fn authorize<'a>(
    state: &'a AppState,
    imports: &ImportCoordinator,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: Option<&str>,
    key: Option<&str>,
) -> S3Result<Destination<'a>> {
    if !imports.enabled() {
        return Err(AppError::ImportDisabled.into());
    }
    if access::has_zip_controls(&req.headers, &req.uri) {
        return Err(s3_error!(InvalidArgument));
    }
    let destination = Destination::new(state, req, bucket, prefix, key).await?;
    destination.authorize_import()?;
    Ok(destination)
}

impl Destination<'_> {
    pub(super) async fn publish(
        &self,
        state: &Arc<AppState>,
        root: &str,
        files: Vec<File>,
        offline: bool,
        conflict: Conflict,
        subpath: &str,
    ) -> S3Result<S3Response<Body>> {
        let items = self
            .run(state, files, Source::Import { offline }, conflict)
            .await?;
        super::json(
            &serde_json::json!({"cid":root,"subpath":subpath,"destination_bucket":self.bucket,"items":items}),
        )
    }
}

pub(super) async fn call(
    state: &Arc<AppState>,
    imports: &ImportCoordinator,
    mut req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    let bucket = super::signed_bucket(&req)?;
    if req.method != http::Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    let pairs = query::authenticated_business_query_pairs(&req.uri)?;
    if pairs.len() != 2
        || !pairs
            .iter()
            .any(|(k, v)| k == "ipfs3-import-directory" && v.is_empty())
    {
        return Err(s3_error!(InvalidArgument));
    }
    let prefix = pairs
        .iter()
        .find(|(k, _)| k == "prefix")
        .map(|(_, v)| v.as_str());
    let destination = authorize(state, imports, &req, &bucket, prefix, None).await?;
    let limits = &imports.config().raw;
    tokio::time::timeout(Duration::from_secs(limits.job_timeout_secs), async {
        let request: Request = parse(&mut req.input).await?;
        let (root, mut path) = unixfs::resolve(&state.kubo, &request.source).await?;
        if let Some(subpath) = request.subpath.filter(|s| !s.is_empty()) {
            if !path.is_empty() {
                path.push('/');
            }
            path.push_str(&subpath);
        }
        let files =
            unixfs::walk(&state.kubo, &root, &path, false, limits.max_download_bytes).await?;
        destination
            .publish(state, &root, files, false, request.conflict, &path)
            .await
    })
    .await
    .map_err(|_| s3_error!(RequestTimeout))?
}
