use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result};

use super::{File, invalid, manifest, response};
use crate::{
    access,
    error::AppError,
    iam::{Action, Resource},
    s3::{
        ops::{object::directory_cid, storage_class},
        query,
        route::signed_bucket,
    },
    state::AppState,
};

pub(crate) async fn call(state: &AppState, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    if req.method != Method::GET {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    let bucket = signed_bucket(&req)?;
    let pairs = query::authenticated_business_query_pairs(&req.uri)?;
    let [(selector, prefix)] = pairs.as_slice() else {
        return Err(invalid());
    };
    if selector != query::ZIP_PREFIX
        || !prefix.ends_with('/')
        || super::conflicting_headers(&req.headers)
    {
        return Err(invalid());
    }
    let limits = state.pinning.zip_extraction_limits();
    let txn = storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, _) = access::existing_bucket_scope(state, &txn, &req, &bucket).await?;
    access::authorize_scope(&scope, Action::ListObjectsV2, Resource::Prefix(prefix))?;
    let (rows, _) =
        directory_cid::readable_files(&txn, &bucket, prefix, &scope, limits.max_entries()).await?;
    txn.commit().await.map_err(AppError::from)?;

    let files = rows
        .into_iter()
        .map(|row| File {
            path: row.key[prefix.len()..].to_owned(),
            cid: row.cid,
            size: row.size,
        })
        .collect();
    let manifest = manifest::validate(manifest::Manifest { files }, "", limits)?;
    Ok(response(state, manifest.files, req.extensions.get()))
}
