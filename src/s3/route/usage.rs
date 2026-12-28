use http::{HeaderValue, Method};
use s3s::{Body, S3Request, S3Response, S3Result};

use crate::{
    access,
    error::AppError,
    iam::{Action, Resource},
    s3::{ops::storage_class::begin_read_snapshot, query},
    state::AppState,
    store::object::search,
};

pub(super) async fn call(state: &AppState, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    let bucket = super::signed_bucket(&req)?;
    if req.method != Method::GET {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    let controls = query::authenticated_business_query_pairs(&req.uri)?;
    if !matches!(controls.as_slice(), [(name, value)] if name == "ipfs3-usage" && value.is_empty())
        || access::has_zip_controls(&req.headers, &req.uri)
    {
        return Err(s3s::s3_error!(InvalidArgument));
    }
    let txn = begin_read_snapshot(state.store.db()).await?;
    let (scope, model) = access::existing_bucket_scope(state, &txn, &req, &bucket).await?;
    if !scope.is_unrestricted() && model.owner.as_deref() != access::subject(state, &req)? {
        return Err(s3s::s3_error!(AccessDenied));
    }
    access::authorize_scope(&scope, Action::ListObjectVersions, Resource::Prefix(""))?;
    let usage = search::usage(&txn, &bucket).await?;
    txn.commit().await.map_err(AppError::from)?;
    let mut response = S3Response::new(Body::from(serde_json::json!(usage).to_string()));
    response.headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(response)
}
