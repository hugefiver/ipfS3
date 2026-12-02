use futures_util::StreamExt;
use http::{HeaderValue, Method, StatusCode, Uri};
use s3s::{Body, S3Request, S3Response, S3Result};

use crate::{
    access,
    kubo::pin::pin_primary_root,
    s3::{ops::object::directory_cid, query},
    state::AppState,
    store::{directory_roots, hot_unpin},
};

const SELECTOR: &str = "ipfs3-directory-root";

pub(super) fn matches(uri: &Uri) -> bool {
    query::query_key_is_present(uri, SELECTOR)
}

enum Operation {
    Save { latest: bool },
    Release { version: String },
}

fn controls(uri: &Uri, method: &Method) -> S3Result<(String, Operation)> {
    let invalid = || s3s::s3_error!(InvalidArgument, "invalid directory root controls");
    let (mut selector, mut prefix, mut version) = (None, None, None);
    for (name, value) in query::authenticated_business_query_pairs(uri)? {
        match name.as_str() {
            SELECTOR if selector.is_none() => selector = Some(value),
            "prefix" if prefix.is_none() && value.ends_with('/') => prefix = Some(value),
            "versionId" if version.is_none() => version = Some(value),
            _ => return Err(invalid()),
        }
    }
    let prefix = prefix.ok_or_else(invalid)?;
    let latest = match selector.as_deref() {
        Some("" | "latest") => true,
        Some("version") => false,
        _ => return Err(invalid()),
    };
    let op = match (method, version) {
        (&Method::POST, None) => Operation::Save { latest },
        (&Method::DELETE, None) if latest => Operation::Release {
            version: "latest".into(),
        },
        (&Method::DELETE, Some(version)) if !latest => Operation::Release {
            version: cid::Cid::try_from(version.as_str())
                .map_err(|_| invalid())?
                .to_string(),
        },
        (&Method::POST | &Method::DELETE, _) => return Err(invalid()),
        _ => return Err(s3s::s3_error!(MethodNotAllowed)),
    };
    Ok((prefix, op))
}

pub(super) async fn call(state: &AppState, mut req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    if req.credentials.is_none() || req.region.is_none() || req.service.as_deref() != Some("s3") {
        return Err(s3s::s3_error!(AccessDenied, "S3 SigV4 is required"));
    }
    let path = req.uri.path().strip_prefix('/').unwrap_or_default();
    let bucket = path.strip_suffix('/').unwrap_or(path);
    if bucket.is_empty() || bucket.contains('/') {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "expected a path-style bucket"
        ));
    }
    let bucket = percent_encoding::percent_decode_str(bucket)
        .decode_utf8()
        .map_err(|_| s3s::s3_error!(InvalidArgument, "bucket is not valid UTF-8"))?
        .into_owned();
    let (prefix, op) = controls(&req.uri, &req.method)?;
    crate::s3::http::reject_write_conditions(&req.headers, false)?;
    if crate::access::has_zip_controls(&req.headers, &req.uri) {
        return Err(s3s::s3_error!(InvalidRequest, "conflicting ZIP controls"));
    }
    while let Some(chunk) = req.input.next().await {
        if !chunk
            .map_err(|_| s3s::s3_error!(IncompleteBody))?
            .is_empty()
        {
            return Err(s3s::s3_error!(
                InvalidRequest,
                "directory root requests require an empty body"
            ));
        }
    }
    let db = state.store.db();
    // Version saves do not write before the manifest snapshot checks management authority.
    if !matches!(op, Operation::Save { latest: false }) {
        let scope = access::scope(state, &req, Some(&bucket)).await?;
        directory_cid::authorize_retention(&scope, &prefix)?;
    }
    match op {
        Operation::Release { version } => {
            directory_roots::release(db, &bucket, &prefix, &version).await?;
            let mut response = S3Response::new(Body::empty());
            response.status = Some(StatusCode::NO_CONTENT);
            Ok(response)
        }
        Operation::Save { latest } => {
            let token = if latest {
                Some(directory_roots::reserve_latest(db, &bucket, &prefix).await?)
            } else {
                None
            };
            let result = save(state, &req, &bucket, &prefix, token.as_deref()).await;
            if result.is_err()
                && let Some(token) = token
            {
                directory_roots::finish_ticket(db, &bucket, &prefix, &token).await?;
            }
            result
        }
    }
}

async fn save(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
    token: Option<&str>,
) -> S3Result<S3Response<Body>> {
    let files = directory_cid::retention_manifest(state, req, bucket, prefix).await?;
    let cid = directory_cid::build_cid(&state.kubo, &files)
        .await?
        .to_string();
    let db = state.store.db();
    // Persist the candidate before pin/add: a timeout or dropped request may still leave a pin.
    hot_unpin::enqueue(db, bucket, &cid).await?;
    pin_primary_root(&state.kubo, &cid).await?;
    if !directory_roots::publish(db, bucket, prefix, token, &cid).await? {
        let mut conflict = s3s::s3_error!(
            OperationAborted,
            "a later directory root request superseded this save"
        );
        conflict.set_status_code(StatusCode::CONFLICT);
        return Err(conflict);
    }
    let mut response = S3Response::new(Body::empty());
    response.headers.insert(
        "x-ipfs3-directory-cid",
        HeaderValue::from_str(&cid).expect("CID is an ASCII header value"),
    );
    Ok(response)
}
