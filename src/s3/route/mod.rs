mod car;
mod content_import;
pub mod decompress_zip;
mod direct_zip;
mod directory_root;
pub mod gateway;
pub mod import_object;
mod search;
pub(crate) mod snapshot;
mod tag_search;
mod usage;

use s3s::{Body, S3Request, S3Response, S3Result};

use crate::{
    iam::{Action, Context, Resource, Scope},
    pinning::{tags::ObjectTag, zip_policy::ZipDestination},
    state::AppState,
    zip::options::ZipV2Options,
};

pub(crate) fn json(value: &impl serde::Serialize) -> S3Result<S3Response<Body>> {
    let bytes = serde_json::to_vec(value).map_err(|_| s3s::s3_error!(InternalError))?;
    Ok(json_bytes(bytes))
}

fn json_bytes(bytes: Vec<u8>) -> S3Response<Body> {
    let mut response = S3Response::new(Body::from(bytes));
    response.headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
}

fn is_s3_sigv4<T>(req: &S3Request<T>) -> bool {
    req.credentials.is_some() && req.region.is_some() && req.service.as_deref() == Some("s3")
}

pub(crate) fn require_signed_zip_target<T>(req: &S3Request<T>) -> S3Result<()> {
    // SigV2 does not bind custom query parameters to the authenticated request.
    if !is_s3_sigv4(req)
        && crate::s3::query::query_key_is_present(&req.uri, "ipfs3-zip-target-bucket")
    {
        return Err(s3s::s3_error!(
            AccessDenied,
            "ZIP target bucket requires S3 SigV4"
        ));
    }
    Ok(())
}

pub(crate) fn signed_bucket(req: &S3Request<Body>) -> S3Result<String> {
    if !is_s3_sigv4(req) {
        return Err(s3s::s3_error!(AccessDenied, "S3 SigV4 is required"));
    }
    let path = req.uri.path().strip_prefix('/').unwrap_or_default();
    let bucket = percent_encoding::percent_decode_str(path.strip_suffix('/').unwrap_or(path))
        .decode_utf8()
        .map_err(|_| s3s::s3_error!(InvalidArgument))?;
    if bucket.is_empty() || bucket.contains('/') {
        return Err(s3s::s3_error!(InvalidArgument, "expected a bucket path"));
    }
    Ok(bucket.into_owned())
}

pub(crate) async fn zip_destination(
    state: &AppState,
    principal: &str,
    bucket: &str,
    target: Option<&str>,
    action: Action,
    prefix: &str,
    tags: Option<&[ObjectTag]>,
) -> S3Result<Option<ZipDestination>> {
    let Some(target) = target.filter(|name| *name != bucket) else {
        return Ok(None);
    };
    let (scope, incarnation) =
        crate::access::put_bucket_scope(state, state.store.db(), Some(principal), target).await?;
    if !scope.without_public_grants().allows(&Context {
        action,
        resource: Resource::Prefix(prefix),
        version: None,
        request_tags: tags,
        existing_tags: None,
    }) {
        return Err(s3s::s3_error!(AccessDenied));
    }
    Ok(Some(ZipDestination {
        bucket: target.to_owned(),
        incarnation: incarnation.ok_or_else(|| s3s::s3_error!(NoSuchBucket))?,
    }))
}

pub(crate) fn authorize_zip(
    scope: &Scope<'_>,
    action: Action,
    key: &str,
    prefix: Option<&str>,
    v2: Option<&ZipV2Options>,
    tags: Option<&[ObjectTag]>,
) -> S3Result<()> {
    if scope.is_unrestricted() {
        return Ok(());
    }
    let resources = [
        v2.is_none_or(|options| options.publish_source)
            .then_some(Resource::Object(key)),
        prefix
            .filter(|_| v2.is_none_or(|options| options.publish_extracted))
            .map(Resource::Prefix),
    ];
    for resource in resources.into_iter().flatten() {
        if !scope.allows(&Context {
            action,
            resource,
            version: None,
            request_tags: tags,
            existing_tags: None,
        }) {
            return Err(s3s::s3_error!(AccessDenied));
        }
    }
    Ok(())
}

async fn authorize_zip_status(
    (state, principal, bucket): (&AppState, &str, &str),
    scope: &Scope<'_>,
    action: Action,
    key: &str,
    capture: &str,
    v2: bool,
) -> S3Result<()> {
    let invalid = || s3s::s3_error!(InternalError, "invalid captured ZIP publication scope");
    let captured: serde_json::Value = serde_json::from_str(capture).map_err(|_| invalid())?;
    let intent = decompress_zip::replay_controls::saved_intent(&captured)?;
    let destination = intent.as_ref().and_then(|i| i.destination());
    if scope.is_unrestricted() && destination.is_none() {
        return Ok(());
    }
    let options = v2
        .then(|| crate::zip::options::decode_historical_zip_options(capture, None))
        .transpose()
        .map_err(|_| invalid())?
        .map(|capture| capture.options);
    let prefix = if options
        .as_ref()
        .is_none_or(|options| options.publish_extracted)
    {
        let prefix = captured["target_prefix"].as_str().ok_or_else(invalid)?;
        if let Some(target) = destination {
            zip_destination(
                state,
                principal,
                bucket,
                Some(&target.bucket),
                action,
                prefix,
                None,
            )
            .await?;
            None
        } else {
            Some(prefix)
        }
    } else {
        None
    };
    authorize_zip(scope, action, key, prefix, options.as_ref(), None)
}
