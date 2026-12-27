use http::{HeaderValue, Method, Uri};
use s3s::{Body, S3Request, S3Response, S3Result};

use crate::{
    access,
    error::AppError,
    iam::{Action, Context, Resource},
    pinning::tags::{ObjectTag, validate_tag_set},
    s3::{ops::storage_class::begin_read_snapshot, query},
    state::AppState,
    store::object::tag_search,
};

const SELECTOR: &str = "ipfs3-tag-search";
const MAX_KEYS: usize = 1000;

pub(super) fn matches(uri: &Uri) -> bool {
    query::query_key_is_present(uri, SELECTOR)
}

struct Search {
    tag: ObjectTag,
    prefix: String,
    start_after: String,
    max_keys: usize,
}

fn controls(uri: &Uri) -> S3Result<Search> {
    let invalid = || s3s::s3_error!(InvalidArgument, "invalid tag search controls");
    let mut selector = false;
    let (mut key, mut value, mut prefix, mut after, mut limit) = (None, None, None, None, None);
    for (name, field) in query::authenticated_business_query_pairs(uri)? {
        match name.as_str() {
            SELECTOR if !selector && field.is_empty() => selector = true,
            "tag-key" if key.is_none() => key = Some(field),
            "tag-value" if value.is_none() => value = Some(field),
            "prefix" if prefix.is_none() => prefix = Some(field),
            "start-after" if after.is_none() => after = Some(field),
            "max-keys" if limit.is_none() => {
                let n = field.parse::<usize>().map_err(|_| invalid())?;
                if !(1..=MAX_KEYS).contains(&n) {
                    return Err(invalid());
                }
                limit = Some(n);
            }
            _ => return Err(invalid()),
        }
    }
    let tag = ObjectTag::new(key.ok_or_else(invalid)?, value.ok_or_else(invalid)?);
    validate_tag_set(std::slice::from_ref(&tag)).map_err(|_| invalid())?;
    Ok(Search {
        tag,
        prefix: prefix.unwrap_or_default(),
        start_after: after.unwrap_or_default(),
        max_keys: limit.unwrap_or(MAX_KEYS),
    })
}

pub(super) async fn call(state: &AppState, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    if req.credentials.is_none() || req.region.is_none() || req.service.as_deref() != Some("s3") {
        return Err(s3s::s3_error!(AccessDenied, "S3 SigV4 is required"));
    }
    if req.method != Method::GET {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    let path = req.uri.path().strip_prefix('/').unwrap_or_default();
    let bucket = percent_encoding::percent_decode_str(path.strip_suffix('/').unwrap_or(path))
        .decode_utf8()
        .map_err(|_| s3s::s3_error!(InvalidArgument))?;
    if bucket.is_empty() || bucket.contains('/') || access::has_zip_controls(&req.headers, &req.uri)
    {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "expected a bucket tag search"
        ));
    }
    let Search {
        tag,
        prefix,
        start_after,
        max_keys,
    } = controls(&req.uri)?;
    let txn = begin_read_snapshot(state.store.db()).await?;
    let (scope, _) = access::existing_bucket_scope(state, &txn, &req, &bucket).await?;
    for action in [Action::SearchObjectTags, Action::ListObjectsV2] {
        access::authorize_scope(&scope, action, Resource::Prefix(&prefix))?;
    }

    let mut after = start_after;
    let mut keys = Vec::new();
    // Only another visible match truncates a page. The scan position stays private.
    let is_truncated = 'scan: loop {
        let rows = tag_search::batch(&txn, &bucket, &prefix, &after, &tag).await?;
        let full = rows.len() == tag_search::BATCH_SIZE;
        for row in rows {
            after = row.key;
            if [Action::GetObjectTagging, Action::GetObject]
                .into_iter()
                .all(|action| {
                    scope.allows(&Context {
                        action,
                        resource: Resource::Object(&after),
                        version: None,
                        request_tags: None,
                        existing_tags: Some(&row.tags),
                    })
                })
            {
                if keys.len() == max_keys {
                    break 'scan true;
                }
                keys.push(after.clone());
            }
        }
        if !full {
            break false;
        }
    };
    txn.commit().await.map_err(AppError::from)?;
    let next = if is_truncated { keys.last() } else { None };
    let body =
        serde_json::json!({"keys": keys, "is_truncated": is_truncated, "next_start_after": next});
    let mut response = S3Response::new(Body::from(body.to_string()));
    response.headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(response)
}
