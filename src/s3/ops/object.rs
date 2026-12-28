use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use s3s::dto::*;
use s3s::{S3Request, S3Response, S3Result};

use crate::access;
use crate::crypto::EncryptionMode;
use crate::crypto::chunker::{EncryptedRange, decrypt_chunk_stream};
use crate::error::{AppError, AppResult};
use crate::iam::{Action, Context, Decision, Resource, Scope};
use crate::pinning::decision::{DecisionEffect, DecisionOrigin, ExtensionDecision, WarningCode};
use crate::pinning::policy::{PublicationContext, PublicationPolicy};
use crate::pinning::tags::{ObjectTag, PinControl};
use crate::rate_limit::DownloadBudget;
use crate::state::AppState;
use crate::store::entities::object;
use crate::store::object_version::{
    BucketVersioningState, PublicVersionId, VersionKind, VersionSelector,
};
use crate::store::pinning::publication::{
    DecidedPublish, PinTargetSpec, PublicationObject, PublicationRequest, PublicationResult,
};

pub(crate) mod attributes;
pub(crate) mod batch;
pub(super) mod on_read;
pub(crate) mod part_copy;
pub(super) mod properties;
pub(crate) mod recovery;
pub(crate) mod restore;

/// Wraps a byte stream and counts the total bytes that flow through it.
/// The count handle is read after the stream has been fully consumed.
pub struct ByteCounter {
    count: Arc<AtomicU64>,
}

impl ByteCounter {
    pub fn new() -> (Self, Arc<AtomicU64>) {
        let count = Arc::new(AtomicU64::new(0));
        (
            Self {
                count: count.clone(),
            },
            count,
        )
    }

    pub fn wrap<S, E>(self, stream: S) -> impl Stream<Item = Result<Bytes, E>>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
    {
        let count = self.count;
        async_stream::stream! {
            let mut s = Box::pin(stream);
            while let Some(chunk) = s.next().await {
                if let Ok(ref b) = chunk {
                    count.fetch_add(b.len() as u64, Ordering::Relaxed);
                }
                yield chunk;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    pub cid: String,
    pub size: i64,
}

pub async fn add_plain_object_stream<S, E>(
    state: &Arc<AppState>,
    stream: S,
) -> crate::error::AppResult<StoredObject>
where
    S: Stream<Item = Result<Bytes, E>> + Send + Unpin + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    let (counter, count_handle) = ByteCounter::new();
    let counted = counter.wrap(stream);
    let cid = crate::kubo::add::stream_add(&state.kubo, counted, 1).await?;

    crate::kubo::pin::pin_add(&state.kubo, &cid).await?;

    Ok(StoredObject {
        cid,
        size: count_handle.load(Ordering::Relaxed) as i64,
    })
}

pub async fn publish_plain_object(
    state: &Arc<AppState>,
    bucket: &str,
    key: &str,
    content_type: Option<&str>,
    metadata: Option<serde_json::Value>,
    stored: &StoredObject,
    multipart: bool,
) -> S3Result<PublicationResult> {
    let object_id = uuid::Uuid::new_v4().to_string();
    let tags = Vec::new();
    let policy = evaluate_publication_policy(state, bucket, key, &tags)?;
    let mut object = PublicationObject::from_put(
        object_id,
        bucket,
        key,
        stored.cid.clone(),
        stored.size,
        content_type.map(str::to_owned),
        metadata,
        false,
        None,
        None,
        chrono::Utc::now(),
    );
    object.multipart = multipart;
    crate::store::pinning::publication::publish_object(
        state.store.db(),
        PublicationRequest {
            object,
            tags: policy.tags.clone(),
            policy,
            object_target: PinTargetSpec {
                cid: stored.cid.clone(),
                logical_size: stored.size,
            },
        },
        state.pinning.provider_limits(),
    )
    .await
    .map_err(Into::into)
}

#[allow(dead_code)]
pub async fn put_plain_object_stream<S, E>(
    state: &Arc<AppState>,
    bucket: &str,
    key: &str,
    content_type: Option<&str>,
    metadata: Option<serde_json::Value>,
    stream: S,
    multipart: bool,
) -> S3Result<StoredObject>
where
    S: Stream<Item = Result<Bytes, E>> + Send + Unpin + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    let stored = add_plain_object_stream(state, stream).await?;
    publish_plain_object(
        state,
        bucket,
        key,
        content_type,
        metadata,
        &stored,
        multipart,
    )
    .await?;
    Ok(stored)
}

/// Determine the requested server-side encryption mode from request headers.
pub fn determine_encryption_mode(headers: &http::HeaderMap) -> S3Result<EncryptionMode> {
    let sse_c_headers = [
        "x-amz-server-side-encryption-customer-algorithm",
        "x-amz-server-side-encryption-customer-key",
        "x-amz-server-side-encryption-customer-key-md5",
    ];
    let sse_c_header_count = sse_c_headers
        .iter()
        .filter(|&&name| headers.contains_key(name))
        .count();

    if sse_c_header_count != 0 {
        if sse_c_header_count != sse_c_headers.len()
            || headers.contains_key("x-amz-server-side-encryption")
        {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "SSE-C headers must be complete and cannot be combined with SSE-S3"
            ));
        }

        // SSE-C: customer provides key. Algorithm must be AES256.
        let val = headers
            .get("x-amz-server-side-encryption-customer-algorithm")
            .expect("complete SSE-C headers include algorithm");
        if val != "AES256" {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "unsupported SSE-C algorithm; must be AES256"
            ));
        }
        return Ok(EncryptionMode::SseC);
    }
    if let Some(val) = headers.get("x-amz-server-side-encryption") {
        if val == "AES256" {
            return Ok(EncryptionMode::SseS3);
        }
        return Err(s3s::s3_error!(
            InvalidArgument,
            "unsupported server-side encryption value"
        ));
    }
    Ok(EncryptionMode::None)
}

/// Extract user-supplied custom metadata from `x-amz-meta-*` headers.
pub fn extract_custom_metadata(headers: &http::HeaderMap) -> Option<serde_json::Value> {
    let mut map = serde_json::Map::new();
    for (key, value) in headers.iter() {
        let key_str = key.as_str();
        if let Some(rest) = key_str.strip_prefix("x-amz-meta-")
            && let Ok(v) = value.to_str()
        {
            map.insert(rest.to_string(), serde_json::Value::String(v.to_string()));
        }
    }
    if map.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(map))
    }
}

/// Build the IPFS identity headers returned after a successful standard PutObject.
pub fn put_object_ipfs_headers(cid: &str) -> S3Result<http::HeaderMap> {
    let cid_header = http::HeaderValue::from_str(cid)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid IPFS CID header"))?;
    let url_header = http::HeaderValue::from_str(&format!("ipfs://{cid}"))
        .map_err(|_| s3s::s3_error!(InternalError, "invalid IPFS URL header"))?;

    let mut headers = http::HeaderMap::new();
    headers.insert("x-amz-meta-ipfs-cid", cid_header);
    headers.insert("x-amz-meta-ipfs-url", url_header);
    Ok(headers)
}

const NORMAL_SSE_C_HEADERS: [&str; 3] = [
    "x-amz-server-side-encryption-customer-algorithm",
    "x-amz-server-side-encryption-customer-key",
    "x-amz-server-side-encryption-customer-key-md5",
];
const COPY_SOURCE_SSE_C_HEADERS: [&str; 3] = [
    "x-amz-copy-source-server-side-encryption-customer-algorithm",
    "x-amz-copy-source-server-side-encryption-customer-key",
    "x-amz-copy-source-server-side-encryption-customer-key-md5",
];

struct ValidatedSseCHeaders {
    key: crate::crypto::ObjectKey,
    key_md5: String,
}

fn parse_sse_c_header_set(
    headers: &http::HeaderMap,
    names: [&str; 3],
    forbidden_names: &[&str],
    required: bool,
) -> S3Result<Option<ValidatedSseCHeaders>> {
    use base64::Engine;

    let present = names
        .iter()
        .filter(|name| headers.contains_key(**name))
        .count();
    let forbidden_present = forbidden_names
        .iter()
        .any(|name| headers.contains_key(*name));
    if forbidden_present || (present != 0 && present != names.len()) {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "SSE-C headers must be complete and unmixed"
        ));
    }
    if present == 0 {
        return if required {
            Err(s3s::s3_error!(
                InvalidArgument,
                "complete SSE-C headers are required"
            ))
        } else {
            Ok(None)
        };
    }

    let algorithm = headers[names[0]]
        .to_str()
        .map_err(|_| s3s::s3_error!(InvalidArgument, "invalid SSE-C algorithm header"))?;
    if algorithm != "AES256" {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "unsupported SSE-C algorithm; must be AES256"
        ));
    }

    let key_b64 = headers
        .get(names[1])
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| s3s::s3_error!(InvalidArgument, "missing SSE-C customer key"))?;
    let key_bytes = base64::engine::general_purpose::STANDARD
        .decode(key_b64)
        .map_err(|_| s3s::s3_error!(InvalidArgument, "invalid SSE-C key"))?;
    if key_bytes.len() != 32 {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "SSE-C key must be 32 bytes"
        ));
    }

    // Validate key-MD5 — AWS requires this header for all SSE-C operations.
    let md5_b64 = headers
        .get(names[2])
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| s3s::s3_error!(InvalidArgument, "missing SSE-C customer key MD5"))?;
    {
        let client_md5 = base64::engine::general_purpose::STANDARD
            .decode(md5_b64)
            .map_err(|_| s3s::s3_error!(InvalidArgument, "invalid SSE-C key-MD5"))?;
        if client_md5.len() != 16 {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "SSE-C key MD5 must be 16 bytes"
            ));
        }
        let computed = md5::compute(&key_bytes);
        if !bool::from(subtle::ConstantTimeEq::ct_eq(
            client_md5.as_slice(),
            computed.as_ref(),
        )) {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "SSE-C key MD5 mismatch — key may be corrupted"
            ));
        }
    }

    let mut ok_arr = [0u8; 32];
    ok_arr.copy_from_slice(&key_bytes);
    Ok(Some(ValidatedSseCHeaders {
        key: crate::crypto::ObjectKey { bytes: ok_arr },
        key_md5: md5_b64.to_owned(),
    }))
}

fn extract_sse_c_headers(headers: &http::HeaderMap) -> S3Result<ValidatedSseCHeaders> {
    parse_sse_c_header_set(
        headers,
        NORMAL_SSE_C_HEADERS,
        &["x-amz-server-side-encryption"],
        true,
    )?
    .ok_or_else(|| s3s::s3_error!(InvalidArgument, "complete SSE-C headers are required"))
}

pub fn extract_sse_c_key(headers: &http::HeaderMap) -> S3Result<crate::crypto::ObjectKey> {
    Ok(extract_sse_c_headers(headers)?.key)
}

fn extract_copy_source_sse_c_headers(
    headers: &http::HeaderMap,
) -> S3Result<Option<ValidatedSseCHeaders>> {
    let mut forbidden = NORMAL_SSE_C_HEADERS.to_vec();
    forbidden.push("x-amz-server-side-encryption");
    parse_sse_c_header_set(headers, COPY_SOURCE_SSE_C_HEADERS, &forbidden, false)
}

fn invalid_pinning_argument(message: &str) -> s3s::S3Error {
    crate::error::AppError::InvalidPinningRequest(message.to_owned()).into()
}

fn single_control_header<'a>(
    headers: &'a http::HeaderMap,
    name: &'static str,
    duplicate_error: &'static str,
) -> S3Result<Option<&'a http::HeaderValue>> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(invalid_pinning_argument(duplicate_error));
    }
    Ok(first)
}

fn parse_publication_tags(headers: &http::HeaderMap) -> S3Result<Vec<ObjectTag>> {
    let Some(header) =
        single_control_header(headers, "x-amz-tagging", "duplicate x-amz-tagging header")?
    else {
        return Ok(Vec::new());
    };
    let value = header
        .to_str()
        .map_err(|_| invalid_pinning_argument("invalid x-amz-tagging header"))?;
    crate::zip::options::parse_authenticated_zip_tagging(value, false)
}

fn evaluate_publication_policy(
    state: &Arc<AppState>,
    bucket: &str,
    key: &str,
    tags: &[ObjectTag],
) -> S3Result<PublicationPolicy> {
    state
        .pinning
        .policy()
        .evaluate_publication(PublicationContext {
            bucket,
            key,
            tags,
            is_decompress_zip: false,
        })
        .map_err(crate::error::AppError::from)
        .map_err(s3s::S3Error::from)
}

pub(crate) fn principal_id<T>(state: &AppState, req: &S3Request<T>) -> S3Result<String> {
    crate::access::subject(state, req)?
        .map(str::to_owned)
        .ok_or_else(|| s3s::s3_error!(AccessDenied, "authenticated principal is required"))
}

fn capture_publication_decision(
    state: &Arc<AppState>,
    bucket: &str,
    key: &str,
    tags: &[ObjectTag],
    principal: &str,
    mutation_id: &str,
) -> S3Result<(PublicationPolicy, ExtensionDecision)> {
    state
        .pinning
        .policy()
        .evaluate_publication_decision(
            PublicationContext {
                bucket,
                key,
                tags,
                is_decompress_zip: false,
            },
            DecisionOrigin::new(principal, mutation_id),
        )
        .map_err(crate::error::AppError::from)
        .map_err(Into::into)
}

fn decided_publish<'a>(state: &'a AppState, decision: &'a ExtensionDecision) -> DecidedPublish<'a> {
    DecidedPublish {
        decision,
        config: state.pinning.effective_config(),
        mode: state.pinning.control_mode(),
        limits: state.pinning.provider_limits(),
    }
}

/// Only fixed, bounded ASCII codes may enter the public response. Called after commit.
pub(crate) fn pin_warning_headers(warning: Option<WarningCode>) -> http::HeaderMap {
    let mut headers = http::HeaderMap::new();
    if let Some(warning) = warning {
        headers.insert(
            "x-ipfs3-pin-warning",
            http::HeaderValue::from_static(warning.as_header_code()),
        );
    }
    headers
}

fn inherited_unexecuted_decision(
    state: &Arc<AppState>,
    bucket: &str,
    key: &str,
    tags: &[ObjectTag],
    inherited: (PinControl, Option<WarningCode>, bool),
    principal: &str,
    mutation_id: &str,
) -> S3Result<(PublicationPolicy, ExtensionDecision)> {
    let (control, warning, legacy_unknown) = inherited;
    // Do not interpret inherited reserved controls as a new application. Only
    // the destination's independent automatic policy may be evaluated.
    let ordinary: Vec<_> = tags
        .iter()
        .filter(|tag| !tag.key.starts_with("ipfs-s3:"))
        .cloned()
        .collect();
    let automatic = evaluate_publication_policy(state, bucket, key, &ordinary)?;
    let policy = PublicationPolicy {
        tags: tags.to_vec(),
        leases: automatic.leases,
    };
    let origin = DecisionOrigin::new(principal, mutation_id);
    let decision = if legacy_unknown {
        ExtensionDecision::capture_legacy_unknown(origin, control, &policy)
    } else {
        ExtensionDecision::capture(origin, DecisionEffect::Skipped, warning, control, &policy)
    }
    .map_err(invalid_pinning_argument)?;
    Ok((policy, decision))
}

fn copy_replacement_tags(headers: &http::HeaderMap) -> S3Result<Option<Vec<ObjectTag>>> {
    let directive_header = single_control_header(
        headers,
        "x-amz-tagging-directive",
        "duplicate x-amz-tagging-directive header",
    )?;
    let tagging =
        single_control_header(headers, "x-amz-tagging", "duplicate x-amz-tagging header")?;
    let directive = directive_header
        .map(|value| {
            value
                .to_str()
                .map_err(|_| invalid_pinning_argument("invalid tagging directive"))
        })
        .transpose()?
        .unwrap_or("COPY");

    match directive {
        "COPY" => {
            if tagging.is_some_and(|value| !value.as_bytes().is_empty()) {
                return Err(invalid_pinning_argument(
                    "x-amz-tagging must be empty when tagging directive is COPY",
                ));
            }
            Ok(None)
        }
        "REPLACE" => {
            let header = tagging.ok_or_else(|| {
                invalid_pinning_argument(
                    "x-amz-tagging is required when tagging directive is REPLACE",
                )
            })?;
            let value = header
                .to_str()
                .map_err(|_| invalid_pinning_argument("invalid x-amz-tagging header"))?;
            crate::pinning::tags::parse_tagging_header(value)
                .map(Some)
                .map_err(|_| invalid_pinning_argument("invalid x-amz-tagging header"))
        }
        _ => Err(invalid_pinning_argument("invalid tagging directive")),
    }
}

/// Convert stored JSON metadata back to a `Metadata` map for S3 responses.
fn restore_metadata(json: &Option<serde_json::Value>) -> Option<Metadata> {
    let obj = json.as_ref()?.as_object()?;
    let mut map = Metadata::new();
    for (k, v) in obj {
        if let Some(s) = v.as_str() {
            map.insert(k.clone(), s.to_string());
        }
    }
    if map.is_empty() { None } else { Some(map) }
}

struct ReadSelection {
    total: u64,
    start: u64,
    end: u64,
    parts_count: Option<i32>,
}

fn resolve_read_selection(
    obj: &object::Model,
    range: Option<&Range>,
    part_number: Option<i32>,
) -> S3Result<ReadSelection> {
    let total = u64::try_from(obj.size)
        .map_err(|_| s3s::s3_error!(InternalError, "negative stored object size"))?;
    let mut selection = ReadSelection {
        total,
        start: 0,
        end: total,
        parts_count: None,
    };
    if let Some(number) = part_number {
        if range.is_some() {
            return Err(s3s::s3_error!(
                InvalidRequest,
                "Range and partNumber cannot be combined"
            ));
        }
        if !(1..=10000).contains(&number) {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "partNumber must be between 1 and 10000"
            ));
        }
        if obj.multipart {
            let (start, end, count) =
                crate::store::multipart::layout::bounds(obj.metadata.as_ref(), total, number)?
                    .ok_or_else(|| s3s::s3_error!(InvalidRange, "requested part is unavailable"))?;
            selection.start = start;
            selection.end = end;
            selection.parts_count = Some(count);
        } else if number != 1 {
            return Err(s3s::s3_error!(
                InvalidRange,
                "requested part is unavailable"
            ));
        }
    } else if let Some(range) = range {
        let checked = range
            .check(total)
            .map_err(|_| s3s::s3_error!(InvalidRange, "range not satisfiable"))?;
        selection.start = checked.start;
        selection.end = checked.end;
    }
    Ok(selection)
}

struct AuthenticatedSseCObject {
    key: Arc<crate::crypto::ObjectKey>,
    key_md5: String,
    fingerprint: String,
}

enum CopySourceSseCAuthentication {
    StoredFingerprint(String),
    Legacy(ValidatedSseCHeaders),
}

pub(super) fn unwrap_stored_key(
    state: &AppState,
    wrapped: &str,
) -> S3Result<crate::crypto::ObjectKey> {
    // A stored SSE-S3 key failure is never a client authorization failure.
    state
        .master_key
        .unwrap(wrapped)
        .map_err(|_| s3s::s3_error!(InternalError, "internal error"))
}

fn verify_object_sse_c_fingerprint(
    state: &Arc<AppState>,
    fingerprint: &str,
    key: &crate::crypto::ObjectKey,
) -> S3Result<()> {
    let matches = state
        .master_key
        .verify_sse_c_key_fingerprint(fingerprint, key)?;
    if !matches {
        return Err(s3s::s3_error!(
            AccessDenied,
            "SSE-C customer key does not match object"
        ));
    }
    Ok(())
}

async fn authenticate_legacy_sse_c_plaintext(
    read_client: &crate::kubo::KuboClient,
    obj: &crate::store::entities::object::Model,
    key: Arc<crate::crypto::ObjectKey>,
) -> S3Result<()> {
    let cat = crate::kubo::cat::stream_cat(read_client, &obj.cid, None).await?;
    let decrypted = crate::crypto::chunker::decrypt_chunk_stream(cat, key);
    tokio::pin!(decrypted);
    let mut observed = 0_i64;
    while let Some(chunk) = decrypted.next().await {
        let chunk = chunk.map_err(|error| match error {
            crate::error::AppError::Crypto(_) => {
                s3s::s3_error!(AccessDenied, "SSE-C object authentication failed")
            }
            other => other.into(),
        })?;
        let len = i64::try_from(chunk.len())
            .map_err(|_| s3s::s3_error!(AccessDenied, "SSE-C object size mismatch"))?;
        observed = observed
            .checked_add(len)
            .ok_or_else(|| s3s::s3_error!(AccessDenied, "SSE-C object size mismatch"))?;
    }
    if observed == 0 || observed != obj.size {
        return Err(s3s::s3_error!(AccessDenied, "SSE-C object size mismatch"));
    }
    Ok(())
}

async fn authenticate_sse_c_object(
    state: &Arc<AppState>,
    obj: &crate::store::entities::object::Model,
    read_client: &crate::kubo::KuboClient,
    headers: ValidatedSseCHeaders,
) -> S3Result<AuthenticatedSseCObject> {
    if let Some(fingerprint) = obj.sse_c_key_fingerprint.as_deref() {
        verify_object_sse_c_fingerprint(state, fingerprint, &headers.key)?;
        return Ok(AuthenticatedSseCObject {
            key: Arc::new(headers.key),
            key_md5: headers.key_md5,
            fingerprint: fingerprint.to_owned(),
        });
    }

    let key = Arc::new(headers.key);
    authenticate_legacy_sse_c_plaintext(read_client, obj, key.clone()).await?;
    let candidate = state.master_key.sse_c_key_fingerprint(&key);
    let claimed =
        crate::store::object::claim_sse_c_key_fingerprint(state.store.db(), &obj.id, &candidate)
            .await?;
    let fingerprint = claimed.sse_c_key_fingerprint.ok_or_else(|| {
        s3s::s3_error!(
            InternalError,
            "verified legacy SSE-C object fingerprint was not persisted"
        )
    })?;
    verify_object_sse_c_fingerprint(state, &fingerprint, &key)?;

    Ok(AuthenticatedSseCObject {
        key,
        key_md5: headers.key_md5,
        fingerprint,
    })
}

fn encrypted_object_body<S>(
    cat: S,
    key: Arc<crate::crypto::ObjectKey>,
    range: Option<EncryptedRange>,
    authentication_error: &'static str,
) -> StreamingBlob
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + Sync + Unpin + 'static,
{
    use futures_util::TryStreamExt;

    let decrypted = match range {
        Some(range) => range.decrypt(cat, key).left_stream(),
        None => decrypt_chunk_stream(cat, key).right_stream(),
    };
    StreamingBlob::wrap(decrypted.map_err(move |err| match err {
        AppError::Crypto(_) => {
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, authentication_error)
        }
        _ => std::io::Error::other(crate::error::INTERNAL_STORAGE_BACKEND_ERROR),
    }))
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

fn object_access_context<'a>(
    action: Action,
    key: &'a str,
    version: Option<&'a str>,
) -> Context<'a> {
    Context {
        action,
        resource: Resource::Object(key),
        version,
        request_tags: None,
        existing_tags: None,
    }
}

fn check_object_policy(
    scope: &Scope<'_>,
    context: &Context<'_>,
    request_tags: Option<&[ObjectTag]>,
    existing_tags: Option<&[ObjectTag]>,
) -> AppResult<()> {
    if !scope.allows(&Context {
        request_tags,
        existing_tags,
        ..*context
    }) {
        return Err(object_policy_denied());
    }
    Ok(())
}

fn object_policy_denied() -> AppError {
    AppError::AccessDenied("Access Denied".to_owned())
}

fn object_version_selector(version_id: Option<&str>) -> AppResult<VersionSelector> {
    match version_id {
        Some(version) => PublicVersionId::parse_s3(version).map(VersionSelector::Exact),
        None => Ok(VersionSelector::Current),
    }
}

struct SelectedS3Object {
    object: object::Model,
    version_row_id: String,
    public_version_id: Option<String>,
    residency: crate::residency::ResolvedVersionResidency,
    read_client: crate::kubo::KuboClient,
    tags: Vec<ObjectTag>,
}

async fn select_s3_object(
    state: &Arc<AppState>,
    scope: &Scope<'_>,
    action: Action,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    copy_source_tags: bool,
) -> S3Result<SelectedS3Object> {
    let snapshot = select_snapshot(
        state.store.db(),
        scope,
        action,
        bucket,
        key,
        version_id,
        copy_source_tags,
    )
    .await?;
    resolve_selected(state, snapshot, version_id.is_none(), false).await
}

async fn select_snapshot(
    db: &impl sea_orm::ConnectionTrait,
    scope: &Scope<'_>,
    action: Action,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    include_tags: bool,
) -> S3Result<crate::store::object_version::ObjectReadSnapshot> {
    let context = object_access_context(action, key, version_id);
    let needs_existing_tags = match scope.decision(&context) {
        Decision::Allow => false,
        Decision::Deny => return Err(object_policy_denied().into()),
        Decision::NeedsExistingTags => true,
    };
    let selector = object_version_selector(version_id)?;
    let snapshot = if scope.bucket_exists() {
        crate::store::object_version::read_snapshot_projected(
            db,
            bucket,
            key,
            &selector,
            include_tags || needs_existing_tags,
        )
        .await
    } else {
        Err(AppError::NoSuchBucket(bucket.to_owned()))
    };
    if needs_existing_tags {
        match &snapshot {
            Ok(snapshot) => check_object_policy(scope, &context, None, Some(&snapshot.tags))?,
            Err(
                AppError::NoSuchBucket(_) | AppError::NoSuchKey(_) | AppError::NoSuchVersion { .. },
            ) => {
                check_object_policy(scope, &context, None, Some(&[]))?;
            }
            Err(_) => {}
        }
    }
    Ok(snapshot?)
}

async fn resolve_selected(
    state: &AppState,
    snapshot: crate::store::object_version::ObjectReadSnapshot,
    current: bool,
    preview: bool,
) -> S3Result<SelectedS3Object> {
    let resolved = snapshot.version;
    match resolved.kind {
        VersionKind::DeleteMarker => Err(AppError::DeleteMarker {
            version_id: resolved.public_version_id,
            created_at: resolved.created_at,
            current,
        }
        .into()),
        VersionKind::Object => {
            let object = resolved.object.ok_or_else(|| {
                s3s::s3_error!(InternalError, "object version index is missing its object")
            })?;
            let residency = snapshot.residency.ok_or_else(|| {
                s3s::s3_error!(InternalError, "object snapshot is missing its residency")
            })?;
            if residency.identity.object_id != object.id || residency.identity.cid != object.cid {
                return Err(s3s::s3_error!(
                    InternalError,
                    "selected object does not match its immutable version residency"
                ));
            }
            let clients = crate::residency::router::TierClients {
                hot: &state.kubo,
                cold: state.cold_kubo.as_ref(),
            };
            let read_client = if preview {
                clients.client_for_tier(residency.primary.tier)?.clone()
            } else {
                clients.resolve_read_source(&residency).await?
            };
            let public_version_id = (snapshot.versioning_state
                != BucketVersioningState::Unversioned)
                .then_some(resolved.public_version_id);
            Ok(SelectedS3Object {
                object,
                version_row_id: resolved.id,
                public_version_id,
                residency,
                read_client,
                tags: snapshot.tags,
            })
        }
    }
}

pub async fn put_object(
    state: &Arc<AppState>,
    req: S3Request<PutObjectInput>,
) -> S3Result<S3Response<PutObjectOutput>> {
    let condition = crate::store::pinning::publication::conditions::parse(
        &req.headers,
        req.input.if_match.as_ref(),
        req.input.if_none_match.as_ref(),
    )?;
    super::storage_class::require_standard_write(req.input.storage_class.as_ref())?;
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let content_type = req.input.content_type.clone();
    let db = state.store.db();
    let principal = access::subject(state, &req)?;
    if principal.is_none() && !access::anonymous_http(&req) {
        return Err(s3s::s3_error!(
            AccessDenied,
            "authenticated principal is required"
        ));
    }
    let tags = parse_publication_tags(&req.headers)?;
    if principal.is_none() && tags.iter().any(|tag| tag.key.starts_with("ipfs-s3:")) {
        return Err(object_policy_denied().into());
    }
    let (scope, incarnation) = access::put_bucket_scope(state, db, principal, bucket).await?;
    let scope = if principal.is_some() && access::has_zip_controls(&req.headers, &req.uri) {
        scope.without_public_grants()
    } else {
        scope
    };
    check_object_policy(
        &scope,
        &object_access_context(Action::PutObject, key, None),
        Some(&tags),
        None,
    )?;
    crate::zip::options::parse_authenticated_zip_controls(
        &req.headers,
        &crate::s3::query::decoded_query_pairs(&req.uri)?,
        &tags,
        false,
        state.pinning.zip_root_default(),
    )?;

    let incarnation =
        incarnation.ok_or_else(|| s3s::s3_error!(NoSuchBucket, "bucket not found: {}", bucket))?;
    let origin = principal.unwrap_or(access::ANONYMOUS_ORIGIN).to_owned();

    let enc_mode = determine_encryption_mode(&req.headers)?;
    let sse_c_headers = match enc_mode {
        EncryptionMode::SseC => Some(extract_sse_c_headers(&req.headers)?),
        EncryptionMode::None | EncryptionMode::SseS3 => None,
    };
    let metadata = properties::put(&req)?;
    let object_id = uuid::Uuid::new_v4().to_string();

    // Extract the body stream (Option<StreamingBlob>).
    let body = req
        .input
        .body
        .ok_or_else(|| s3s::s3_error!(IncompleteBody, "request body is missing"))?;

    let (policy, decision) =
        capture_publication_decision(state, bucket, key, &tags, &origin, &object_id)?;

    let (counter, count_handle) = ByteCounter::new();
    let stream = counter.wrap(body);
    let pin =
        state.pinning.effective_config().primary_pin_mode == crate::config::PrimaryPinMode::Sync;
    let (object_key, key_wrap, sse_c_key_fingerprint) = match enc_mode {
        EncryptionMode::None => (None, None, None),
        EncryptionMode::SseS3 => {
            let ok = state.master_key.generate_object_key();
            let wrapped = state.master_key.wrap(&ok)?;
            (Some(ok), Some(wrapped), None)
        }
        EncryptionMode::SseC => {
            let validated = sse_c_headers.expect("SSE-C headers validated before admission");
            let fingerprint = state.master_key.sse_c_key_fingerprint(&validated.key);
            (Some(validated.key), None, Some(fingerprint))
        }
    };
    let encrypted = object_key.is_some();
    let cid = if let Some(key) = object_key {
        let ciphertext =
            crate::crypto::chunker::encrypt_chunk_stream(Box::pin(stream), Arc::new(key));
        crate::kubo::add::stream_add_with_pin(&state.kubo, ciphertext, 1, pin).await?
    } else {
        crate::kubo::add::stream_add_with_pin(&state.kubo, stream, 1, pin).await?
    };
    let cid = if pin {
        crate::kubo::add::parse_added_cid(&cid)?;
        cid
    } else {
        crate::kubo::add::canonical_added_cid(&cid)?
    };
    let mut headers = put_object_ipfs_headers(&cid)?;
    let size = count_handle.load(Ordering::Relaxed) as i64;

    let object_created_at = chrono::Utc::now();
    let publication = PublicationRequest {
        object: PublicationObject::from_put(
            object_id,
            bucket,
            key,
            cid.clone(),
            size,
            content_type,
            metadata,
            encrypted,
            key_wrap,
            sse_c_key_fingerprint,
            object_created_at,
        ),
        tags: policy.tags.clone(),
        policy,
        object_target: PinTargetSpec {
            cid: cid.clone(),
            logical_size: size,
        },
    };
    let publication_result = crate::store::pinning::publication::publish_plain_put(
        &state.store,
        publication,
        incarnation,
        decided_publish(state, &decision),
        condition,
    )
    .await?;
    state
        .pinning
        .notify_put_committed(&cid, &decision.effective_intents);

    let server_side_encryption = if enc_mode == EncryptionMode::SseS3 {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    headers.extend(pin_warning_headers(decision.warning));
    Ok(S3Response::with_headers(
        PutObjectOutput {
            e_tag: Some(ETag::Strong(cid.clone())),
            server_side_encryption,
            version_id: publication_result.version_id,
            ..Default::default()
        },
        headers,
    ))
}

fn check_preconditions(
    obj: &object::Model,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
    read: bool,
) -> S3Result<()> {
    // HTTP dates have second precision, unlike the stored creation timestamp.
    let modified_after = |date: &Timestamp| {
        use chrono::SubsecRound as _;
        Timestamp::from(SystemTime::from(obj.created_at.trunc_subsecs(0))) > *date
    };
    let failed = match if_match {
        Some(condition) => condition
            .as_etag()
            .is_some_and(|tag| tag.as_strong() != Some(&obj.etag)),
        None => if_unmodified_since.is_some_and(modified_after),
    };
    if failed {
        return Err(s3s::s3_error!(PreconditionFailed));
    }
    let unchanged = match if_none_match {
        Some(condition) => condition
            .as_etag()
            .is_none_or(|tag| tag.value() == obj.etag),
        None => if_modified_since.is_some_and(|date| !modified_after(date)),
    };
    if !unchanged {
        return Ok(());
    }
    if !read {
        return Err(s3s::s3_error!(PreconditionFailed));
    }
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::ETAG,
        ETag::Strong(obj.etag.clone())
            .to_http_header()
            .map_err(|_| s3s::s3_error!(InternalError))?,
    );
    let date = obj
        .created_at
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    headers.insert(
        http::header::LAST_MODIFIED,
        date.parse().map_err(|_| s3s::s3_error!(InternalError))?,
    );
    if obj.encrypted && obj.key_wrap.is_none() {
        headers.insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
    }
    let mut response = s3s::s3_error!(NotModified);
    response.set_headers(headers);
    Err(response)
}

async fn get_object_scope<'a, T>(
    state: &'a AppState,
    req: &S3Request<T>,
    bucket: &str,
    expected_owner: Option<&str>,
) -> S3Result<Scope<'a>> {
    if let Some(expected) = expected_owner {
        let (scope, model) =
            access::existing_bucket_scope(state, state.store.db(), req, bucket).await?;
        if model.owner.as_deref() != Some(expected) {
            return Err(s3s::s3_error!(AccessDenied));
        }
        Ok(scope)
    } else {
        access::request_bucket_scope(state, req, bucket).await
    }
}

pub async fn get_object(
    state: &Arc<AppState>,
    req: S3Request<GetObjectInput>,
) -> S3Result<S3Response<GetObjectOutput>> {
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let mode = on_read::mode(&req)?;
    let scope = get_object_scope(
        state,
        &req,
        bucket,
        req.input.expected_bucket_owner.as_deref(),
    )
    .await?;
    let version = req.input.version_id.as_deref();
    let snapshot = select_snapshot(
        state.store.db(),
        &scope,
        Action::GetObject,
        bucket,
        key,
        version,
        mode.is_some(),
    )
    .await?;
    if mode.is_some() {
        recovery::authorize(&scope, key, version, &snapshot.tags, true)?;
    }
    let selected = resolve_selected(state, snapshot, version.is_none(), false).await?;
    let read_client = if mode.as_ref().is_some_and(|mode| mode.repair) {
        selected.read_client.with_local_reads_only()
    } else {
        selected.read_client
    };
    let obj = selected.object;
    let version_id = selected.public_version_id;
    let storage_class = StorageClass::from_static(selected.residency.storage_class.as_db_str());

    let has_range = req.input.range.is_some() || req.input.part_number.is_some();
    let is_sse_c = obj.encrypted && obj.key_wrap.is_none();
    let (sse_c_key, sse_customer_key_md5) = if is_sse_c {
        let auth = authenticate_sse_c_object(
            state,
            &obj,
            &read_client,
            extract_sse_c_headers(&req.headers)?,
        )
        .await?;
        (Some(auth.key), Some(auth.key_md5))
    } else {
        (None, None)
    };

    let props = properties::get(&req, &obj)?;
    check_preconditions(
        &obj,
        req.input.if_match.as_ref(),
        req.input.if_none_match.as_ref(),
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        true,
    )?;
    let selection = resolve_read_selection(&obj, req.input.range.as_ref(), req.input.part_number)?;
    let ReadSelection {
        start,
        end,
        parts_count,
        ..
    } = selection;

    const GATEWAY_HEADER: &str = "x-ipfs3-download-gateway";
    let preference = req
        .headers
        .get(GATEWAY_HEADER)
        .map(http::HeaderValue::as_bytes);
    let requested = match preference {
        Some(b"require" | b"prefer") => true,
        None | Some(b"proxy") => false,
        _ => {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "expected prefer, require or proxy for X-IPFS3-Download-Gateway"
            ));
        }
    };
    let vary = http::HeaderValue::from_static(
        "X-IPFS3-Download-Gateway, Authorization, X-Amz-Server-Side-Encryption-Customer-Key",
    );
    let customer_key = req
        .headers
        .contains_key("x-amz-server-side-encryption-customer-key");
    if let Some(redirect) = req
        .extensions
        .get::<Arc<crate::config::DownloadRedirectConfig>>()
        && preference != Some(b"proxy")
        && !props.requires_proxy()
        && req.input.part_number.is_none()
        && !obj.encrypted
        && selected.residency.storage_class == crate::residency::model::StorageClass::Standard
        && !customer_key
        && let Some(location) = redirect.location(
            bucket,
            key,
            access::subject(state, &req)?,
            &obj.cid,
            requested,
        )
    {
        let mut response = S3Response::new(GetObjectOutput::default());
        response
            .extensions
            .insert(crate::s3::http::DownloadLocation(
                location
                    .parse()
                    .map_err(|_| s3s::s3_error!(InternalError, "invalid redirect location"))?,
            ));
        response.headers.insert(http::header::VARY, vary);
        return Ok(response);
    }
    if preference == Some(b"require") {
        let mut error = s3s::S3Error::with_message(
            s3s::S3ErrorCode::Custom("NotAcceptable".into()),
            "IPFS gateway download is not available for this request",
        );
        error.set_status_code(http::StatusCode::NOT_ACCEPTABLE);
        return Err(error);
    }

    let body = read_object_body(
        state,
        &obj,
        &read_client,
        sse_c_key,
        &selection,
        has_range,
        mode.map(|mode| mode.bind(state, bucket, key, version.is_none(), selected.residency)),
    )
    .await?;
    let body = match req.extensions.get::<DownloadBudget>() {
        Some(budget) => budget.wrap(body),
        None => body,
    };
    let content_length = end.saturating_sub(start) as i64;
    let content_range = if has_range && start < end {
        Some(format!(
            "bytes {}-{}/{}",
            start,
            end.saturating_sub(1),
            obj.size
        ))
    } else {
        None
    };

    let server_side_encryption = if obj.encrypted && obj.key_wrap.is_some() {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    let mut response = S3Response::new(GetObjectOutput {
        body: Some(body),
        content_length: Some(content_length),
        e_tag: Some(ETag::Strong(obj.etag.clone())),
        last_modified: Some(Timestamp::from(SystemTime::from(obj.created_at))),
        content_range,
        parts_count,
        server_side_encryption,
        sse_customer_algorithm: is_sse_c.then(|| "AES256".to_owned()),
        sse_customer_key_md5,
        metadata: restore_metadata(&obj.metadata),
        version_id,
        storage_class: Some(storage_class),
        ..props.into()
    });
    if customer_key {
        response.headers.insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
    } else {
        response.headers.insert(http::header::VARY, vary);
    }
    Ok(response)
}

async fn read_object_body(
    state: &AppState,
    obj: &object::Model,
    client: &crate::kubo::KuboClient,
    sse_c_key: Option<Arc<crate::crypto::ObjectKey>>,
    selection: &ReadSelection,
    has_range: bool,
    recovery: Option<Box<on_read::Recovery>>,
) -> S3Result<StreamingBlob> {
    let ReadSelection {
        total, start, end, ..
    } = *selection;
    let body = if has_range && start == end {
        StreamingBlob::from(s3s::Body::empty())
    } else if obj.encrypted {
        let (key, authentication_error) = if let Some(wrapped) = obj.key_wrap.as_ref() {
            (
                Arc::new(unwrap_stored_key(state, wrapped)?),
                "decryption failed",
            )
        } else {
            (
                sse_c_key.expect("authenticated SSE-C object key"),
                "SSE-C object authentication failed",
            )
        };
        let range = has_range.then(|| EncryptedRange::new(total, start, end));
        let bounds = range.as_ref().map(EncryptedRange::ciphertext_bounds);
        let cat = on_read::cat(client, &obj.cid, bounds, recovery.as_deref()).await?;
        encrypted_object_body(cat, key, range, authentication_error)
    } else {
        let bounds = has_range.then_some((start, end));
        StreamingBlob::wrap(on_read::cat(client, &obj.cid, bounds, recovery.as_deref()).await?)
    };
    super::object_body::finish_get_body(body, end - start, recovery).await
}

pub async fn head_object(
    state: &Arc<AppState>,
    req: S3Request<HeadObjectInput>,
) -> S3Result<S3Response<HeadObjectOutput>> {
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let selected = select_s3_object(
        state,
        &access::request_bucket_scope(state, &req, bucket).await?,
        Action::HeadObject,
        bucket,
        key,
        req.input.version_id.as_deref(),
        false,
    )
    .await?;
    let obj = selected.object;
    let version_id = selected.public_version_id;
    let storage_class = StorageClass::from_static(selected.residency.storage_class.as_db_str());
    let sse_c_auth = if obj.encrypted && obj.key_wrap.is_none() {
        Some(
            authenticate_sse_c_object(
                state,
                &obj,
                &selected.read_client,
                extract_sse_c_headers(&req.headers)?,
            )
            .await?,
        )
    } else {
        None
    };
    let props = properties::head(&req, &obj)?;
    check_preconditions(
        &obj,
        req.input.if_match.as_ref(),
        req.input.if_none_match.as_ref(),
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        true,
    )?;
    let selection = resolve_read_selection(&obj, req.input.range.as_ref(), req.input.part_number)?;
    let selected_length = (selection.end - selection.start) as i64;

    let server_side_encryption = if obj.encrypted && obj.key_wrap.is_some() {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    Ok(S3Response::new(HeadObjectOutput {
        content_length: Some(selected_length),
        parts_count: selection.parts_count,
        e_tag: Some(ETag::Strong(obj.etag.clone())),
        last_modified: Some(Timestamp::from(SystemTime::from(obj.created_at))),
        server_side_encryption,
        sse_customer_algorithm: sse_c_auth.as_ref().map(|_| "AES256".to_owned()),
        sse_customer_key_md5: sse_c_auth.map(|auth| auth.key_md5),
        metadata: restore_metadata(&obj.metadata),
        version_id,
        storage_class: Some(storage_class),
        ..props.into()
    }))
}

async fn delete_object_item(
    db: &sea_orm::DatabaseConnection,
    scope: &Scope<'_>,
    (bucket, key): (&str, &str),
    version_id: Option<&str>,
    selector: VersionSelector,
) -> AppResult<crate::store::object_version::DeleteVersionResult> {
    let context = object_access_context(Action::DeleteObject, key, version_id);
    let authorize_tags = match scope.decision(&context) {
        Decision::Allow => None,
        Decision::Deny => return Err(object_policy_denied()),
        Decision::NeedsExistingTags => {
            Some(|tags: &[ObjectTag]| check_object_policy(scope, &context, None, Some(tags)))
        }
    };
    crate::store::pinning::publication::delete_version_with_admission(
        db,
        bucket,
        key,
        selector,
        authorize_tags,
        chrono::Utc::now(),
    )
    .await
}

pub async fn delete_object(
    state: &Arc<AppState>,
    req: S3Request<DeleteObjectInput>,
) -> S3Result<S3Response<DeleteObjectOutput>> {
    let principal = principal_id(state, &req)?;
    let DeleteObjectInput {
        bucket,
        key,
        version_id,
        ..
    } = &req.input;
    let version_id = version_id.as_deref();
    let selector = object_version_selector(version_id)?;
    let db = state.store.db();
    let scope = access::bucket_scope(state, db, Some(&principal), bucket).await?;
    if !scope.bucket_exists() {
        return Err(AppError::NoSuchBucket(bucket.to_owned()).into());
    }
    let result = delete_object_item(db, &scope, (bucket, key), version_id, selector).await?;
    Ok(S3Response::new(DeleteObjectOutput {
        delete_marker: (result.created_delete_marker || result.deleted_delete_marker)
            .then_some(true),
        version_id: result.version_id,
        ..Default::default()
    }))
}

fn delete_objects_item_error(error: &AppError) -> (String, String) {
    match error {
        AppError::AccessDenied(_) => ("AccessDenied".to_owned(), "Access Denied".to_owned()),
        AppError::NoSuchVersion { .. } => {
            ("NoSuchVersion".to_owned(), "version not found".to_owned())
        }
        AppError::InvalidArgument(_) => ("InvalidArgument".to_owned(), error.to_string()),
        AppError::StaleContentMutation => (
            "OperationAborted".to_owned(),
            "content mutation was superseded by a newer operation".to_owned(),
        ),
        _ => (
            "InternalError".to_owned(),
            "failed to delete object".to_owned(),
        ),
    }
}

fn log_delete_objects_item_failure(operation: &'static str, error: &AppError) {
    let failure_class = match error {
        AppError::Database(_) => "database",
        AppError::StaleContentMutation => "stale_content_mutation",
        AppError::InvalidArgument(_) => "invalid_argument",
        AppError::NoSuchVersion { .. } => "no_such_version",
        AppError::KuboRpc { .. } | AppError::Tier(_) => "storage_backend",
        _ => "internal",
    };
    tracing::error!(operation, failure_class, "delete objects item failed");
}

pub async fn delete_objects(
    state: &Arc<AppState>,
    req: S3Request<DeleteObjectsInput>,
) -> S3Result<S3Response<DeleteObjectsOutput>> {
    let DeleteObjectsInput { bucket, delete, .. } = &req.input;
    if delete.objects.len() > 1000 {
        return Err(s3s::s3_error!(
            MalformedXML,
            "DeleteObjects accepts at most 1000 object identifiers"
        ));
    }
    let principal = principal_id(state, &req)?;
    let db = state.store.db();
    let scope = access::bucket_scope(state, db, Some(&principal), bucket).await?;
    if !scope.bucket_exists() {
        return Err(s3s::s3_error!(NoSuchBucket, "bucket not found: {}", bucket));
    }
    let quiet = delete.quiet.unwrap_or(false);
    let mut deleted = Vec::new();
    let mut errors = Vec::new();

    for object in &delete.objects {
        let key = &object.key;
        let incoming_version_id = &object.version_id;
        let version_id = incoming_version_id.as_deref();
        let result = match object_version_selector(version_id) {
            Ok(selector) => {
                delete_object_item(db, &scope, (bucket, key), version_id, selector).await
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(result) if !quiet => {
                let exact_version_id = incoming_version_id.clone();
                let delete_marker_version_id = if result.created_delete_marker {
                    result.version_id.clone()
                } else if result.deleted_delete_marker {
                    exact_version_id.clone()
                } else {
                    None
                };
                deleted.push(DeletedObject {
                    key: Some(key.clone()),
                    version_id: exact_version_id,
                    delete_marker: (result.created_delete_marker || result.deleted_delete_marker)
                        .then_some(true),
                    delete_marker_version_id,
                });
            }
            Ok(_) => {}
            Err(error) => {
                if !matches!(
                    error,
                    AppError::AccessDenied(_) | AppError::InvalidArgument(_)
                ) {
                    log_delete_objects_item_failure("delete", &error);
                }
                let (code, message) = delete_objects_item_error(&error);
                errors.push(Error {
                    code: Some(code),
                    key: Some(key.clone()),
                    message: Some(message),
                    version_id: incoming_version_id.clone(),
                });
            }
        }
    }

    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: (!quiet && !deleted.is_empty()).then_some(deleted),
        errors: (!errors.is_empty()).then_some(errors),
        request_charged: None,
    }))
}

pub async fn copy_object(
    state: &Arc<AppState>,
    req: S3Request<CopyObjectInput>,
) -> S3Result<S3Response<CopyObjectOutput>> {
    super::storage_class::require_standard_write(req.input.storage_class.as_ref())?;
    let dst_bucket = &req.input.bucket;
    let dst_key = &req.input.key;
    let db = state.store.db();
    let principal = principal_id(state, &req)?;
    let replacement_tags = copy_replacement_tags(&req.headers)?;
    let dst_scope = access::bucket_scope(state, db, Some(&principal), dst_bucket).await?;
    check_object_policy(
        &dst_scope,
        &object_access_context(Action::CopyObject, dst_key, None),
        replacement_tags.as_deref(),
        None,
    )?;

    let (src_bucket, src_key, src_version_id) = match req.input.copy_source {
        CopySource::Bucket {
            ref bucket,
            ref key,
            ref version_id,
        } => (
            bucket.to_string(),
            key.to_string(),
            version_id.as_deref().map(str::to_owned),
        ),
        _ => {
            return Err(s3s::s3_error!(InvalidArgument, "unsupported copy source"));
        }
    };

    let src_scope;
    let src_scope = if &src_bucket == dst_bucket {
        &dst_scope
    } else {
        src_scope = access::bucket_scope(state, db, Some(&principal), &src_bucket).await?;
        &src_scope
    };
    let inherit_tags = replacement_tags.is_none();
    let selected_source = select_s3_object(
        state,
        src_scope,
        Action::GetObject,
        &src_bucket,
        &src_key,
        src_version_id.as_deref(),
        inherit_tags,
    )
    .await?;
    let (content_type, metadata) = properties::copy(&req, &selected_source.object)?;
    let mut plan = prepare_copy(
        state,
        selected_source,
        (dst_bucket, dst_key),
        &dst_scope,
        &principal,
        &req.headers,
        replacement_tags,
    )
    .await?;
    let mutation_guard = crate::store::import::ownership::admit_content_mutation_with_id(
        db,
        dst_bucket,
        dst_key,
        &plan.decision.origin.request_id,
        None,
        crate::import::SupersedeReason::CopyObject,
        chrono::Utc::now(),
    )
    .await?;

    crate::store::import::ownership::run_mutation(db, &mutation_guard.clone(), |lease| async move {
        let (publication, hot_receipt) = plan.transfer(state, (dst_bucket, dst_key), content_type, metadata).await?;
        let has_pin_intent = !publication.policy.leases.is_empty();
        let object_created_at = publication.object.created_at;
        let decision = &plan.decision;
        let publication_result = match hot_receipt {
            Some(receipt) => lease.commit(crate::store::pinning::publication::publish_decided_standard_object_with_hot_receipt(
                db, publication, mutation_guard, receipt, decided_publish(state, decision),
            )).await?,
            None => lease.commit(crate::store::pinning::publication::publish_decided_standard_object(
                db, publication, mutation_guard, decided_publish(state, decision),
            )).await?,
        };
        if has_pin_intent {
            state.pinning.notify_pin_work();
        }
        Ok(S3Response::with_headers(CopyObjectOutput {
            copy_object_result: Some(CopyObjectResult {
                e_tag: Some(ETag::Strong(plan.source.object.etag)),
                last_modified: Some(Timestamp::from(SystemTime::from(object_created_at))),
                ..Default::default()
            }),
            copy_source_version_id: plan.source.public_version_id,
            version_id: publication_result.version_id,
            ..Default::default()
        }, pin_warning_headers(decision.warning)))
    }).await
}

struct CopyPlan {
    source: SelectedS3Object,
    authentication: Option<CopySourceSseCAuthentication>,
    policy: PublicationPolicy,
    decision: ExtensionDecision,
}

async fn prepare_copy(
    state: &Arc<AppState>,
    mut selected_source: SelectedS3Object,
    (dst_bucket, dst_key): (&str, &str),
    dst_scope: &Scope<'_>,
    principal: &str,
    headers: &http::HeaderMap,
    replacement_tags: Option<Vec<ObjectTag>>,
) -> S3Result<CopyPlan> {
    let db = state.store.db();
    let inherit_tags = replacement_tags.is_none();
    let source_decision = if inherit_tags {
        let decision =
            crate::store::pinning::decision::read_for_version(db, &selected_source.version_row_id)
                .await?;
        if let Some(decision) = &decision {
            decision
                .replay_policy(selected_source.tags.clone())
                .map_err(invalid_pinning_argument)?;
        }
        decision
    } else {
        None
    };
    let src_obj = &selected_source.object;
    let tags = replacement_tags.unwrap_or_else(|| std::mem::take(&mut selected_source.tags));
    // Absent source decisions are unknown: validate raw controls but do not
    // interpret them as fresh manual requests under the destination policy.
    let legacy_control = if inherit_tags && source_decision.is_none() {
        Some(
            PinControl::from_tags(&tags)
                .map_err(|_| invalid_pinning_argument("invalid inherited pin control"))?,
        )
    } else {
        None
    };

    if !dst_scope.bucket_exists() {
        return Err(s3s::s3_error!(
            NoSuchBucket,
            "bucket not found: {}",
            dst_bucket
        ));
    }

    let source_sse_c_headers = extract_copy_source_sse_c_headers(headers)?;
    let source_sse_c_authentication = if src_obj.encrypted && src_obj.key_wrap.is_none() {
        let headers = source_sse_c_headers.ok_or_else(|| {
            s3s::s3_error!(
                InvalidArgument,
                "complete copy-source SSE-C headers are required"
            )
        })?;
        if let Some(fingerprint) = src_obj.sse_c_key_fingerprint.as_deref() {
            verify_object_sse_c_fingerprint(state, fingerprint, &headers.key)?;
            Some(CopySourceSseCAuthentication::StoredFingerprint(
                fingerprint.to_owned(),
            ))
        } else {
            Some(CopySourceSseCAuthentication::Legacy(headers))
        }
    } else {
        if source_sse_c_headers.is_some() {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "copy-source SSE-C headers were provided for a non-SSE-C object"
            ));
        }
        None
    };

    let inherited = if inherit_tags {
        match source_decision.as_ref() {
            Some(decision)
                if decision.effect == DecisionEffect::Skipped || decision.legacy_unknown =>
            {
                Some((
                    decision.control.clone(),
                    decision.warning,
                    decision.legacy_unknown,
                ))
            }
            None => legacy_control
                .filter(|control| !matches!(control, PinControl::Absent))
                .map(|control| (control, None, true)),
            _ => None,
        }
    } else {
        None
    };
    let mutation_id = uuid::Uuid::new_v4().to_string();
    let (policy, decision) = match inherited {
        Some(inherited) => inherited_unexecuted_decision(
            state,
            dst_bucket,
            dst_key,
            &tags,
            inherited,
            principal,
            &mutation_id,
        ),
        None => {
            capture_publication_decision(state, dst_bucket, dst_key, &tags, principal, &mutation_id)
        }
    }?;

    Ok(CopyPlan {
        source: selected_source,
        authentication: source_sse_c_authentication,
        policy,
        decision,
    })
}

impl CopyPlan {
    async fn transfer(
        &mut self,
        state: &Arc<AppState>,
        (dst_bucket, dst_key): (&str, &str),
        content_type: Option<String>,
        metadata: Option<serde_json::Value>,
    ) -> S3Result<(
        PublicationRequest,
        Option<crate::kubo::LocalResidencyVerificationReceipt>,
    )> {
        let selected_source = &self.source;
        let src_obj = &selected_source.object;
        let verified_source_fingerprint = match self.authentication.take() {
            Some(CopySourceSseCAuthentication::StoredFingerprint(fingerprint)) => Some(fingerprint),
            Some(CopySourceSseCAuthentication::Legacy(headers)) => Some(
                authenticate_sse_c_object(state, src_obj, &selected_source.read_client, headers)
                    .await?
                    .fingerprint,
            ),
            None => None,
        };

        let hot_receipt = match selected_source.residency.primary.tier {
            crate::residency::KuboTier::Hot => {
                // The source is already local to the publication tier. Re-pin its
                // content-addressed root before creating the independent owner.
                crate::kubo::pin::pin_add(&state.kubo, &src_obj.cid).await?;
                None
            }
            crate::residency::KuboTier::Cold => {
                // A hot pin request is not a transport primitive: the hot node may
                // be deliberately disconnected from cold. Copy and verify the
                // exact encrypted/plain DAG before publishing a STANDARD owner.
                Some(
                    crate::kubo::tier_copy::stream_copy_verified(
                        &selected_source.read_client,
                        &state.kubo,
                        &src_obj.cid,
                        selected_source.residency.physical.node_identity.as_deref(),
                        None,
                        &tokio_util::sync::CancellationToken::new(),
                    )
                    .await?,
                )
            }
        };

        let new_id = uuid::Uuid::new_v4().to_string();
        let object_created_at = chrono::Utc::now();
        let mut object = PublicationObject::from_put(
            new_id,
            dst_bucket,
            dst_key,
            src_obj.cid.clone(),
            src_obj.size,
            content_type,
            metadata,
            src_obj.encrypted,
            src_obj.key_wrap.clone(),
            verified_source_fingerprint,
            object_created_at,
        );
        object.multipart = src_obj.multipart;
        let publication = PublicationRequest {
            object,
            tags: self.policy.tags.clone(),
            policy: self.policy.clone(),
            object_target: PinTargetSpec {
                cid: src_obj.cid.clone(),
                logical_size: src_obj.size,
            },
        };
        Ok((publication, hot_receipt))
    }
}

use crate::store::object::ListingObject;

pub(crate) mod directory_cid;

struct ListingRequest<'a> {
    bucket: &'a str,
    prefix: &'a str,
    delimiter: Option<&'a str>,
    cursor: Option<&'a str>,
    max_keys: usize,
}

#[derive(Clone, Debug)]
enum ListingEntry {
    Object(ListingObject),
    CommonPrefix {
        prefix: String,
        continuation_key: String,
    },
}

#[derive(Clone, Debug)]
struct ListingPage {
    entries: Vec<ListingEntry>,
    is_truncated: bool,
    next_cursor: Option<String>,
}

pub(crate) fn normalized_max_keys(value: Option<i32>) -> usize {
    value.unwrap_or(1000).clamp(1, 1000) as usize
}

async fn build_listing_page<C: sea_orm::ConnectionTrait>(
    db: &C,
    request: ListingRequest<'_>,
) -> S3Result<ListingPage> {
    let mut cursor = request
        .cursor
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let prefix_filter = (!request.prefix.is_empty()).then_some(request.prefix);
    let delimiter = request.delimiter.filter(|value| !value.is_empty());
    // Flat pages need only one lookahead row. Delimiter pages can consume many
    // rows into one prefix, so retain larger batches for those scans.
    let batch_limit = if delimiter.is_some() {
        (request.max_keys as u64 + 1).max(1000)
    } else {
        request.max_keys as u64 + 1
    };
    let mut builder = ListingPageBuilder::new(request.prefix, delimiter, request.max_keys);

    'paging: loop {
        let rows = crate::store::object::list(
            db,
            request.bucket,
            prefix_filter,
            cursor.as_deref(),
            batch_limit,
        )
        .await?;
        let exhausted = rows.len() < batch_limit as usize;

        for row in rows {
            let row_key = row.key.clone();
            if builder.push_row(row) == PushListEntryResult::PageComplete {
                break 'paging;
            }
            cursor = Some(row_key);
        }

        if exhausted {
            break;
        }
    }

    Ok(builder.finish())
}

fn rfc3986_url_encode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[(byte >> 4) as usize]));
            encoded.push(char::from(HEX[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

pub(crate) fn url_encoding_requested(encoding_type: Option<&EncodingType>) -> bool {
    encoding_type.is_some_and(|encoding_type| encoding_type.as_str() == EncodingType::URL)
}

pub(crate) fn project_listing_field(value: &str, url_encode: bool) -> String {
    if url_encode {
        rfc3986_url_encode(value)
    } else {
        value.to_owned()
    }
}

pub(crate) fn project_optional_listing_field(
    value: Option<String>,
    url_encode: bool,
) -> Option<String> {
    value.map(|value| project_listing_field(&value, url_encode))
}

async fn listing_page_in_snapshot<C: sea_orm::ConnectionTrait>(
    db: &C,
    request: ListingRequest<'_>,
    url_encode: bool,
) -> S3Result<(ListingPage, Vec<Object>, Vec<CommonPrefix>)> {
    let page = build_listing_page(db, request).await?;
    let (contents, prefixes) = listing_dtos(db, &page.entries, url_encode).await?;
    Ok((page, contents, prefixes))
}

async fn listing_dtos<C: sea_orm::ConnectionTrait>(
    db: &C,
    entries: &[ListingEntry],
    url_encode: bool,
) -> S3Result<(Vec<Object>, Vec<CommonPrefix>)> {
    let objects = entries
        .iter()
        .filter_map(|entry| match entry {
            ListingEntry::Object(model) => Some(super::storage_class::ObjectIdentity {
                id: &model.id,
                bucket: &model.bucket,
                key: &model.key,
                cid: &model.cid,
            }),
            ListingEntry::CommonPrefix { .. } => None,
        })
        .collect::<Vec<_>>();
    let classes = super::storage_class::classes_in_snapshot(db, &objects).await?;
    Ok(listing_fields(entries, url_encode, &classes))
}

fn listing_fields(
    entries: &[ListingEntry],
    url_encode: bool,
    classes: &HashMap<String, crate::residency::StorageClass>,
) -> (Vec<Object>, Vec<CommonPrefix>) {
    let mut contents = Vec::new();
    let mut common_prefixes = Vec::new();

    for entry in entries {
        match entry {
            ListingEntry::Object(model) => contents.push(Object {
                key: Some(project_listing_field(&model.key, url_encode)),
                size: Some(model.size),
                e_tag: Some(ETag::Strong(model.etag.clone())),
                last_modified: Some(Timestamp::from(SystemTime::from(model.created_at))),
                storage_class: Some(ObjectStorageClass::from_static(
                    classes[&model.id].as_db_str(),
                )),
                ..Default::default()
            }),
            ListingEntry::CommonPrefix { prefix, .. } => common_prefixes.push(CommonPrefix {
                prefix: Some(project_listing_field(prefix, url_encode)),
            }),
        }
    }

    (contents, common_prefixes)
}

pub async fn list_objects(
    state: &Arc<AppState>,
    req: S3Request<ListObjectsInput>,
) -> S3Result<S3Response<ListObjectsOutput>> {
    let bucket = req.input.bucket.clone();
    let prefix = req.input.prefix.clone();
    let delimiter = req.input.delimiter.clone();
    let marker = req.input.marker.clone();
    let encoding_type = req.input.encoding_type.clone();
    let url_encode = url_encoding_requested(encoding_type.as_ref());
    let max_keys = normalized_max_keys(req.input.max_keys);
    let txn = super::storage_class::begin_read_snapshot(state.store.db()).await?;
    if !crate::store::bucket::exists(&txn, &bucket).await? {
        return Err(s3s::s3_error!(NoSuchBucket, "bucket not found: {}", bucket));
    }
    let (page, contents, common_prefixes) = listing_page_in_snapshot(
        &txn,
        ListingRequest {
            bucket: &bucket,
            prefix: prefix.as_deref().unwrap_or(""),
            delimiter: delimiter.as_deref(),
            cursor: marker.as_deref(),
            max_keys,
        },
        url_encode,
    )
    .await?;
    txn.commit().await.map_err(crate::error::AppError::from)?;
    let next_marker = page
        .is_truncated
        .then(|| page.next_cursor.clone())
        .flatten();

    Ok(S3Response::new(ListObjectsOutput {
        name: Some(bucket),
        prefix: Some(project_listing_field(
            &prefix.unwrap_or_default(),
            url_encode,
        )),
        marker: project_optional_listing_field(marker, url_encode),
        max_keys: Some(max_keys as i32),
        is_truncated: Some(page.is_truncated),
        contents: Some(contents),
        common_prefixes: (!common_prefixes.is_empty()).then_some(common_prefixes),
        delimiter: project_optional_listing_field(delimiter, url_encode),
        next_marker: project_optional_listing_field(next_marker, url_encode),
        encoding_type,
        request_charged: None,
    }))
}

pub async fn list_objects_v2(
    state: &Arc<AppState>,
    req: S3Request<ListObjectsV2Input>,
) -> S3Result<S3Response<ListObjectsV2Output>> {
    let bucket = req.input.bucket.clone();
    let prefix = req.input.prefix.clone();
    let delimiter = req.input.delimiter.clone();
    let encoding_type = req.input.encoding_type.clone();
    let url_encode = url_encoding_requested(encoding_type.as_ref());
    let start_after = req.input.start_after.clone();
    let continuation_token = req.input.continuation_token.clone();
    let max_keys = normalized_max_keys(req.input.max_keys);
    let cursor = continuation_token
        .as_deref()
        .filter(|value| !value.is_empty())
        .or_else(|| start_after.as_deref().filter(|value| !value.is_empty()));
    let txn = super::storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, _) = access::existing_bucket_scope(state, &txn, &req, &bucket).await?;
    let listing = ListingRequest {
        bucket: &bucket,
        prefix: prefix.as_deref().unwrap_or(""),
        delimiter: delimiter.as_deref(),
        cursor,
        max_keys,
    };
    access::authorize_scope(
        &scope,
        Action::ListObjectsV2,
        Resource::Prefix(listing.prefix),
    )?;
    let mut manifest = None;
    let (page, contents, common_prefixes) = if directory_cid::requested(&req)? {
        let (page, files, classes) = directory_cid::snapshot(&txn, listing, &scope).await?;
        manifest = Some(files);
        let (contents, prefixes) = listing_fields(&page.entries, url_encode, &classes);
        (page, contents, prefixes)
    } else {
        listing_page_in_snapshot(&txn, listing, url_encode).await?
    };
    txn.commit().await.map_err(crate::error::AppError::from)?;

    let mut response = S3Response::new(ListObjectsV2Output {
        contents: Some(contents),
        common_prefixes: (!common_prefixes.is_empty()).then_some(common_prefixes),
        is_truncated: Some(page.is_truncated),
        continuation_token,
        next_continuation_token: page.next_cursor,
        key_count: Some(page.entries.len() as i32),
        max_keys: Some(max_keys as i32),
        name: Some(bucket),
        prefix: Some(project_listing_field(
            &prefix.unwrap_or_default(),
            url_encode,
        )),
        delimiter: project_optional_listing_field(delimiter, url_encode),
        encoding_type,
        start_after: project_optional_listing_field(start_after, url_encode),
        ..Default::default()
    });
    if let Some(files) = manifest {
        response.headers.insert(
            "x-ipfs3-directory-cid",
            http::HeaderValue::from_str(
                &directory_cid::build_cid(&state.kubo, &files)
                    .await?
                    .to_string(),
            )
            .expect("CID is an ASCII header value"),
        );
    }
    Ok(response)
}

/// Determine the common prefix for `key` under `prefix` and `delimiter`.
///
/// Returns `None` when there is no delimiter, when the key does not start with
/// `prefix`, or when the remaining suffix contains no delimiter.
pub(super) fn common_prefix_for_key(
    key: &str,
    prefix: &str,
    delimiter: Option<&str>,
) -> Option<String> {
    let delimiter = delimiter.filter(|value| !value.is_empty())?;
    let rest = key.strip_prefix(prefix)?;
    let index = rest.find(delimiter)?;
    Some(format!("{}{}", prefix, &rest[..index + delimiter.len()]))
}

/// Result of pushing a row into the page builder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PushListEntryResult {
    /// The row was consumed (added or merged) and the page can accept more.
    Continue,
    /// The row was not added because the page is full.
    PageComplete,
}

struct ListingPageBuilder {
    prefix: String,
    delimiter: Option<String>,
    max_keys: usize,
    entries: Vec<ListingEntry>,
    common_prefix_positions: HashMap<String, usize>,
    last_consumed_key: Option<String>,
    is_truncated: bool,
}

impl ListingPageBuilder {
    fn new(prefix: &str, delimiter: Option<&str>, max_keys: usize) -> Self {
        Self {
            prefix: prefix.to_owned(),
            delimiter: delimiter.map(str::to_owned),
            max_keys,
            entries: Vec::new(),
            common_prefix_positions: HashMap::new(),
            last_consumed_key: None,
            is_truncated: false,
        }
    }

    fn push_row(&mut self, row: ListingObject) -> PushListEntryResult {
        let key = row.key.clone();

        if let Some(common_prefix) =
            common_prefix_for_key(&key, &self.prefix, self.delimiter.as_deref())
        {
            if let Some(&position) = self.common_prefix_positions.get(&common_prefix) {
                if let ListingEntry::CommonPrefix {
                    ref mut continuation_key,
                    ..
                } = self.entries[position]
                {
                    *continuation_key = key.clone();
                }
                self.last_consumed_key = Some(key);
                return PushListEntryResult::Continue;
            }

            if self.entries.len() >= self.max_keys {
                self.is_truncated = true;
                return PushListEntryResult::PageComplete;
            }

            let position = self.entries.len();
            self.entries.push(ListingEntry::CommonPrefix {
                prefix: common_prefix.clone(),
                continuation_key: key.clone(),
            });
            self.common_prefix_positions.insert(common_prefix, position);
            self.last_consumed_key = Some(key);
            return PushListEntryResult::Continue;
        }

        if self.entries.len() >= self.max_keys {
            self.is_truncated = true;
            return PushListEntryResult::PageComplete;
        }

        self.entries.push(ListingEntry::Object(row));
        self.last_consumed_key = Some(key);
        PushListEntryResult::Continue
    }

    fn finish(mut self) -> ListingPage {
        let next_cursor = if self.is_truncated {
            self.last_consumed_key.take()
        } else {
            None
        };
        ListingPage {
            entries: self.entries,
            is_truncated: self.is_truncated,
            next_cursor,
        }
    }
}

#[cfg(test)]
impl ListingPage {
    fn object_keys(&self) -> Vec<&str> {
        self.entries
            .iter()
            .filter_map(|entry| match entry {
                ListingEntry::Object(model) => Some(model.key.as_str()),
                ListingEntry::CommonPrefix { .. } => None,
            })
            .collect()
    }

    fn common_prefixes(&self) -> Vec<&str> {
        self.entries
            .iter()
            .filter_map(|entry| match entry {
                ListingEntry::Object(_) => None,
                ListingEntry::CommonPrefix { prefix, .. } => Some(prefix.as_str()),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::entities::{
        object, object_tag, object_version, physical_residency, version_residency,
    };
    use chrono::Utc;
    use sea_orm::{
        ColumnTrait, ConnectionTrait, DatabaseConnection, EntityTrait, FromQueryResult,
        PaginatorTrait, QueryFilter, QueryOrder, Set, Statement, TransactionTrait,
    };

    mod access_policy_tests;
    mod copy_hot_receipt_tests;
    mod encrypted_range_cost_tests;
    mod metadata_listing_tests;
    mod optional_pinning_tests;

    async fn test_state(kubo_uri: String) -> Arc<AppState> {
        use sea_orm::Database;

        let db = Database::connect("sqlite::memory:").await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();

        Arc::new(AppState {
            kubo: crate::kubo::KuboClient::new(kubo_uri),
            cold_kubo: None,
            store: crate::store::Store::new(db),
            credentials: Default::default(),
            master_key: crate::crypto::key::MasterKey::from_hex(
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap(),
            pinning: crate::pinning::coordinator::PinningCoordinator::disabled_for_test(),
        })
    }

    fn configured_coordinator(
        endpoint: &str,
        trigger: &str,
        provider_mode: &str,
        prefix: &str,
    ) -> Arc<crate::pinning::coordinator::PinningCoordinator> {
        use crate::config::{PinningConfig, PolicyConfig, ProviderConfig};
        use crate::pinning::config::ValidatedPinningConfig;

        let provider = |name: &str, kind: &str, priority: u32| ProviderConfig {
            cluster: None,
            name: name.to_owned(),
            kind: kind.to_owned(),
            token_env: Some(format!("{name}_TOKEN")),
            endpoint: Some(endpoint.to_owned()),
            api: None,
            strategy: None,
            upload_endpoint: None,
            enabled: true,
            priority,
            max_bytes: 10_000,
            max_pins: 100,
            requests_per_second: None,
        };
        let validated = ValidatedPinningConfig::from_raw(
            &PinningConfig {
                worker_interval: "5s".to_owned(),
                worker_concurrency: 2,
                providers: vec![
                    provider("alpha", "pinata", 1),
                    provider("beta", "filebase", 2),
                ],
                policies: vec![PolicyConfig {
                    bucket: "bucket".to_owned(),
                    prefix: prefix.to_owned(),
                    trigger: trigger.to_owned(),
                    provider_mode: provider_mode.to_owned(),
                    providers: vec!["alpha".to_owned(), "beta".to_owned()],
                    default_duration: "1h".to_owned(),
                    max_duration: "24h".to_owned(),
                    allow_decompressed: false,
                }],
            },
            |_| Some("test-provider-token".to_owned()),
        )
        .unwrap();
        crate::pinning::coordinator::PinningCoordinator::build(validated).unwrap()
    }

    async fn pinning_state(
        kubo_uri: String,
        trigger: &str,
        provider_mode: &str,
        prefix: &str,
    ) -> Arc<AppState> {
        pinning_state_with_cold(kubo_uri, None, trigger, provider_mode, prefix).await
    }

    async fn pinning_state_with_cold(
        kubo_uri: String,
        cold_kubo_uri: Option<String>,
        trigger: &str,
        provider_mode: &str,
        prefix: &str,
    ) -> Arc<AppState> {
        use sea_orm::Database;

        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "bucket", None)
            .await
            .unwrap();

        let store = crate::store::Store::new(db);
        let pinning = configured_coordinator(&kubo_uri, trigger, provider_mode, prefix);
        Arc::new(AppState {
            kubo: crate::kubo::KuboClient::new(kubo_uri.clone()),
            cold_kubo: cold_kubo_uri.map(crate::kubo::KuboClient::new),
            store,
            credentials: Default::default(),
            master_key: crate::crypto::key::MasterKey::from_hex(
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap(),
            pinning,
        })
    }

    async fn kubo_server(cid: &str) -> wiremock::MockServer {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(format!("{{\"Hash\":\"{cid}\",\"Size\":\"4\"}}\n")),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(|request: &wiremock::Request| {
                let cid = request
                    .url
                    .query_pairs()
                    .find(|(key, _)| key == "arg")
                    .unwrap()
                    .1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"Pins": [cid]}))
            })
            .mount(&kubo)
            .await;
        kubo
    }

    fn s3_request<T>(
        input: T,
        method: http::Method,
        uri: &str,
        headers: http::HeaderMap,
    ) -> S3Request<T> {
        S3Request {
            input,
            method,
            uri: uri.parse().unwrap(),
            headers,
            extensions: http::Extensions::new(),
            credentials: Some(s3s::auth::Credentials {
                access_key: "test-owner".into(),
                secret_key: s3s::auth::SecretKey::from("test"),
            }),
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn put_request(key: &str, tagging: Option<&str>) -> S3Request<PutObjectInput> {
        let mut headers = http::HeaderMap::new();
        if let Some(tagging) = tagging {
            headers.insert("x-amz-tagging", tagging.parse().unwrap());
        }
        s3_request(
            PutObjectInput {
                body: Some(StreamingBlob::from(s3s::Body::from(Bytes::from_static(
                    b"body",
                )))),
                bucket: "bucket".to_owned(),
                content_type: Some("text/plain".to_owned()),
                key: key.to_owned(),
                ..Default::default()
            },
            http::Method::PUT,
            &format!("/bucket/{key}"),
            headers,
        )
    }

    fn copy_request(
        source_key: &str,
        destination_key: &str,
        directive: Option<&str>,
        tagging: Option<&str>,
    ) -> S3Request<CopyObjectInput> {
        let mut headers = http::HeaderMap::new();
        if let Some(directive) = directive {
            headers.insert("x-amz-tagging-directive", directive.parse().unwrap());
        }
        if let Some(tagging) = tagging {
            headers.insert("x-amz-tagging", tagging.parse().unwrap());
        }
        s3_request(
            CopyObjectInput::builder()
                .bucket("bucket".to_owned())
                .copy_source(CopySource::Bucket {
                    bucket: "bucket".into(),
                    key: source_key.into(),
                    version_id: None,
                })
                .key(destination_key.to_owned())
                .build()
                .unwrap(),
            http::Method::PUT,
            &format!("/bucket/{destination_key}"),
            headers,
        )
    }

    fn copy_request_version(
        source_key: &str,
        source_version_id: Option<&str>,
        destination_key: &str,
        headers: http::HeaderMap,
    ) -> S3Request<CopyObjectInput> {
        s3_request(
            CopyObjectInput::builder()
                .bucket("bucket".to_owned())
                .copy_source(CopySource::Bucket {
                    bucket: "bucket".into(),
                    key: source_key.into(),
                    version_id: source_version_id.map(Into::into),
                })
                .key(destination_key.to_owned())
                .build()
                .unwrap(),
            http::Method::PUT,
            &format!("/bucket/{destination_key}"),
            headers,
        )
    }

    fn get_object_request(
        key: &str,
        version_id: Option<&str>,
        headers: http::HeaderMap,
    ) -> S3Request<GetObjectInput> {
        s3_request(
            GetObjectInput {
                bucket: "bucket".to_owned(),
                key: key.to_owned(),
                version_id: version_id.map(str::to_owned),
                ..Default::default()
            },
            http::Method::GET,
            &format!("/bucket/{key}"),
            headers,
        )
    }

    fn head_object_request(
        key: &str,
        version_id: Option<&str>,
        headers: http::HeaderMap,
    ) -> S3Request<HeadObjectInput> {
        s3_request(
            HeadObjectInput {
                bucket: "bucket".to_owned(),
                key: key.to_owned(),
                version_id: version_id.map(str::to_owned),
                ..Default::default()
            },
            http::Method::HEAD,
            &format!("/bucket/{key}"),
            headers,
        )
    }

    async fn versioned_read_state() -> (Arc<AppState>, wiremock::MockServer) {
        let kubo = kubo_server("unused").await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        (state, kubo)
    }

    async fn mount_cat_body(kubo: &wiremock::MockServer, cid: &str, body: Vec<u8>) {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", cid))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
            .mount(kubo)
            .await;
    }

    async fn mount_node_identity(kubo: &wiremock::MockServer, node_identity: &str) {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        Mock::given(method("POST"))
            .and(path("/api/v0/id"))
            .and(query_param("peerid-base", "b58mh"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(format!(r#"{{"ID":"{node_identity}"}}"#)),
            )
            .mount(kubo)
            .await;
    }

    async fn read_get_body(response: S3Response<GetObjectOutput>) -> Vec<u8> {
        let mut body = response.output.body.expect("GetObject body");
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.expect("GetObject body chunk"));
        }
        bytes
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_versioned_read_object(
        state: &Arc<AppState>,
        object_id: &str,
        key: &str,
        cid: &str,
        encrypted: bool,
        key_wrap: Option<String>,
        sse_c_key_fingerprint: Option<String>,
        tags: Vec<crate::pinning::tags::ObjectTag>,
    ) -> PublicationResult {
        publish_versioned_read_object_with_size(
            state,
            object_id,
            key,
            cid,
            4,
            encrypted,
            key_wrap,
            sse_c_key_fingerprint,
            tags,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_versioned_read_object_with_size(
        state: &Arc<AppState>,
        object_id: &str,
        key: &str,
        cid: &str,
        size: i64,
        encrypted: bool,
        key_wrap: Option<String>,
        sse_c_key_fingerprint: Option<String>,
        tags: Vec<crate::pinning::tags::ObjectTag>,
    ) -> PublicationResult {
        let policy = state
            .pinning
            .policy()
            .evaluate_publication(PublicationContext {
                bucket: "bucket",
                key,
                tags: &tags,
                is_decompress_zip: false,
            })
            .unwrap();
        crate::store::pinning::publication::publish_object(
            state.store.db(),
            PublicationRequest {
                object: PublicationObject::from_put(
                    object_id.to_owned(),
                    "bucket",
                    key,
                    cid.to_owned(),
                    size,
                    Some("text/plain".to_owned()),
                    None,
                    encrypted,
                    key_wrap,
                    sse_c_key_fingerprint,
                    Utc::now(),
                ),
                tags: policy.tags.clone(),
                policy,
                object_target: PinTargetSpec {
                    cid: cid.to_owned(),
                    logical_size: size,
                },
            },
            state.pinning.provider_limits(),
        )
        .await
        .unwrap()
    }

    async fn move_version_to_verified_cold(
        state: &Arc<AppState>,
        key: &str,
        public_version_id: Option<&str>,
        node_identity: &str,
    ) {
        let mut query = object_version::Entity::find()
            .filter(object_version::Column::Bucket.eq("bucket"))
            .filter(object_version::Column::Key.eq(key));
        query = match public_version_id {
            Some("null") | None => query.filter(object_version::Column::VersionId.is_null()),
            Some(version_id) => query.filter(object_version::Column::VersionId.eq(version_id)),
        };
        let version = query
            .one(state.store.db())
            .await
            .unwrap()
            .expect("selected object version");
        let object_id = version.object_id.expect("content version object owner");
        let object = object::Entity::find_by_id(&object_id)
            .one(state.store.db())
            .await
            .unwrap()
            .expect("content object");
        let now = Utc::now();
        let receipt = serde_json::to_string(&crate::kubo::LocalResidencyVerificationReceipt {
            node_identity: node_identity.to_owned(),
            cid: object.cid.clone(),
        })
        .unwrap();

        physical_residency::Entity::insert(physical_residency::ActiveModel {
            tier: Set("cold".to_owned()),
            cid: Set(object.cid.clone()),
            node_identity: Set(Some(node_identity.to_owned())),
            verification_state: Set("verified".to_owned()),
            verification_receipt: Set(Some(receipt)),
            verified_at: Set(Some(now)),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(state.store.db())
        .await
        .unwrap();

        object_version::Entity::update_many()
            .col_expr(
                object_version::Column::StorageTier,
                sea_orm::sea_query::Expr::value("cold"),
            )
            .filter(object_version::Column::Id.eq(&version.id))
            .exec(state.store.db())
            .await
            .unwrap();
        version_residency::Entity::insert(version_residency::ActiveModel {
            version_row_id: Set(version.id),
            object_id: Set(object_id),
            cid: Set(object.cid),
            primary_tier: Set("cold".into()),
            storage_class: Set("STANDARD_IA".into()),
            revision: Set(2),
            created_at: Set(now),
            updated_at: Set(now),
        })
        .exec(state.store.db())
        .await
        .unwrap();
    }

    fn delete_object_version_request(
        key: &str,
        version_id: Option<&str>,
    ) -> S3Request<DeleteObjectInput> {
        s3_request(
            DeleteObjectInput {
                bucket: "bucket".to_owned(),
                key: key.to_owned(),
                version_id: version_id.map(str::to_owned),
                ..Default::default()
            },
            http::Method::DELETE,
            &format!("/bucket/{key}"),
            http::HeaderMap::new(),
        )
    }

    fn delete_object_request(key: &str) -> S3Request<DeleteObjectInput> {
        delete_object_version_request(key, None)
    }

    #[derive(Debug, PartialEq, Eq, FromQueryResult)]
    struct PinReference {
        source: String,
        provider: String,
        cid: String,
        expires_at: i64,
    }

    async fn pin_references(db: &DatabaseConnection, owner: &str) -> Vec<PinReference> {
        PinReference::find_by_statement(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT source, provider, cid, expires_at FROM pin_refs
             WHERE owner_object_id = $1 ORDER BY source, provider, cid",
            [owner.into()],
        ))
        .all(db)
        .await
        .unwrap()
    }

    async fn pin_sources_for_latest(state: &Arc<AppState>, key: &str) -> Vec<String> {
        let db = state.store.db();
        let latest = crate::store::object::get_latest(db, "bucket", key)
            .await
            .unwrap();
        pin_references(db, &latest.id)
            .await
            .into_iter()
            .map(|reference| reference.source)
            .collect()
    }

    #[derive(Debug, PartialEq, Eq, FromQueryResult)]
    struct PinResource {
        provider: String,
        cid: String,
        logical_size: i64,
        status: String,
        action: Option<String>,
        handle: Option<String>,
    }

    async fn pin_resources(db: &DatabaseConnection) -> Vec<PinResource> {
        PinResource::find_by_statement(Statement::from_string(
            db.get_database_backend(),
            "SELECT provider, cid, logical_size, status, action, handle
             FROM pin_resources ORDER BY provider, cid",
        ))
        .all(db)
        .await
        .unwrap()
    }

    const PIN_CID: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
    const OTHER_PIN_CID: &str = "bafkreigh2akiscaildc6ii5zji4bq7kly5k3s7svv6q2wx2nn5rtj5xuu4";

    async fn publish_seed(
        state: &Arc<AppState>,
        id: &str,
        key: &str,
        cid: &str,
        tags: Vec<crate::pinning::tags::ObjectTag>,
    ) {
        use crate::pinning::policy::PublicationContext;
        use crate::store::pinning::publication::{
            PinTargetSpec, PublicationObject, PublicationRequest,
        };

        let policy = state
            .pinning
            .policy()
            .evaluate_publication(PublicationContext {
                bucket: "bucket",
                key,
                tags: &tags,
                is_decompress_zip: false,
            })
            .unwrap();
        let object = PublicationObject::from_put(
            id.to_owned(),
            "bucket",
            key,
            cid.to_owned(),
            4,
            Some("text/plain".to_owned()),
            None,
            false,
            None,
            None,
            Utc::now(),
        );
        crate::store::pinning::publication::publish_object(
            state.store.db(),
            PublicationRequest {
                object,
                tags: policy.tags.clone(),
                policy,
                object_target: PinTargetSpec {
                    cid: cid.to_owned(),
                    logical_size: 4,
                },
            },
            state.pinning.provider_limits(),
        )
        .await
        .unwrap();
    }

    async fn seed_copy_source(
        state: &Arc<AppState>,
        key: &str,
        cid: &str,
        tags: &[crate::pinning::tags::ObjectTag],
    ) {
        crate::store::object::upsert(
            state.store.db(),
            &format!("source-{key}"),
            "bucket",
            key,
            cid,
            4,
            Some("text/plain"),
            cid,
            None,
            false,
            None,
            None,
            false,
        )
        .await
        .unwrap();
        let object = crate::store::object::get_latest(state.store.db(), "bucket", key)
            .await
            .unwrap();
        state
            .store
            .db()
            .transaction(move |txn| {
                Box::pin(async move {
                    crate::store::object_version::install_content_version(
                        txn,
                        crate::store::object_version::BucketVersioningState::Unversioned,
                        &object,
                        Utc::now(),
                    )
                    .await
                })
            })
            .await
            .unwrap();
        crate::store::pinning::tags::replace_object_tags(
            state.store.db(),
            &format!("source-{key}"),
            tags,
        )
        .await
        .unwrap();
    }

    fn valid_sse_c_headers() -> http::HeaderMap {
        use base64::Engine;

        let key = [0x42; 32];
        let key_b64 = base64::engine::general_purpose::STANDARD.encode(key);
        let key_md5 = base64::engine::general_purpose::STANDARD.encode(md5::compute(key).as_ref());
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "x-amz-server-side-encryption-customer-algorithm",
            http::HeaderValue::from_static("AES256"),
        );
        headers.insert(
            "x-amz-server-side-encryption-customer-key",
            key_b64.parse().unwrap(),
        );
        headers.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            key_md5.parse().unwrap(),
        );
        headers
    }

    fn assert_invalid_argument<T>(result: S3Result<T>) {
        assert_eq!(
            result
                .err()
                .expect("expected InvalidArgument")
                .code()
                .as_str(),
            "InvalidArgument"
        );
    }

    #[test]
    fn determine_encryption_mode_requires_complete_unmixed_sse_c_headers() {
        let complete_headers = valid_sse_c_headers();
        assert_eq!(
            determine_encryption_mode(&complete_headers).unwrap(),
            EncryptionMode::SseC
        );

        for missing_header in [
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ] {
            let mut headers = complete_headers.clone();
            headers.remove(missing_header);
            assert_invalid_argument(determine_encryption_mode(&headers));
        }

        let mut mixed_headers = complete_headers.clone();
        mixed_headers.insert(
            "x-amz-server-side-encryption",
            http::HeaderValue::from_static("AES256"),
        );
        assert_invalid_argument(determine_encryption_mode(&mixed_headers));

        let mut unsupported_algorithm = complete_headers;
        unsupported_algorithm.insert(
            "x-amz-server-side-encryption-customer-algorithm",
            http::HeaderValue::from_static("AES128"),
        );
        assert_invalid_argument(determine_encryption_mode(&unsupported_algorithm));
    }

    #[test]
    fn extract_sse_c_key_rejects_malformed_values() {
        use base64::Engine;

        let mut missing_algorithm = valid_sse_c_headers();
        missing_algorithm.remove("x-amz-server-side-encryption-customer-algorithm");

        let mut unsupported_algorithm = valid_sse_c_headers();
        unsupported_algorithm.insert(
            "x-amz-server-side-encryption-customer-algorithm",
            http::HeaderValue::from_static("AES128"),
        );

        let mut mixed_with_sse_s3 = valid_sse_c_headers();
        mixed_with_sse_s3.insert(
            "x-amz-server-side-encryption",
            http::HeaderValue::from_static("AES256"),
        );

        let mut invalid_key_base64 = valid_sse_c_headers();
        invalid_key_base64.insert(
            "x-amz-server-side-encryption-customer-key",
            http::HeaderValue::from_static("not base64"),
        );

        let mut short_key = valid_sse_c_headers();
        short_key.insert(
            "x-amz-server-side-encryption-customer-key",
            base64::engine::general_purpose::STANDARD
                .encode([0x42; 31])
                .parse()
                .unwrap(),
        );

        let mut invalid_md5_base64 = valid_sse_c_headers();
        invalid_md5_base64.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            http::HeaderValue::from_static("not base64"),
        );

        let mut short_md5 = valid_sse_c_headers();
        short_md5.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            base64::engine::general_purpose::STANDARD
                .encode([0; 15])
                .parse()
                .unwrap(),
        );

        let mut incorrect_md5 = valid_sse_c_headers();
        incorrect_md5.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            base64::engine::general_purpose::STANDARD
                .encode([0; 16])
                .parse()
                .unwrap(),
        );

        for headers in [
            missing_algorithm,
            unsupported_algorithm,
            mixed_with_sse_s3,
            invalid_key_base64,
            short_key,
            invalid_md5_base64,
            short_md5,
            incorrect_md5,
        ] {
            assert_invalid_argument(extract_sse_c_key(&headers));
        }
    }

    #[test]
    fn put_object_ipfs_headers_include_cid_and_reject_invalid_values() {
        let headers = put_object_ipfs_headers("QmValidCid").expect("valid CID headers");
        assert_eq!(
            headers["x-amz-meta-ipfs-cid"]
                .to_str()
                .expect("CID header text"),
            "QmValidCid"
        );
        assert_eq!(
            headers["x-amz-meta-ipfs-url"]
                .to_str()
                .expect("IPFS URL header text"),
            "ipfs://QmValidCid"
        );

        let error =
            put_object_ipfs_headers("QmInvalid\nCid").expect_err("invalid CID header must fail");
        assert_eq!(error.code().as_str(), "InternalError");
    }

    const COLD_NODE_ID: &str = "QmYwAPJzv5CZsnAzt8auVTL7VYhESWDFoCPTqCkiP6fKGE";
    const TEST_CID: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
    const TEST_CID_ALT: &str = "bafkreigh2akiscaildc6ii5zji4bq7kly5k3s7svv6q2wx2nn5rtj5xuu4";

    #[tokio::test]
    async fn current_and_exact_version_reads_use_their_immutable_residency() {
        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            BucketVersioningState::Enabled,
        )
        .await
        .unwrap();

        let historical = publish_versioned_read_object(
            &state,
            "tiered-old",
            "tiered.txt",
            TEST_CID,
            false,
            None,
            None,
            Vec::new(),
        )
        .await;
        let historical_version = historical.version_id.expect("historical version ID");
        publish_versioned_read_object(
            &state,
            "tiered-current",
            "tiered.txt",
            TEST_CID_ALT,
            false,
            None,
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(
            &state,
            "tiered.txt",
            Some(&historical_version),
            COLD_NODE_ID,
        )
        .await;
        mount_cat_body(&hot, TEST_CID_ALT, b"new!".to_vec()).await;
        mount_cat_body(&cold, TEST_CID, b"old!".to_vec()).await;

        let current = get_object(
            &state,
            get_object_request("tiered.txt", None, http::HeaderMap::new()),
        )
        .await
        .expect("current hot read");
        assert_eq!(read_get_body(current).await, b"new!");

        let historical = get_object(
            &state,
            get_object_request(
                "tiered.txt",
                Some(&historical_version),
                http::HeaderMap::new(),
            ),
        )
        .await
        .expect("historical cold read");
        assert_eq!(read_get_body(historical).await, b"old!");

        let hot_requests = hot.received_requests().await.unwrap();
        assert_eq!(
            hot_requests
                .iter()
                .filter(|request| request.url.path() == "/api/v0/cat")
                .count(),
            1
        );
        let cold_requests = cold.received_requests().await.unwrap();
        assert_eq!(
            cold_requests
                .iter()
                .filter(|request| request.url.path() == "/api/v0/cat")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn explicit_null_version_can_read_from_cold_without_hot_fallback() {
        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            BucketVersioningState::Suspended,
        )
        .await
        .unwrap();
        publish_versioned_read_object(
            &state,
            "tiered-null",
            "null.txt",
            TEST_CID,
            false,
            None,
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "null.txt", Some("null"), COLD_NODE_ID).await;
        mount_cat_body(&cold, TEST_CID, b"null".to_vec()).await;

        let response = get_object(
            &state,
            get_object_request("null.txt", Some("null"), http::HeaderMap::new()),
        )
        .await
        .expect("explicit null cold read");
        assert_eq!(response.output.version_id.as_deref(), Some("null"));
        assert_eq!(read_get_body(response).await, b"null");
        assert!(
            hot.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/cat")
        );
    }

    #[tokio::test]
    async fn a_cold_read_failure_never_falls_back_to_hot() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
        publish_versioned_read_object(
            &state,
            "cold-failure",
            "cold-failure.txt",
            TEST_CID,
            false,
            None,
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "cold-failure.txt", None, COLD_NODE_ID).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", TEST_CID))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&cold)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", TEST_CID))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hot!"))
            .expect(0)
            .mount(&hot)
            .await;

        let error = get_object(
            &state,
            get_object_request("cold-failure.txt", None, http::HeaderMap::new()),
        )
        .await
        .expect_err("cat establishment must fail before response headers");
        assert_eq!(error.code().as_str(), "InternalError");
    }

    #[tokio::test]
    async fn cold_sse_s3_and_sse_c_gets_use_cold_for_full_and_range_reads() {
        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;

        let sse_s3_key = state.master_key.generate_object_key();
        publish_versioned_read_object(
            &state,
            "cold-sse-s3",
            "cold-sse-s3.bin",
            TEST_CID,
            true,
            Some(state.master_key.wrap(&sse_s3_key).unwrap()),
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "cold-sse-s3.bin", None, COLD_NODE_ID).await;
        mount_cat_body(
            &cold,
            TEST_CID,
            crate::crypto::aes_gcm::encrypt_chunk(&sse_s3_key, &[4; 12], b"cold")
                .unwrap()
                .to_vec(),
        )
        .await;

        let sse_c_key = crate::crypto::ObjectKey { bytes: [0x42; 32] };
        publish_versioned_read_object(
            &state,
            "cold-sse-c",
            "cold-sse-c.bin",
            TEST_CID_ALT,
            true,
            None,
            Some(state.master_key.sse_c_key_fingerprint(&sse_c_key)),
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "cold-sse-c.bin", None, COLD_NODE_ID).await;
        mount_cat_body(
            &cold,
            TEST_CID_ALT,
            crate::crypto::aes_gcm::encrypt_chunk(&sse_c_key, &[5; 12], b"cold")
                .unwrap()
                .to_vec(),
        )
        .await;

        for (key, headers) in [
            ("cold-sse-s3.bin", http::HeaderMap::new()),
            ("cold-sse-c.bin", valid_sse_c_headers()),
        ] {
            let full = get_object(&state, get_object_request(key, None, headers.clone()))
                .await
                .expect("cold encrypted full read");
            assert_eq!(read_get_body(full).await, b"cold");

            let mut range_request = get_object_request(key, None, headers);
            range_request.input.range = Some(Range::Int {
                first: 1,
                last: Some(2),
            });
            let range = get_object(&state, range_request)
                .await
                .expect("cold encrypted range read");
            assert_eq!(range.output.content_length, Some(2));
            assert_eq!(range.output.content_range.as_deref(), Some("bytes 1-2/4"));
            assert_eq!(read_get_body(range).await, b"ol");
        }

        assert!(
            hot.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/cat")
        );
        let requests = cold.received_requests().await.unwrap();
        let cats: Vec<_> = requests
            .iter()
            .filter(|request| request.url.path() == "/api/v0/cat")
            .collect();
        assert_eq!(cats.len(), 4);
        for (index, request) in cats.into_iter().enumerate() {
            let query: HashMap<_, _> = request.url.query_pairs().collect();
            assert_eq!(query["offline"], "true");
            if index % 2 == 0 {
                assert!(!query.contains_key("offset") && !query.contains_key("length"));
            } else {
                assert_eq!(query["offset"], "0");
                assert_eq!(query["length"], "32");
            }
        }
    }

    #[tokio::test]
    async fn encrypted_range_skips_corrupt_unselected_tail_but_full_get_rejects_it() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        let hot = wiremock::MockServer::start().await;
        let state = pinning_state(hot.uri(), "request", "one", "").await;
        let key = state.master_key.generate_object_key();
        let first_plaintext = vec![0x5a; crate::crypto::chunker::CHUNK_SIZE];
        let mut ciphertext =
            crate::crypto::aes_gcm::encrypt_chunk(&key, &[1; 12], &first_plaintext)
                .unwrap()
                .to_vec();
        let mut corrupt_tail = crate::crypto::aes_gcm::encrypt_chunk(&key, &[2; 12], b"tail")
            .unwrap()
            .to_vec();
        *corrupt_tail.last_mut().unwrap() ^= 0xff;
        ciphertext.extend_from_slice(&corrupt_tail);
        let object_size = i64::try_from(first_plaintext.len() + 4).unwrap();
        publish_versioned_read_object_with_size(
            &state,
            "encrypted-range-drain",
            "encrypted-range.bin",
            TEST_CID,
            object_size,
            true,
            Some(state.master_key.wrap(&key).unwrap()),
            None,
            Vec::new(),
        )
        .await;
        let first_cipher_len = ciphertext.len() - corrupt_tail.len();
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", TEST_CID))
            .and(query_param("offset", "0"))
            .and(query_param("length", first_cipher_len.to_string()))
            .respond_with(
                ResponseTemplate::new(200).set_body_bytes(ciphertext[..first_cipher_len].to_vec()),
            )
            .with_priority(1)
            .expect(1)
            .mount(&hot)
            .await;
        mount_cat_body(&hot, TEST_CID, ciphertext).await;
        let mut request = get_object_request("encrypted-range.bin", None, http::HeaderMap::new());
        request.input.range = Some(Range::Int {
            first: 0,
            last: Some(3),
        });

        let response = get_object(&state, request)
            .await
            .expect("encrypted range response");
        assert_eq!(read_get_body(response).await, first_plaintext[..4]);

        let full = get_object(
            &state,
            get_object_request("encrypted-range.bin", None, http::HeaderMap::new()),
        )
        .await
        .expect("encrypted full response");
        let mut body = full.output.body.expect("encrypted full body");
        assert_eq!(body.next().await.unwrap().unwrap(), first_plaintext);
        let tail_error = body
            .next()
            .await
            .unwrap()
            .expect_err("corrupt tail must fail a full GET");
        assert_eq!(
            tail_error
                .downcast_ref::<std::io::Error>()
                .expect("stream error retains I/O kind")
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert!(body.next().await.is_none());
    }

    #[tokio::test]
    async fn encrypted_cat_establishment_failure_is_an_s3_error_before_response_headers() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        let hot = wiremock::MockServer::start().await;
        let state = pinning_state(hot.uri(), "request", "one", "").await;
        let key = state.master_key.generate_object_key();
        publish_versioned_read_object(
            &state,
            "encrypted-preheader-failure",
            "encrypted-preheader-failure.bin",
            TEST_CID,
            true,
            Some(state.master_key.wrap(&key).unwrap()),
            None,
            Vec::new(),
        )
        .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .and(query_param("arg", TEST_CID))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&hot)
            .await;

        let error = get_object(
            &state,
            get_object_request(
                "encrypted-preheader-failure.bin",
                None,
                http::HeaderMap::new(),
            ),
        )
        .await
        .expect_err("encrypted cat failure must precede S3 response construction");
        assert_eq!(error.code().as_str(), "InternalError");
    }

    #[tokio::test]
    async fn legacy_sse_c_head_authenticates_against_the_selected_cold_client() {
        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
        let key = crate::crypto::ObjectKey { bytes: [0x42; 32] };
        publish_versioned_read_object(
            &state,
            "legacy-cold-head",
            "legacy-cold-head.bin",
            TEST_CID,
            true,
            None,
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "legacy-cold-head.bin", None, COLD_NODE_ID).await;
        mount_cat_body(
            &cold,
            TEST_CID,
            crate::crypto::aes_gcm::encrypt_chunk(&key, &[3; 12], b"body")
                .unwrap()
                .to_vec(),
        )
        .await;

        let response = head_object(
            &state,
            head_object_request("legacy-cold-head.bin", None, valid_sse_c_headers()),
        )
        .await
        .expect("legacy SSE-C HEAD authenticates against cold");
        let requests = cold.received_requests().await.unwrap();
        let cats: Vec<_> = requests
            .iter()
            .filter(|request| request.url.path() == "/api/v0/cat")
            .collect();
        assert_eq!(cats.len(), 1);
        assert!(
            cats[0]
                .url
                .query_pairs()
                .any(|(key, value)| key == "offline" && value == "true"),
            "legacy SSE-C authentication also requires local-only cold bytes"
        );
        assert_eq!(
            response.output.sse_customer_algorithm.as_deref(),
            Some("AES256")
        );
        assert!(
            hot.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/cat")
        );
    }

    #[tokio::test]
    async fn multipart_without_layout_and_empty_tail_never_return_the_whole_object() {
        let hot = wiremock::MockServer::start().await;
        let state = pinning_state(hot.uri(), "request", "one", "").await;
        let db = state.store.db();
        publish_versioned_read_object(&state, "mpu", "mpu", TEST_CID, false, None, None, vec![])
            .await;
        db.execute_unprepared("UPDATE objects SET multipart=TRUE WHERE id='mpu'")
            .await
            .unwrap();
        let request = |number| {
            let mut req = get_object_request("mpu", None, http::HeaderMap::new());
            req.input.part_number = Some(number);
            req
        };
        let missing = get_object(&state, request(1)).await.unwrap_err();
        assert_eq!(missing.code().as_str(), "InvalidRange");
        let mut metadata = None;
        crate::store::multipart::layout::attach(&mut metadata, [(1, 4), (3, 0)]).unwrap();
        object::Entity::update_many()
            .col_expr(
                object::Column::Metadata,
                sea_orm::sea_query::Expr::value(metadata),
            )
            .filter(object::Column::Id.eq("mpu"))
            .exec(db)
            .await
            .unwrap();
        let tail = get_object(&state, request(3)).await.unwrap().output;
        assert_eq!(tail.content_length, Some(0));
        assert_eq!(tail.parts_count, Some(2));
        assert!(tail.content_range.is_none());
        assert!(tail.body.unwrap().next().await.is_none());
        assert!(hot.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn get_object_redacts_invalid_stored_key_errors() {
        let hot = wiremock::MockServer::start().await;
        let state = pinning_state(hot.uri(), "request", "one", "").await;
        mount_cat_body(&hot, TEST_CID, b"body".to_vec()).await;
        for (name, wrapped) in [
            ("malformed", "zz".to_owned()),
            ("wrong-key", "00".repeat(60)),
        ] {
            publish_versioned_read_object(
                &state,
                name,
                name,
                TEST_CID,
                true,
                Some(wrapped),
                None,
                Vec::new(),
            )
            .await;
            let error = get_object(
                &state,
                get_object_request(name, None, http::HeaderMap::new()),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code().as_str(), "InternalError");
            assert_eq!(error.message(), Some("internal error"));
        }
    }

    #[tokio::test]
    async fn cold_reads_reject_online_only_bytes_in_every_encryption_mode() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        for mode in ["plain", "sse-s3", "sse-c", "legacy-sse-c"] {
            let hot = wiremock::MockServer::start().await;
            let cold = wiremock::MockServer::start().await;
            mount_node_identity(&cold, COLD_NODE_ID).await;
            let state =
                pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
            let key = crate::crypto::ObjectKey { bytes: [0x42; 32] };
            publish_versioned_read_object(
                &state,
                "online-only",
                "online-only.bin",
                TEST_CID,
                mode != "plain",
                (mode == "sse-s3").then(|| state.master_key.wrap(&key).unwrap()),
                (mode == "sse-c").then(|| state.master_key.sse_c_key_fingerprint(&key)),
                Vec::new(),
            )
            .await;
            move_version_to_verified_cold(&state, "online-only.bin", None, COLD_NODE_ID).await;
            let online_bytes = if mode == "plain" {
                b"body".to_vec()
            } else {
                crate::crypto::aes_gcm::encrypt_chunk(&key, &[3; 12], b"body")
                    .unwrap()
                    .to_vec()
            };
            // A normal online cat could retrieve these from another peer.
            mount_cat_body(&cold, TEST_CID, online_bytes).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .and(query_param("offline", "true"))
                .respond_with(ResponseTemplate::new(500).set_body_string("block missing locally"))
                .with_priority(1)
                .expect(1)
                .mount(&cold)
                .await;
            let headers = if matches!(mode, "sse-c" | "legacy-sse-c") {
                valid_sse_c_headers()
            } else {
                http::HeaderMap::new()
            };
            let error = get_object(&state, get_object_request("online-only.bin", None, headers))
                .await
                .expect_err("cold must not silently retrieve blocks via swarm");
            assert_eq!(error.code().as_str(), "InternalError", "mode={mode}");
            assert!(hot.received_requests().await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn copy_from_cold_streams_and_verifies_the_source_dag_into_hot_before_publication() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        const CID: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
        const HOT_NODE_ID: &str = "QmPChd2hVbrJ6i1a7aDPgS6G9X4YuJ5sS7cGqf6ZkK3vYq";

        let hot = wiremock::MockServer::start().await;
        let cold = wiremock::MockServer::start().await;
        mount_node_identity(&cold, COLD_NODE_ID).await;
        mount_node_identity(&hot, HOT_NODE_ID).await;
        let state =
            pinning_state_with_cold(hot.uri(), Some(cold.uri()), "request", "one", "").await;
        publish_versioned_read_object(
            &state,
            "cold-copy-source",
            "cold-copy-source.bin",
            CID,
            false,
            None,
            None,
            Vec::new(),
        )
        .await;
        move_version_to_verified_cold(&state, "cold-copy-source.bin", None, COLD_NODE_ID).await;

        Mock::given(method("POST"))
            .and(path("/api/v0/dag/export"))
            .and(query_param("arg", CID))
            .and(query_param("offline", "true"))
            .and(query_param("progress", "false"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"faithful-car-bytes"))
            .expect(1)
            .mount(&cold)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/dag/import"))
            .and(query_param("pin-roots", "true"))
            .and(query_param("stats", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                "{{\"Root\":{{\"Cid\":{{\"/\":\"{CID}\"}},\"PinErrorMsg\":\"\"}}}}\n{{\"Stats\":{{\"BlockCount\":1,\"BlockBytesCount\":18}}}}\n"
            )))
            .expect(1)
            .mount(&hot)
            .await;
        for kubo in [&cold, &hot] {
            Mock::given(method("POST"))
                .and(path("/api/v0/pin/ls"))
                .and(query_param("arg", CID))
                .and(query_param("type", "recursive"))
                .and(query_param("offline", "true"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_string(format!(
                        r#"{{"Keys":{{"{CID}":{{"Type":"recursive"}}}}}}"#
                    )),
                )
                .expect(2)
                .mount(kubo)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/v0/files/stat"))
                .and(query_param("arg", format!("/ipfs/{CID}")))
                .and(query_param("with-local", "true"))
                .and(query_param("offline", "true"))
                .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                    r#"{{"Hash":"{CID}","WithLocality":true,"Local":true}}"#
                )))
                .expect(1)
                .mount(kubo)
                .await;
        }

        let response = copy_object(
            &state,
            copy_request_version(
                "cold-copy-source.bin",
                None,
                "hot-copy-destination.bin",
                http::HeaderMap::new(),
            ),
        )
        .await
        .expect("verified cold-to-hot CopyObject");
        assert_eq!(
            response
                .output
                .copy_object_result
                .as_ref()
                .and_then(|result| result.e_tag.as_ref())
                .map(ETag::value),
            Some(CID)
        );
        let destination = crate::store::object::get_latest(
            state.store.db(),
            "bucket",
            "hot-copy-destination.bin",
        )
        .await
        .unwrap();
        assert_eq!(destination.cid, CID);

        let hot_requests = hot.received_requests().await.unwrap();
        let import = hot_requests
            .iter()
            .find(|request| request.url.path() == "/api/v0/dag/import")
            .expect("hot import request");
        assert!(
            String::from_utf8_lossy(&import.body).contains("faithful-car-bytes"),
            "the actual cold CAR stream must feed the hot import"
        );
        assert!(
            hot_requests
                .iter()
                .all(|request| request.url.path() != "/api/v0/pin/add"),
            "cold CopyObject must not substitute a hot pin request for transport"
        );
    }

    async fn list_state_with_keys(keys: &[&str]) -> Arc<AppState> {
        use sea_orm::Database;

        let db = Database::connect("sqlite::memory:").await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "bucket", None)
            .await
            .unwrap();

        for (idx, key) in keys.iter().enumerate() {
            let cid = format!("Qm{idx:08x}");
            let etag = format!("etag-{idx:08x}");
            crate::store::object::upsert(
                &db,
                &format!("id-{idx:08x}"),
                "bucket",
                key,
                &cid,
                0,
                None,
                &etag,
                None,
                false,
                None,
                None,
                false,
            )
            .await
            .unwrap();
        }

        let kubo = crate::kubo::KuboClient::new("http://127.0.0.1:5001".to_string());
        let store = crate::store::Store::new(db);
        let credentials = std::collections::HashMap::new();
        let master_key = crate::crypto::key::MasterKey::from_hex(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();

        Arc::new(AppState {
            kubo,
            cold_kubo: None,
            store,
            credentials: credentials.into(),
            master_key,
            pinning: crate::pinning::coordinator::PinningCoordinator::disabled_for_test(),
        })
    }

    fn list_v2_request(input: ListObjectsV2Input) -> S3Request<ListObjectsV2Input> {
        use http::{HeaderMap, Method, Uri};

        S3Request {
            input,
            method: Method::GET,
            uri: Uri::from_static("/bucket?list-type=2"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn list_v1_request(input: ListObjectsInput) -> S3Request<ListObjectsInput> {
        S3Request {
            input,
            method: http::Method::GET,
            uri: http::Uri::from_static("/bucket"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn delete_objects_request(keys: &[&str], quiet: bool) -> S3Request<DeleteObjectsInput> {
        delete_objects_version_request(
            keys.iter().map(|key| ((*key).to_owned(), None)).collect(),
            quiet,
        )
    }

    fn delete_objects_version_request(
        objects: Vec<(String, Option<String>)>,
        quiet: bool,
    ) -> S3Request<DeleteObjectsInput> {
        S3Request {
            input: DeleteObjectsInput {
                bucket: "bucket".to_owned(),
                bypass_governance_retention: None,
                checksum_algorithm: None,
                delete: Delete {
                    objects: objects
                        .into_iter()
                        .map(|(key, version_id)| ObjectIdentifier {
                            key,
                            version_id,
                            ..Default::default()
                        })
                        .collect(),
                    quiet: Some(quiet),
                },
                expected_bucket_owner: None,
                mfa: None,
                request_payer: None,
            },
            method: http::Method::POST,
            uri: http::Uri::from_static("/bucket?delete"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: Some(s3s::auth::Credentials {
                access_key: "test-owner".into(),
                secret_key: s3s::auth::SecretKey::from("test"),
            }),
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    async fn pinning_put_automatic_creates_file_refs_without_provider_request() {
        let kubo = kubo_server(PIN_CID).await;
        let state = pinning_state(kubo.uri(), "always", "all", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();

        let response = put_object(&state, put_request("automatic", None))
            .await
            .unwrap();

        assert_eq!(
            response.output.e_tag.as_ref().map(ETag::value),
            Some(PIN_CID)
        );
        uuid::Uuid::parse_str(response.output.version_id.as_deref().unwrap()).unwrap();
        let db = state.store.db();
        let object = crate::store::object::get_latest(db, "bucket", "automatic")
            .await
            .unwrap();
        let references = pin_references(db, &object.id).await;
        let resources = pin_resources(db).await;
        assert_eq!(references.len(), 2);
        assert_eq!(resources.len(), 2);
        for ((reference, resource), provider) in
            references.iter().zip(&resources).zip(["alpha", "beta"])
        {
            assert_eq!(
                (
                    reference.provider.as_str(),
                    reference.source.as_str(),
                    reference.cid.as_str()
                ),
                (provider, "automatic", PIN_CID)
            );
            assert_eq!(
                (
                    resource.provider.as_str(),
                    resource.cid.as_str(),
                    resource.action.as_deref()
                ),
                (provider, PIN_CID, Some("submit"))
            );
        }
        let requests = kubo.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), "/api/v0/add");
        assert!(
            requests[0]
                .url
                .query_pairs()
                .any(|(k, v)| k == "pin" && v == "true")
        );
    }

    #[tokio::test]
    async fn cancelled_streaming_put_leaves_key_available_and_never_publishes() {
        use http_body_util::BodyExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        // Unlike Wiremock's full-body collector, this streaming endpoint treats
        // request cancellation as ordinary EOF/error rather than a mock panic.
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(|mut body: axum::body::Body| async move {
                    while let Some(frame) = body.frame().await {
                        if frame.is_err() {
                            break;
                        }
                    }
                    http::StatusCode::BAD_REQUEST
                }),
            )
            .await
            .unwrap();
        });
        let state = pinning_state(uri, "request", "one", "").await;
        let (started, ready) = tokio::sync::oneshot::channel();
        let body = async_stream::stream! {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
            yield Ok::<_, std::io::Error>(Bytes::from_static(b"never sent"));
        };
        let mut req = put_request("cancelled", None);
        req.input.body = Some(StreamingBlob::wrap(body));
        let task_state = state.clone();
        let task = tokio::spawn(async move { put_object(&task_state, req).await });
        ready.await.unwrap();
        assert!(
            crate::store::import::ownership::try_admit_lifecycle_mutation(
                state.store.db(),
                "bucket",
                "cancelled",
                "recovery",
                1,
                chrono::Utc::now(),
            )
            .await
            .unwrap()
            .is_some()
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(matches!(
            crate::store::object::get_latest(state.store.db(), "bucket", "cancelled").await,
            Err(AppError::NoSuchKey(_))
        ));
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }

    async fn pause_put_after_authorization(
        state: &Arc<AppState>,
        key: &str,
    ) -> (
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<S3Result<S3Response<PutObjectOutput>>>,
    ) {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        let mut req = put_request(key, None);
        req.input.body = Some(StreamingBlob::wrap(async_stream::stream! {
            started.send(()).unwrap();
            resumed.await.unwrap();
            yield Ok::<_, std::io::Error>(Bytes::from_static(b"slow upload"));
        }));
        let state = state.clone();
        let task = tokio::spawn(async move { put_object(&state, req).await });
        ready.await.unwrap();
        (resume, task)
    }

    #[tokio::test]
    async fn slow_put_cannot_publish_into_recreated_bucket() {
        let kubo = kubo_server(PIN_CID).await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        let db = state.store.db();
        let (resume, task) = pause_put_after_authorization(&state, "same-key").await;
        crate::store::bucket::delete(db, "bucket").await.unwrap();
        crate::store::bucket::create(db, "bucket", None)
            .await
            .unwrap();
        resume.send(()).unwrap();
        assert_eq!(
            task.await.unwrap().unwrap_err().code().as_str(),
            "NoSuchBucket"
        );
        assert!(matches!(
            crate::store::object::get_latest(db, "bucket", "same-key").await,
            Err(AppError::NoSuchKey(_))
        ));
    }

    #[tokio::test]
    async fn same_key_puts_publish_in_commit_order_and_keep_exact_versions() {
        let kubo = kubo_server(PIN_CID).await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        let db = state.store.db();
        crate::store::bucket::set_versioning_state(db, "bucket", BucketVersioningState::Enabled)
            .await
            .unwrap();
        db.execute_unprepared(&format!(
            "INSERT INTO primary_pins(cid,state) VALUES ('{PIN_CID}','released');
            INSERT INTO hot_unpin_buckets(bucket) VALUES ('bucket')"
        ))
        .await
        .unwrap();
        let key = "same-key";
        let (resume, slow) = pause_put_after_authorization(&state, key).await;
        let first = put_object(&state, put_request(key, None))
            .await
            .unwrap()
            .output
            .version_id
            .unwrap();
        resume.send(()).unwrap();
        let last = slow.await.unwrap().unwrap().output.version_id.unwrap();
        assert_ne!(first, last);
        let current = head_object(
            &state,
            head_object_request(key, None, http::HeaderMap::new()),
        )
        .await
        .unwrap()
        .output;
        assert_eq!(current.version_id.as_deref(), Some(last.as_str()));
        assert_eq!(current.content_length, Some(11));
        let historical = head_object(
            &state,
            head_object_request(key, Some(&first), http::HeaderMap::new()),
        )
        .await
        .unwrap()
        .output;
        assert_eq!(historical.version_id.as_deref(), Some(first.as_str()));
        assert_eq!(historical.content_length, Some(4));
        let claims = crate::store::primary_pins::claim(db, 2, 0).await.unwrap();
        assert_eq!(
            claims.iter().map(|c| c.cid.as_str()).collect::<Vec<_>>(),
            [PIN_CID]
        );
        assert!(!crate::store::hot_unpin::has_due(db).await.unwrap());
    }

    #[tokio::test]
    async fn async_primary_put_commits_root_with_version_and_rolls_back_if_queue_fails() {
        let kubo = kubo_server(PIN_CID).await;
        let mut cfg = crate::config::Config::default_for_test();
        cfg.kubo.rpc_url = kubo.uri();
        cfg.storage.primary_pin_mode = crate::config::PrimaryPinMode::Async;
        let state = AppState::new(&cfg).await.unwrap();
        let db = state.store.db();
        crate::store::bucket::create(db, "bucket", None)
            .await
            .unwrap();
        db.execute_unprepared("CREATE TRIGGER reject_queue BEFORE INSERT ON primary_pins BEGIN SELECT RAISE(ABORT,'rejected'); END").await.unwrap();
        assert!(
            put_object(&state, put_request("object", None))
                .await
                .is_err()
        );
        assert!(matches!(
            crate::store::object::get_latest(db, "bucket", "object").await,
            Err(AppError::NoSuchKey(_))
        ));
        db.execute_unprepared("DROP TRIGGER reject_queue")
            .await
            .unwrap();
        let response = put_object(&state, put_request("object", None))
            .await
            .unwrap();
        assert_eq!(response.output.e_tag.unwrap().value(), PIN_CID);
        let root = db.query_one(Statement::from_string(db.get_database_backend(),
            "SELECT primary_pins.cid FROM primary_pins JOIN objects ON objects.cid=primary_pins.cid WHERE state='pending' AND objects.key='object'"))
            .await.unwrap().unwrap();
        assert_eq!(root.try_get_by::<String, _>(0).unwrap(), PIN_CID);
        use wiremock::{Mock, ResponseTemplate, matchers::path};
        Mock::given(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"Hash":"not-a-cid"})),
            )
            .with_priority(1)
            .expect(1)
            .mount(&kubo)
            .await;
        let mut encrypted_overwrite = put_request("object", None);
        encrypted_overwrite
            .headers
            .insert("x-amz-server-side-encryption", "AES256".parse().unwrap());
        assert!(put_object(&state, encrypted_overwrite).await.is_err());
        assert_eq!(
            crate::store::object::get_latest(db, "bucket", "object")
                .await
                .unwrap()
                .cid,
            PIN_CID
        );
        assert!(
            kubo.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|r| r.url.path() == "/api/v0/add"
                    && r.url.query_pairs().any(|(k, v)| k == "pin" && v == "false"))
        );
    }

    #[tokio::test]
    async fn synchronous_put_rejects_a_malformed_root_before_publication() {
        let kubo = kubo_server("not-a-cid").await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        let error = put_object(&state, put_request("invalid-root", None))
            .await
            .unwrap_err();
        assert_eq!(error.code().as_str(), "InternalError");
        assert!(matches!(
            crate::store::object::get_latest(state.store.db(), "bucket", "invalid-root").await,
            Err(AppError::NoSuchKey(_))
        ));
    }

    #[tokio::test]
    async fn put_object_pinned_add_failure_never_removes_shared_content() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .and(wiremock::matchers::query_param("pin", "true"))
            .respond_with(
                ResponseTemplate::new(500)
                    .set_body_string("kubo-body-marker-do-not-leak http://127.0.0.1:5001"),
            )
            .expect(1)
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/rm"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&kubo)
            .await;

        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        let error = put_object(&state, put_request("pin-add-failure", None))
            .await
            .expect_err("a failed pinned add must fail PutObject");

        assert_eq!(error.code().as_str(), "InternalError");
        assert_eq!(error.message(), Some("internal storage backend error"));
        assert!(
            crate::store::import::ownership::try_admit_lifecycle_mutation(
                state.store.db(),
                "bucket",
                "pin-add-failure",
                "recovery",
                1,
                chrono::Utc::now(),
            )
            .await
            .unwrap()
            .is_some(),
            "failed streaming PUT must release its ownership"
        );
        assert!(
            !error.to_string().contains("kubo-body-marker-do-not-leak")
                && !error.to_string().contains("127.0.0.1"),
            "PutObject must not expose Kubo body or endpoint: {error}"
        );
        assert!(
            kubo.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/pin/rm"),
            "standard PutObject must never unpin a CID after a failed pinned add"
        );
    }

    #[tokio::test]
    async fn put_object_publication_failure_never_removes_the_pinned_cid() {
        use sea_orm::ConnectionTrait;

        let kubo = kubo_server(PIN_CID).await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        state
            .store
            .db()
            .execute_unprepared(
                "CREATE TRIGGER fail_object_publication BEFORE INSERT ON objects \
                 BEGIN SELECT RAISE(ABORT, 'publication write rejected'); END",
            )
            .await
            .unwrap();

        let error = put_object(&state, put_request("publication-failure", None))
            .await
            .expect_err("a publication database failure must fail PutObject");

        assert_eq!(error.code().as_str(), "InternalError");
        let requests = kubo.received_requests().await.unwrap();
        assert!(
            requests
                .iter()
                .any(|request| request.url.path() == "/api/v0/add"
                    && request
                        .url
                        .query_pairs()
                        .any(|(k, v)| k == "pin" && v == "true")),
            "the fixture must reach the successful local pin before publication fails"
        );
        assert!(
            requests
                .iter()
                .all(|request| request.url.path() != "/api/v0/pin/rm"),
            "standard PutObject must never unpin a CID after publication failure"
        );
    }

    #[tokio::test]
    async fn pinning_put_request_and_automatic_policies_create_expected_file_refs() {
        let request_kubo = kubo_server(PIN_CID).await;
        let request_state = pinning_state(request_kubo.uri(), "request", "one", "").await;

        put_object(&request_state, put_request("ordinary", None))
            .await
            .unwrap();
        assert!(
            pin_sources_for_latest(&request_state, "ordinary")
                .await
                .is_empty()
        );
        put_object(
            &request_state,
            put_request("manual", Some("ipfs-s3%3Apin=true&ipfs-s3%3Aduration=2h")),
        )
        .await
        .unwrap();
        assert_eq!(
            pin_sources_for_latest(&request_state, "manual").await,
            vec!["manual"]
        );

        let always_kubo = kubo_server(PIN_CID).await;
        let always_state = pinning_state(always_kubo.uri(), "always", "one", "").await;
        put_object(
            &always_state,
            put_request(
                "combined",
                Some("team=storage&ipfs-s3%3Apin=true&ipfs-s3%3Aduration=2h"),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            pin_sources_for_latest(&always_state, "combined").await,
            vec!["automatic", "manual"]
        );
        assert_eq!(pin_resources(always_state.store.db()).await.len(), 1);
    }

    #[tokio::test]
    async fn pinning_put_invalid_tag_control_and_policy_fail_before_kubo_add() {
        let kubo = kubo_server("bafy-never-added").await;
        let state = pinning_state(kubo.uri(), "request", "one", "matched/").await;

        for request in [
            put_request("matched/malformed", Some("team=%GG")),
            put_request("matched/control", Some("ipfs-s3%3Aduration=1h")),
            put_request("unmatched", Some("ipfs-s3%3Apin=true")),
        ] {
            let error = put_object(&state, request).await.unwrap_err();
            assert_eq!(error.code().as_str(), "InvalidArgument");
        }

        assert!(
            kubo.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/add")
        );
    }

    #[tokio::test]
    async fn pinning_put_rejects_duplicate_tagging_before_kubo() {
        let kubo = kubo_server("bafy-never-added").await;
        let state = pinning_state(kubo.uri(), "request", "one", "").await;
        let mut request = put_request("duplicate-tags", Some("team=legal"));
        request
            .headers
            .append("x-amz-tagging", http::HeaderValue::from_static("team=%GG"));

        let error = put_object(&state, request).await.unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidArgument");
        assert_eq!(
            error.message(),
            Some("invalid pinning request: duplicate x-amz-tagging header")
        );
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pinning_copy_rejects_duplicate_tagging_before_kubo_or_publish() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "request", "one", "dest/").await;
        seed_copy_source(&state, "source", "bafy-shared", &[]).await;
        let mut request = copy_request("source", "dest/duplicate-tags", Some("COPY"), Some(""));
        request.headers.append(
            "x-amz-tagging",
            http::HeaderValue::from_static("team=missed"),
        );

        let error = copy_object(&state, request).await.unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidArgument");
        assert_eq!(
            error.message(),
            Some("invalid pinning request: duplicate x-amz-tagging header")
        );
        assert!(
            crate::store::object::get_latest(state.store.db(), "bucket", "dest/duplicate-tags")
                .await
                .is_err()
        );
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pinning_copy_rejects_duplicate_tagging_directive_before_kubo_or_publish() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "request", "one", "dest/").await;
        seed_copy_source(&state, "source", "bafy-shared", &[]).await;
        let mut request = copy_request("source", "dest/duplicate-directive", Some("COPY"), None);
        request.headers.append(
            "x-amz-tagging-directive",
            http::HeaderValue::from_static("REPLACE"),
        );

        let error = copy_object(&state, request).await.unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidArgument");
        assert_eq!(
            error.message(),
            Some("invalid pinning request: duplicate x-amz-tagging-directive header")
        );
        assert!(
            crate::store::object::get_latest(
                state.store.db(),
                "bucket",
                "dest/duplicate-directive"
            )
            .await
            .is_err()
        );
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pinning_overwrite_releases_old_refs_and_publishes_new_latest_together() {
        let kubo = kubo_server(PIN_CID).await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        publish_seed(&state, "old-object", "key", OTHER_PIN_CID, Vec::new()).await;
        assert_eq!(
            pin_references(state.store.db(), "old-object").await.len(),
            1
        );

        put_object(
            &state,
            put_request("key", Some("ipfs-s3%3Apin=true&ipfs-s3%3Aduration=2h")),
        )
        .await
        .unwrap();

        assert!(
            pin_references(state.store.db(), "old-object")
                .await
                .is_empty()
        );
        assert!(
            pin_resources(state.store.db())
                .await
                .iter()
                .all(|resource| resource.cid != OTHER_PIN_CID)
        );
        let latest = crate::store::object::get_latest(state.store.db(), "bucket", "key")
            .await
            .unwrap();
        assert_eq!(latest.cid, PIN_CID);
        assert_ne!(latest.id, "old-object");
        assert_eq!(
            pin_sources_for_latest(&state, "key").await,
            vec!["automatic", "manual"]
        );
    }

    #[tokio::test]
    async fn pinning_copy_directives_preserve_unknown_legacy_controls_without_replay() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "request", "one", "dest/").await;
        let source_tags = vec![
            crate::pinning::tags::ObjectTag::new("team", "source"),
            crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
        ];
        publish_seed(
            &state,
            "source-source",
            "source",
            PIN_CID,
            vec![crate::pinning::tags::ObjectTag::new("team", "source")],
        )
        .await;
        crate::store::pinning::tags::replace_object_tags(
            state.store.db(),
            "source-source",
            &source_tags,
        )
        .await
        .unwrap();
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();

        let default_copy = copy_object(&state, copy_request("source", "dest/default", None, None))
            .await
            .unwrap();
        uuid::Uuid::parse_str(default_copy.output.version_id.as_deref().unwrap()).unwrap();
        assert!(!default_copy.headers.contains_key("x-ipfs3-pin-warning"));
        let explicit_copy = copy_object(
            &state,
            copy_request("source", "dest/copy", Some("COPY"), Some("")),
        )
        .await
        .unwrap();
        assert!(!explicit_copy.headers.contains_key("x-ipfs3-pin-warning"));
        copy_object(
            &state,
            copy_request(
                "source",
                "dest/replaced",
                Some("REPLACE"),
                Some("team=replaced&ipfs-s3%3Apin=true"),
            ),
        )
        .await
        .unwrap();
        for request in [
            copy_request("source", "dest/reject-tags", None, Some("team=override")),
            copy_request(
                "source",
                "dest/reject-copy-tags",
                Some("COPY"),
                Some("team=override"),
            ),
            copy_request("source", "dest/missing", Some("REPLACE"), None),
            copy_request("source", "dest/invalid", Some("MERGE"), None),
        ] {
            let error = copy_object(&state, request).await.unwrap_err();
            assert_eq!(error.code().as_str(), "InvalidArgument");
        }
        copy_object(
            &state,
            copy_request("source", "dest/empty", Some("REPLACE"), Some("")),
        )
        .await
        .unwrap();

        for key in ["dest/default", "dest/copy"] {
            let object = crate::store::object::get_latest(state.store.db(), "bucket", key)
                .await
                .unwrap();
            assert_eq!(object.cid, PIN_CID);
            assert_eq!(
                crate::store::pinning::tags::list_object_tags(state.store.db(), &object.id)
                    .await
                    .unwrap(),
                vec![
                    crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
                    crate::pinning::tags::ObjectTag::new("team", "source"),
                ]
            );
            let version = object_version::Entity::find()
                .filter(object_version::Column::ObjectId.eq(&object.id))
                .one(state.store.db())
                .await
                .unwrap()
                .unwrap();
            let decision =
                crate::store::pinning::decision::read_for_version(state.store.db(), &version.id)
                    .await
                    .unwrap()
                    .unwrap();
            assert!(decision.legacy_unknown);
            assert_eq!(decision.warning, None);
            assert!(decision.effective_intents.is_empty());
            assert!(pin_sources_for_latest(&state, key).await.is_empty());
        }
        assert!(
            crate::store::pinning::tags::list_object_tags(
                state.store.db(),
                &crate::store::object::get_latest(state.store.db(), "bucket", "dest/empty")
                    .await
                    .unwrap()
                    .id,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            crate::store::pinning::tags::list_object_tags(
                state.store.db(),
                &crate::store::object::get_latest(state.store.db(), "bucket", "dest/replaced")
                    .await
                    .unwrap()
                    .id,
            )
            .await
            .unwrap(),
            vec![
                crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
                crate::pinning::tags::ObjectTag::new("team", "replaced"),
            ]
        );
        assert_eq!(
            pin_sources_for_latest(&state, "dest/replaced").await,
            vec!["manual"]
        );
        assert!(
            pin_sources_for_latest(&state, "dest/empty")
                .await
                .is_empty()
        );
        let resources = pin_resources(state.store.db()).await;
        assert_eq!(resources.len(), 1);
        assert_eq!(
            (resources[0].provider.as_str(), resources[0].logical_size),
            ("alpha", 4)
        );
        let requests = kubo.received_requests().await.unwrap();
        assert_eq!(requests.len(), 4);
        assert!(
            requests
                .iter()
                .all(|request| request.url.path() == "/api/v0/pin/add"),
            "copy must only touch the local Kubo pin endpoint synchronously"
        );
    }

    #[tokio::test]
    async fn pinning_copy_reuses_the_accepted_resource_without_another_submit() {
        use crate::store::pinning::resources::{Outcome, claim, settle};

        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "request", "one", "dest/").await;
        let source_tags = vec![crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true")];
        seed_copy_source(&state, "source", PIN_CID, &source_tags).await;
        copy_object(
            &state,
            copy_request(
                "source",
                "dest/first",
                Some("REPLACE"),
                Some("ipfs-s3%3Apin=true"),
            ),
        )
        .await
        .unwrap();
        let db = state.store.db();
        let now = Utc::now();
        let limits = &state.pinning.provider_limits()["alpha"];
        let submission = claim(
            db,
            "alpha",
            limits,
            now,
            now + chrono::TimeDelta::minutes(1),
        )
        .await
        .unwrap()
        .unwrap();
        settle(
            db,
            &submission,
            Outcome::Submitted("remote-request".into()),
            now,
        )
        .await
        .unwrap();

        copy_object(
            &state,
            copy_request(
                "source",
                "dest/second",
                Some("REPLACE"),
                Some("ipfs-s3%3Apin=true"),
            ),
        )
        .await
        .unwrap();

        for key in ["dest/first", "dest/second"] {
            let object = crate::store::object::get_latest(db, "bucket", key)
                .await
                .unwrap();
            let references = pin_references(db, &object.id).await;
            assert_eq!(references.len(), 1);
            assert_eq!(
                (references[0].provider.as_str(), references[0].cid.as_str()),
                ("alpha", PIN_CID)
            );
        }
        let resources = pin_resources(db).await;
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].status, "accepted");
        assert_eq!(resources[0].handle.as_deref(), Some("remote-request"));
        assert!(resources[0].action.is_none());
    }

    #[tokio::test]
    async fn unversioned_simple_delete_is_idempotent_and_removes_hidden_null() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        publish_seed(
            &state,
            "unversioned-delete",
            "key",
            PIN_CID,
            vec![crate::pinning::tags::ObjectTag::new("team", "storage")],
        )
        .await;
        assert_eq!(
            pin_references(state.store.db(), "unversioned-delete")
                .await
                .len(),
            1
        );

        let exact_error = delete_object(&state, delete_object_version_request("key", Some("null")))
            .await
            .unwrap_err();
        assert_eq!(exact_error.code().as_str(), "InvalidArgument");
        assert_eq!(
            crate::store::object::get_latest(state.store.db(), "bucket", "key")
                .await
                .unwrap()
                .id,
            "unversioned-delete"
        );

        let first = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output;
        assert_eq!(first, DeleteObjectOutput::default());
        let second = delete_object(&state, delete_object_request("key"))
            .await
            .expect("missing unversioned simple delete is idempotent")
            .output;
        assert_eq!(second, DeleteObjectOutput::default());
        assert!(matches!(
            crate::store::object::get_latest(state.store.db(), "bucket", "key").await,
            Err(crate::error::AppError::NoSuchKey(_))
        ));
        assert_eq!(
            object_version::Entity::find()
                .filter(object_version::Column::Bucket.eq("bucket"))
                .filter(object_version::Column::Key.eq("key"))
                .count(state.store.db())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            object_tag::Entity::find()
                .filter(object_tag::Column::ObjectId.eq("unversioned-delete"))
                .count(state.store.db())
                .await
                .unwrap(),
            0
        );
        assert!(
            pin_references(state.store.db(), "unversioned-delete")
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn enabled_simple_delete_always_creates_new_opaque_marker() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        publish_seed(&state, "enabled-delete", "key", PIN_CID, vec![]).await;
        let before = pin_references(state.store.db(), "enabled-delete").await;
        assert_eq!(before.len(), 1);

        let first = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output;
        assert_eq!(first.delete_marker, Some(true));
        let first_marker = first.version_id.expect("first marker version ID");
        uuid::Uuid::parse_str(&first_marker).unwrap();
        assert!(matches!(
            crate::store::object::get_latest(state.store.db(), "bucket", "key").await,
            Err(crate::error::AppError::NoSuchKey(_))
        ));
        assert_eq!(
            pin_references(state.store.db(), "enabled-delete").await,
            before
        );

        let second = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output;
        assert_eq!(second.delete_marker, Some(true));
        let second_marker = second.version_id.expect("second marker version ID");
        uuid::Uuid::parse_str(&second_marker).unwrap();
        assert_ne!(first_marker, second_marker);
        let versions = object_version::Entity::find()
            .filter(object_version::Column::Bucket.eq("bucket"))
            .filter(object_version::Column::Key.eq("key"))
            .order_by_asc(object_version::Column::Sequence)
            .all(state.store.db())
            .await
            .unwrap();
        assert_eq!(versions.len(), 3);
        assert_eq!(
            versions
                .iter()
                .filter(|version| version.kind == "delete_marker")
                .count(),
            2
        );
        assert_eq!(
            versions
                .iter()
                .find(|version| version.is_latest)
                .and_then(|version| version.version_id.as_deref()),
            Some(second_marker.as_str())
        );
    }

    #[tokio::test]
    async fn suspended_simple_delete_replaces_null_and_releases_only_displaced_null() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        publish_seed(&state, "opaque-old", "key", PIN_CID, vec![]).await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Suspended,
        )
        .await
        .unwrap();
        publish_seed(
            &state,
            "null-old",
            "key",
            OTHER_PIN_CID,
            vec![crate::pinning::tags::ObjectTag::new("team", "null")],
        )
        .await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        publish_seed(&state, "opaque-current", "key", PIN_CID, vec![]).await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Suspended,
        )
        .await
        .unwrap();

        let db = state.store.db();
        let retained = [
            pin_references(db, "opaque-old").await,
            pin_references(db, "opaque-current").await,
        ];
        assert_eq!(retained.each_ref().map(Vec::len), [1, 1]);
        assert_eq!(pin_references(db, "null-old").await.len(), 1);
        let output = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output;
        assert_eq!(output.delete_marker, Some(true));
        assert_eq!(output.version_id.as_deref(), Some("null"));
        let versions = object_version::Entity::find()
            .filter(object_version::Column::Bucket.eq("bucket"))
            .filter(object_version::Column::Key.eq("key"))
            .order_by_asc(object_version::Column::Sequence)
            .all(state.store.db())
            .await
            .unwrap();
        assert_eq!(versions.len(), 3);
        let null = versions
            .iter()
            .find(|version| version.version_id.is_none())
            .unwrap();
        assert_eq!(null.kind, "delete_marker");
        assert!(null.is_latest);
        assert!(matches!(
            crate::store::object::get_latest(state.store.db(), "bucket", "key").await,
            Err(crate::error::AppError::NoSuchKey(_))
        ));
        assert_eq!(
            [
                pin_references(db, "opaque-old").await,
                pin_references(db, "opaque-current").await
            ],
            retained
        );
        assert!(pin_references(db, "null-old").await.is_empty());
        assert_eq!(
            object_tag::Entity::find()
                .filter(object_tag::Column::ObjectId.eq("null-old"))
                .count(state.store.db())
                .await
                .unwrap(),
            0
        );

        let resources_before_marker_replacement = pin_resources(db).await;
        let replacement = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output;
        assert_eq!(replacement.delete_marker, Some(true));
        assert_eq!(replacement.version_id.as_deref(), Some("null"));
        assert_eq!(
            [
                pin_references(db, "opaque-old").await,
                pin_references(db, "opaque-current").await
            ],
            retained
        );
        assert_eq!(pin_resources(db).await, resources_before_marker_replacement);
        assert_eq!(
            object_version::Entity::find()
                .filter(object_version::Column::Bucket.eq("bucket"))
                .filter(object_version::Column::Key.eq("key"))
                .count(state.store.db())
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn delete_never_calls_pin_rm() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        publish_seed(&state, "never-unpin", "key", PIN_CID, vec![]).await;
        let content_version = object_version::Entity::find()
            .filter(object_version::Column::ObjectId.eq("never-unpin"))
            .one(state.store.db())
            .await
            .unwrap()
            .unwrap()
            .version_id
            .unwrap();
        let marker = delete_object(&state, delete_object_request("key"))
            .await
            .unwrap()
            .output
            .version_id
            .unwrap();
        delete_object(
            &state,
            delete_object_version_request("key", Some(&content_version)),
        )
        .await
        .unwrap();
        delete_object(&state, delete_object_version_request("key", Some(&marker)))
            .await
            .unwrap();

        assert!(
            kubo.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/pin/rm")
        );
    }

    #[tokio::test]
    async fn pinning_delete_operations_release_only_removed_file_refs_without_kubo_unpin() {
        let kubo = kubo_server("unused-add-response").await;
        let state = pinning_state(kubo.uri(), "always", "one", "").await;
        publish_seed(&state, "delete-a", "a", PIN_CID, Vec::new()).await;
        publish_seed(&state, "delete-b", "b", PIN_CID, Vec::new()).await;
        let db = state.store.db();
        let retained = pin_references(db, "delete-b").await;
        assert_eq!(pin_references(db, "delete-a").await.len(), 1);
        assert_eq!(retained.len(), 1);
        assert_eq!(pin_resources(db).await.len(), 1);

        delete_object(&state, delete_object_request("a"))
            .await
            .unwrap();
        delete_object(&state, delete_object_request("missing"))
            .await
            .expect("missing unversioned simple delete is idempotent");
        assert!(pin_references(db, "delete-a").await.is_empty());
        assert_eq!(pin_references(db, "delete-b").await, retained);
        assert_eq!(pin_resources(db).await.len(), 1);

        let output = delete_objects(
            &state,
            delete_objects_request(&["missing", "b", "b"], false),
        )
        .await
        .unwrap()
        .output;
        assert_eq!(
            output
                .deleted
                .unwrap()
                .into_iter()
                .map(|object| object.key.unwrap())
                .collect::<Vec<_>>(),
            vec!["missing", "b", "b"]
        );
        assert!(pin_references(db, "delete-b").await.is_empty());
        assert!(pin_resources(db).await.is_empty());
        assert!(
            kubo.received_requests()
                .await
                .unwrap()
                .iter()
                .all(|request| request.url.path() != "/api/v0/pin/rm")
        );
    }

    #[tokio::test]
    async fn add_plain_object_stream_counts_pins_and_returns_cid() {
        use futures_util::stream;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"Hash\":\"QmPlain\",\"Size\":\"5\"}\n"),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[\"QmPlain\"]}"))
            .mount(&kubo)
            .await;

        let state = test_state(kubo.uri()).await;
        let stored = add_plain_object_stream(
            &state,
            stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"hello",
            ))]),
        )
        .await
        .unwrap();

        assert_eq!(stored.cid, "QmPlain");
        assert_eq!(stored.size, 5);

        let requests = kubo.received_requests().await.unwrap();
        assert!(
            requests
                .iter()
                .any(|request| request.url.path() == "/api/v0/add")
        );
        assert!(requests.iter().any(|request| {
            request.url.path() == "/api/v0/pin/add" && request.url.query() == Some("arg=QmPlain")
        }));
    }

    #[tokio::test]
    async fn publish_plain_object_writes_latest_metadata() {
        use futures_util::stream;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"Hash\":\"QmPlain\",\"Size\":\"5\"}\n"),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[\"QmPlain\"]}"))
            .mount(&kubo)
            .await;

        let state = test_state(kubo.uri()).await;
        crate::store::bucket::create(state.store.db(), "test-bucket", None)
            .await
            .unwrap();
        let stored = add_plain_object_stream(
            &state,
            stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"hello",
            ))]),
        )
        .await
        .unwrap();

        publish_plain_object(
            &state,
            "test-bucket",
            "prefix/file.txt",
            None,
            None,
            &stored,
            false,
        )
        .await
        .unwrap();

        let obj =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "prefix/file.txt")
                .await
                .unwrap();
        assert_eq!(obj.cid, "QmPlain");
        assert_eq!(obj.size, 5);
        assert_eq!(obj.etag, "QmPlain");
        assert!(!obj.encrypted);
        assert!(obj.key_wrap.is_none());
    }

    #[tokio::test]
    async fn pin_add_error_does_not_remove_a_possibly_shared_cid() {
        use futures_util::stream;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"Hash\":\"QmShared\",\"Size\":\"5\"}\n"),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(500).set_body_string("pin failed"))
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/rm"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&kubo)
            .await;

        let state = test_state(kubo.uri()).await;
        let err: s3s::S3Error = add_plain_object_stream(
            &state,
            stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"hello",
            ))]),
        )
        .await
        .unwrap_err()
        .into();

        assert_eq!(err.code().as_str(), "InternalError");
        let requests = kubo.received_requests().await.unwrap();
        assert!(!requests.iter().any(|request| {
            request.url.path() == "/api/v0/pin/rm" && request.url.query() == Some("arg=QmShared")
        }));
    }

    #[tokio::test]
    async fn publish_failure_keeps_the_successfully_pinned_cid() {
        use futures_util::stream;
        use sea_orm::ConnectionTrait;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"Hash\":\"QmShared\",\"Size\":\"5\"}\n"),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[\"QmShared\"]}"))
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/rm"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&kubo)
            .await;

        let state = test_state(kubo.uri()).await;
        let stored = add_plain_object_stream(
            &state,
            stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"hello",
            ))]),
        )
        .await
        .unwrap();

        state
            .store
            .db()
            .execute_unprepared("DROP TABLE objects")
            .await
            .unwrap();
        let result = publish_plain_object(
            &state,
            "test-bucket",
            "prefix/file.txt",
            None,
            None,
            &stored,
            false,
        )
        .await;

        assert!(result.is_err());
        let requests = kubo.received_requests().await.unwrap();
        assert!(!requests.iter().any(|request| {
            request.url.path() == "/api/v0/pin/rm" && request.url.query() == Some("arg=QmShared")
        }));
    }

    #[test]
    fn rfc3986_url_encoding_uses_utf8_uppercase_hex_and_unreserved_passthrough() {
        assert_eq!(
            rfc3986_url_encode("AZaz09-._~/ %()é"),
            "AZaz09-._~%2F%20%25%28%29%C3%A9"
        );
    }

    #[tokio::test]
    async fn ordinary_lists_hide_noncurrent_and_markers() {
        use crate::store::object_version::BucketVersioningState;

        let state = list_state_with_keys(&[]).await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "bucket",
            BucketVersioningState::Enabled,
        )
        .await
        .unwrap();

        for (id, key, cid) in [
            ("visible-old", "visible", "QmVisibleOld"),
            ("visible-new", "visible", "QmVisibleNew"),
            ("deleted-content", "deleted", "QmDeleted"),
        ] {
            publish_versioned_read_object(&state, id, key, cid, false, None, None, vec![]).await;
        }
        state
            .store
            .db()
            .transaction(|txn| {
                Box::pin(async move {
                    crate::store::object_version::install_delete_marker(
                        txn,
                        BucketVersioningState::Enabled,
                        "bucket",
                        "deleted",
                        Utc::now(),
                    )
                    .await
                })
            })
            .await
            .unwrap();

        let v1 = list_objects(
            &state,
            list_v1_request(ListObjectsInput {
                bucket: "bucket".to_owned(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .output;
        assert_eq!(
            v1.contents
                .unwrap()
                .into_iter()
                .filter_map(|object| object.key)
                .collect::<Vec<_>>(),
            vec!["visible"]
        );

        let v2 = list_objects_v2(
            &state,
            list_v2_request(ListObjectsV2Input {
                bucket: "bucket".to_owned(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .output;
        assert_eq!(
            v2.contents
                .unwrap()
                .into_iter()
                .filter_map(|object| object.key)
                .collect::<Vec<_>>(),
            vec!["visible"]
        );
        assert_eq!(v2.key_count, Some(1));
    }
}
