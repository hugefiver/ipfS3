use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use futures_util::StreamExt;
use s3s::dto::*;
use s3s::{S3Request, S3Response, S3Result};
use sea_orm::TransactionTrait;
use sha2::{Digest, Sha256};

use crate::access;
use crate::crypto::EncryptionMode;
use crate::iam::Action;
use crate::lifecycle::model::MultipartUploadTargetIdentity;
use crate::pinning::config::ProviderLimitMap;
use crate::pinning::decision::{DecisionOrigin, ExtensionDecision};
use crate::pinning::policy::{PublicationContext, PublicationPolicy};
use crate::pinning::tags::ObjectTag;
use crate::state::AppState;
use crate::store::pinning::publication::{
    DecidedPublish, PinTargetSpec, PublicationObject, PublicationRequest, PublicationResult,
    ZipPublicationRequest,
};

use super::object::{
    ByteCounter, determine_encryption_mode, extract_custom_metadata, extract_sse_c_key,
};

// Only unsigned HTTP Create emits this prefix; signed uploads use bare UUIDs.
const ANONYMOUS_UPLOAD_PREFIX: &str = "anon-";

#[cfg(test)]
fn parse_decompress_upload_options(uri: &http::Uri) -> S3Result<(Option<String>, bool)> {
    let query = crate::s3::query::decoded_query_pairs(uri)?;
    let controls = crate::zip::options::parse_authenticated_zip_controls(
        &http::HeaderMap::new(),
        &query,
        &[],
        query.iter().any(|(name, _)| name == "decompress-zip"),
        false,
    )?;
    Ok(controls
        .map(|c| (c.target_prefix, c.result_enabled))
        .unwrap_or((None, true)))
}

fn invalid_pinning_argument(message: &str) -> s3s::S3Error {
    crate::error::AppError::InvalidPinningRequest(message.to_owned()).into()
}

fn raw_zip_input_too_large() -> s3s::S3Error {
    s3s::s3_error!(
        InvalidRequest,
        "ZIP raw archive input exceeds the byte limit"
    )
}

fn check_zip_input_progress(progress: &crate::zip::input_budget::ZipInputProgress) -> S3Result<()> {
    if progress.limit_exceeded() {
        return Err(raw_zip_input_too_large());
    }
    if !progress.clean_eof() {
        return Err(s3s::s3_error!(
            IncompleteBody,
            "ZIP source stream did not complete"
        ));
    }
    Ok(())
}

fn parse_publication_tags(headers: &http::HeaderMap, is_zip: bool) -> S3Result<Vec<ObjectTag>> {
    let mut values = headers.get_all("x-amz-tagging").iter();
    let Some(header) = values.next() else {
        return Ok(Vec::new());
    };
    if values.next().is_some() {
        return Err(invalid_pinning_argument("duplicate x-amz-tagging header"));
    }
    let value = header
        .to_str()
        .map_err(|_| invalid_pinning_argument("invalid x-amz-tagging header"))?;
    crate::zip::options::parse_authenticated_zip_tagging(value, is_zip)
}

/// Initiate a multipart upload.
///
/// Allocates a fresh `object_id` and `upload_id`, records the upload metadata
/// (encryption mode, wrapped key, content-type, user metadata) in the store,
/// and returns the `upload_id` to the client.
pub async fn create_multipart_upload(
    state: &Arc<AppState>,
    req: S3Request<CreateMultipartUploadInput>,
) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
    super::storage_class::require_standard_write(req.input.storage_class.as_ref())?;
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let content_type = req.input.content_type.clone();

    let query = crate::s3::query::decoded_query_pairs(&req.uri)?;
    let is_zip = query.iter().any(|(name, _)| name == "decompress-zip");
    let tags = parse_publication_tags(&req.headers, is_zip)?;
    let controls = crate::zip::options::parse_authenticated_zip_controls(
        &req.headers,
        &query,
        &tags,
        is_zip,
        state.pinning.zip_root_default(),
    )?;
    let decompress_zip_target = controls.as_ref().and_then(|c| c.target_prefix.clone());
    let decompress_zip_result = controls.as_ref().is_none_or(|c| c.result_enabled);
    let zip_options = controls
        .as_ref()
        .map(|c| c.options.clone())
        .unwrap_or(crate::zip::options::ZipOptions::Legacy);
    let subject = access::subject(state, &req)?;
    if subject.is_none()
        && (!access::anonymous_http(&req)
            || is_zip
            || tags.iter().any(|tag| tag.key.starts_with("ipfs-s3:")))
    {
        return Err(s3s::s3_error!(AccessDenied));
    }
    let scope = access::scope(state, &req, Some(bucket)).await?;
    let scope = if is_zip {
        scope.without_public_grants()
    } else {
        scope
    };
    crate::s3::route::authorize_zip(
        &scope,
        Action::CreateMultipartUpload,
        key,
        decompress_zip_target.as_deref(),
        match &zip_options {
            crate::zip::options::ZipOptions::Legacy => None,
            crate::zip::options::ZipOptions::V2(options) => Some(options),
        },
        Some(&tags),
    )?;

    let db = state.store.db();

    if decompress_zip_target.is_some()
        && [
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ]
        .iter()
        .any(|name| req.headers.contains_key(*name))
    {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "decompress-zip cannot be combined with server-side encryption"
        ));
    }
    let enc_mode = determine_encryption_mode(&req.headers)?;
    let metadata = extract_custom_metadata(&req.headers);
    let object_id = uuid::Uuid::new_v4().to_string();
    let id = uuid::Uuid::new_v4();
    let upload_id = if subject.is_some() {
        id.to_string()
    } else {
        format!("{ANONYMOUS_UPLOAD_PREFIX}{id}")
    };
    let principal = subject.unwrap_or(access::ANONYMOUS_ORIGIN).to_owned();
    if let crate::zip::options::ZipOptions::V2(requested_options) = zip_options {
        let prefix = decompress_zip_target
            .as_deref()
            .ok_or_else(|| s3s::s3_error!(InvalidRequest, "ZIP v2 requires decompress-zip"))?;
        let controls = controls
            .as_ref()
            .ok_or_else(|| s3s::s3_error!(InternalError, "missing ZIP controls"))?;
        let mut normalized_tags = tags.clone();
        normalized_tags.sort_by(|left, right| left.key.cmp(&right.key));
        let saved = crate::store::zip::execution::read_by_identity(
            db,
            &principal,
            "mpu",
            &requested_options.token,
        )
        .await?;
        let (zip_intent, upload_id, captured_config) = if let Some(saved) = &saved {
            if saved.owner != principal
                || saved.source != "mpu"
                || saved.token != requested_options.token
                || saved.bucket != *bucket
                || saved.source_key != *key
                || saved.request_fingerprint
                    != hex::encode(Sha256::digest(saved.request_contract.as_bytes()))
            {
                return Err(s3s::s3_error!(
                    OperationAborted,
                    "ZIP multipart Create request conflict"
                ));
            }
            let original = crate::store::multipart::v2_zip::read_by_upload(db, &saved.id)
                .await?
                .ok_or_else(|| s3s::s3_error!(OperationAborted, "missing ZIP multipart intake"))?;
            crate::s3::route::decompress_zip::replay_controls::direct_options(
                controls,
                &original.options()?,
            )?;
            let intent = original.zip_intent()?.ok_or_else(|| {
                s3s::s3_error!(
                    OperationAborted,
                    "ZIP capture needs_attention: missing original multipart intent"
                )
            })?;
            if intent.controls().targets_explicit != controls.targets_explicit {
                return Err(s3s::s3_error!(
                    OperationAborted,
                    "ZIP multipart Create request conflict"
                ));
            }
            (
                intent,
                original.original_upload_id,
                original.captured_config,
            )
        } else {
            let intent = crate::pinning::zip_policy::capture_zip_intent(
                state.pinning.effective_config(),
                state.pinning.decompress_zip_config(),
                state.pinning.control_mode(),
                crate::pinning::zip_policy::ZipCaptureContext {
                    bucket,
                    source_key: key,
                    target_prefix: prefix,
                    tags: &tags,
                },
                controls,
                DecisionOrigin::new(&principal, &upload_id),
            )
            .map_err(|_| invalid_pinning_argument("invalid ZIP intent capture"))?;
            let captured_config = serde_json::json!({
                "root_default": intent.controls().root.enabled(),
            })
            .to_string();
            (intent, upload_id, captured_config)
        };
        let options = zip_intent
            .v2_options()
            .ok_or_else(|| s3s::s3_error!(InternalError, "invalid ZIP v2 capture"))?;
        let contract = serde_json::to_string(&serde_json::json!({
            "version": 2,
            "owner": &principal,
            "bucket": bucket,
            "key": key,
            "target_prefix": prefix,
            "token": &options.token,
            "publish_source": options.publish_source,
            "publish_extracted": options.publish_extracted,
            "targets": requested_options.targets,
            "root_override": options.root_override,
            "content_type": &content_type,
            "metadata": &metadata,
            "tags": &normalized_tags,
        }))
        .map_err(|_| s3s::s3_error!(InternalError, "invalid ZIP v2 request contract"))?;
        if saved
            .as_ref()
            .is_some_and(|saved| saved.request_contract != contract)
        {
            return Err(s3s::s3_error!(
                OperationAborted,
                "ZIP multipart Create request conflict"
            ));
        }
        let original_id = crate::store::multipart::v2_zip::create_or_replay_with_zip_intent(
            db,
            &crate::store::multipart::v2_zip::Intake {
                upload_id,
                object_id,
                owner: principal,
                token: options.token.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target_prefix: prefix.to_owned(),
                request_contract: contract,
                options,
                captured_config,
                content_type,
                metadata,
                tags,
            },
            &zip_intent,
        )
        .await?;
        let original = crate::store::multipart::v2_zip::read_by_upload(db, &original_id)
            .await?
            .ok_or_else(|| s3s::s3_error!(OperationAborted, "missing ZIP multipart intake"))?;
        crate::s3::route::decompress_zip::replay_controls::direct_options(
            controls,
            &original.options()?,
        )?;
        let original_intent = original.zip_intent()?.ok_or_else(|| {
            s3s::s3_error!(
                OperationAborted,
                "ZIP capture needs_attention: missing original multipart intent"
            )
        })?;
        if original_intent.controls().targets_explicit != controls.targets_explicit {
            return Err(s3s::s3_error!(
                OperationAborted,
                "ZIP multipart Create request conflict"
            ));
        }
        return Ok(S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(bucket.clone()),
            key: Some(key.clone()),
            upload_id: Some(original.original_upload_id),
            ..Default::default()
        }));
    }
    let zip_intent = match (decompress_zip_target.as_deref(), controls.as_ref()) {
        (Some(prefix), Some(controls)) => Some(
            crate::pinning::zip_policy::capture_zip_intent(
                state.pinning.effective_config(),
                state.pinning.decompress_zip_config(),
                state.pinning.control_mode(),
                crate::pinning::zip_policy::ZipCaptureContext {
                    bucket,
                    source_key: key,
                    target_prefix: prefix,
                    tags: &tags,
                },
                controls,
                DecisionOrigin::new(&principal, &upload_id),
            )
            .map_err(|_| invalid_pinning_argument("invalid ZIP intent capture"))?,
        ),
        _ => None,
    };
    let decision = if let Some(intent) = &zip_intent {
        intent.source_decision().clone()
    } else {
        state
            .pinning
            .policy()
            .evaluate_publication_decision(
                PublicationContext {
                    bucket,
                    key,
                    tags: &tags,
                    is_decompress_zip: decompress_zip_target.is_some(),
                },
                DecisionOrigin::new(&principal, &upload_id),
            )
            .map_err(crate::error::AppError::from)?
            .1
    };

    state
        .pinning
        .effective_config()
        .validate_durable_intents(&decision.effective_intents)
        .map_err(|error| invalid_pinning_argument(&error.to_string()))?;

    // For SSE-S3 we generate a per-object key now and persist its wrapped form
    // so the same key can be reused for every part. SSE-C keys are supplied
    // per-request and are never stored; only their HMAC fingerprint is kept.
    let (key_wrap, sse_c_key_fingerprint) = match enc_mode {
        EncryptionMode::SseS3 => {
            let ok = state.master_key.generate_object_key();
            let wrapped = state
                .master_key
                .wrap(&ok)
                .map_err(|e| s3s::s3_error!(InternalError, "key wrap: {e}"))?;
            (Some(wrapped), None)
        }
        EncryptionMode::SseC => {
            let key = extract_sse_c_key(&req.headers)?;
            (None, Some(state.master_key.sse_c_key_fingerprint(&key)))
        }
        EncryptionMode::None => (None, None),
    };

    let txn = db.begin().await.map_err(crate::error::AppError::from)?;
    crate::store::import::ownership::lock_bucket_for_ownership(&txn, bucket).await?;
    if let Some(intent) = &zip_intent {
        let mut admission = crate::s3::route::decompress_zip::legacy_batch_admission(
            "mpu",
            &upload_id,
            &principal,
            bucket,
            key,
            intent.target_prefix(),
            intent.controls().root.enabled(),
        );
        admission.captured_options = serde_json::json!({
            "root_enabled": intent.controls().root.enabled(),
            "target_prefix": intent.target_prefix(),
            "result_enabled": intent.controls().result_enabled,
            "zip_intent": intent,
            "tags": tags,
        })
        .to_string();
        let original =
            crate::store::zip::BatchAdmission::admit_legacy_in_transaction(&txn, &admission)
                .await?;
        if crate::store::pinning::publication::decode_zip_capture_json(&original.captured_options)?
            != *intent
        {
            return Err(s3s::s3_error!(
                OperationAborted,
                "ZIP Create capture conflict"
            ));
        }
    }
    crate::store::multipart::create_upload_with_zip_intent(
        &txn,
        &upload_id,
        &object_id,
        bucket,
        key,
        enc_mode.as_str(),
        key_wrap.as_deref(),
        sse_c_key_fingerprint.as_deref(),
        content_type.as_deref(),
        metadata,
        &tags,
        decompress_zip_target.as_deref(),
        decompress_zip_result,
        Some(&decision),
        zip_intent.as_ref(),
    )
    .await?;
    txn.commit().await.map_err(crate::error::AppError::from)?;

    let server_side_encryption = if enc_mode == EncryptionMode::SseS3 {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    Ok(S3Response::with_headers(
        CreateMultipartUploadOutput {
            bucket: Some(bucket.clone()),
            key: Some(key.clone()),
            upload_id: Some(upload_id),
            server_side_encryption,
            ..Default::default()
        },
        super::object::pin_warning_headers(decision.warning),
    ))
}

async fn validate_sse_c_upload_key(
    state: &Arc<AppState>,
    upload_id: &str,
    headers: &http::HeaderMap,
) -> S3Result<crate::crypto::ObjectKey> {
    if determine_encryption_mode(headers)? != EncryptionMode::SseC {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "complete, unmixed SSE-C headers are required for this upload"
        ));
    }

    let key = extract_sse_c_key(headers)?;
    let candidate = state.master_key.sse_c_key_fingerprint(&key);
    let upload = crate::store::multipart::claim_sse_c_key_fingerprint(
        state.store.db(),
        upload_id,
        &candidate,
    )
    .await?;
    let persisted = upload.sse_c_key_fingerprint.as_deref().ok_or_else(|| {
        s3s::s3_error!(
            InternalError,
            "missing persisted SSE-C key fingerprint for multipart upload"
        )
    })?;
    let matches = state
        .master_key
        .verify_sse_c_key_fingerprint(persisted, &key)
        .map_err(|e| {
            s3s::s3_error!(
                InternalError,
                "invalid persisted SSE-C key fingerprint: {e}"
            )
        })?;
    if !matches {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "SSE-C customer key does not match multipart upload"
        ));
    }

    Ok(key)
}

/// Authenticate every SSE-C part before starting the root-object add request.
///
/// This keeps a corrupt part (or a legacy upload claimed by a key that did not
/// encrypt its existing parts) retryable without creating an unpinned root
/// object. Kubo content is addressed by CID, so the normal streaming complete
/// path can safely fetch the authenticated bytes again for re-encryption.
async fn authenticate_sse_c_parts(
    kubo: &crate::kubo::KuboClient,
    parts: &[(String, i64)],
    key: Arc<crate::crypto::ObjectKey>,
) -> S3Result<()> {
    preflight_sse_c_part_sizes(parts)?;

    for (cid, expected_size) in parts {
        let part_stream = crate::kubo::cat::stream_cat(kubo, cid, None).await?;
        let decrypted = crate::crypto::chunker::decrypt_chunk_stream(part_stream, key.clone());
        tokio::pin!(decrypted);
        let mut observed_size = 0_i64;
        while let Some(chunk) = decrypted.next().await {
            match chunk {
                Ok(chunk) => {
                    observed_size = checked_part_plaintext_size(observed_size, chunk.len())?;
                    if observed_size > *expected_size {
                        return Err(s3s::s3_error!(
                            InvalidPart,
                            "decrypted part exceeds recorded plaintext size"
                        ));
                    }
                }
                Err(crate::error::AppError::Crypto(_)) => {
                    return Err(s3s::s3_error!(
                        InvalidPart,
                        "failed to decrypt part during complete — SSE-C key may not match the key used to upload parts"
                    ));
                }
                Err(error @ crate::error::AppError::KuboRpc { .. }) => return Err(error.into()),
                Err(error) => {
                    return Err(s3s::s3_error!(
                        InternalError,
                        "failed to stream encrypted multipart part: {error}"
                    ));
                }
            }
        }
        if observed_size != *expected_size {
            return Err(s3s::s3_error!(
                InvalidPart,
                "decrypted part size {observed_size} does not match recorded size {expected_size}"
            ));
        }
    }

    Ok(())
}

fn preflight_sse_c_part_sizes(parts: &[(String, i64)]) -> S3Result<()> {
    if parts.iter().any(|(_, expected_size)| *expected_size < 0) {
        return Err(s3s::s3_error!(
            InvalidPart,
            "multipart part has a negative recorded plaintext size"
        ));
    }
    Ok(())
}

fn checked_part_plaintext_size(observed: i64, chunk_size: usize) -> S3Result<i64> {
    let chunk_size = i64::try_from(chunk_size)
        .map_err(|_| s3s::s3_error!(InvalidPart, "multipart part plaintext size overflow"))?;
    observed
        .checked_add(chunk_size)
        .ok_or_else(|| s3s::s3_error!(InvalidPart, "multipart part plaintext size overflow"))
}

fn upload_tags(
    upload: &crate::store::entities::multipart_upload::Model,
) -> S3Result<Vec<ObjectTag>> {
    crate::store::pinning::tags::tags_from_json(&upload.tags_json)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid persisted multipart upload tags"))
}

fn anonymous_continuation<T>(
    req: &S3Request<T>,
    scope: &crate::iam::Scope<'_>,
    upload: &crate::store::entities::multipart_upload::Model,
) -> S3Result<bool> {
    if access::anonymous_http(req) {
        return Ok(true);
    }
    // Only legacy, unclassified ordinary uploads support credential-free embedded callers.
    if req.credentials.is_none()
        && (!scope.is_unrestricted() || upload.decompress_zip_target.is_some())
    {
        return Err(s3s::s3_error!(
            AccessDenied,
            "authenticated principal is required"
        ));
    }
    Ok(false)
}

fn require_anonymous_upload(
    upload: &crate::store::entities::multipart_upload::Model,
) -> S3Result<()> {
    if !upload.upload_id.starts_with(ANONYMOUS_UPLOAD_PREFIX)
        || upload.decompress_zip_target.is_some()
    {
        return Err(s3s::s3_error!(AccessDenied));
    }
    Ok(())
}

/// Upload a single part of an initiated multipart upload.
///
/// The part bytes are streamed into Kubo (optionally encrypted first), the
/// resulting CID is recorded as the part's ETag. Sync mode and ZIP pin parts immediately.
pub async fn upload_part(
    state: &Arc<AppState>,
    req: S3Request<UploadPartInput>,
) -> S3Result<S3Response<UploadPartOutput>> {
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let upload_id = &req.input.upload_id;
    let part_number = req.input.part_number;

    // S3 requires part_number ∈ [1, 10000].
    if !(1..=10000).contains(&part_number) {
        return Err(s3s::s3_error!(
            InvalidPart,
            "part_number must be in [1, 10000], got {part_number}"
        ));
    }

    let db = state.store.db();
    let scope = access::scope(state, &req, Some(bucket)).await?;
    crate::s3::route::authorize_zip(&scope, Action::UploadPart, key, None, None, None)?;
    let upload = crate::store::multipart::get_upload_for_key(db, bucket, key, upload_id).await?;
    if anonymous_continuation(&req, &scope, &upload)? {
        require_anonymous_upload(&upload)?;
    }
    if scope.has_public_write_grant()
        && (upload.decompress_zip_target.is_some()
            || upload_tags(&upload)?
                .iter()
                .any(|tag| tag.key.starts_with("ipfs-s3:")))
    {
        crate::s3::route::authorize_zip(
            &scope.without_public_grants(),
            Action::UploadPart,
            key,
            None,
            None,
            None,
        )?;
    }

    let upload_target = MultipartUploadTargetIdentity {
        bucket: upload.bucket.clone(),
        key: upload.key.clone(),
        upload_id: upload.upload_id.clone(),
        initiated_at: upload.created_at,
    };

    let enc_mode = EncryptionMode::parse(&upload.encryption_mode);
    let sse_c_key = match enc_mode {
        EncryptionMode::SseC => {
            Some(validate_sse_c_upload_key(state, upload_id, &req.headers).await?)
        }
        EncryptionMode::None | EncryptionMode::SseS3 => None,
    };

    let body = req
        .input
        .body
        .ok_or_else(|| s3s::s3_error!(IncompleteBody, "request body is missing"))?;

    let (counter, count_handle) = ByteCounter::new();
    let stream = counter
        .wrap(body)
        .map(|chunk| chunk.map_err(std::io::Error::other));
    // This is a per-ZIP request bound, not a global MPU/disk quota. Measure
    // actual streamed bytes, including chunked uploads without Content-Length.
    let (stream, zip_progress): (futures_util::stream::BoxStream<'static, _>, _) =
        if upload.decompress_zip_target.is_some() {
            let (stream, progress) = crate::zip::input_budget::ZipInputBudget::new(
                Box::pin(stream),
                state.pinning.zip_extraction_limits().max_archive_bytes(),
            );
            (
                Box::pin(stream.map(|chunk| chunk.map_err(std::io::Error::other))),
                Some(progress),
            )
        } else {
            (Box::pin(stream), None)
        };

    let added = match enc_mode {
        EncryptionMode::None => crate::kubo::add::stream_add(&state.kubo, stream, 1).await,
        EncryptionMode::SseS3 => {
            let wrapped = upload.key_wrap.as_ref().ok_or_else(|| {
                s3s::s3_error!(InternalError, "missing wrapped key for SSE-S3 upload")
            })?;
            let ok = state
                .master_key
                .unwrap(wrapped)
                .map_err(|e| s3s::s3_error!(InternalError, "key unwrap: {e}"))?;
            let pinned = Box::pin(stream);
            let encrypted_stream =
                crate::crypto::chunker::encrypt_chunk_stream(pinned, Arc::new(ok));
            crate::kubo::add::stream_add(&state.kubo, encrypted_stream, 1).await
        }
        EncryptionMode::SseC => {
            let ok = sse_c_key.ok_or_else(|| {
                s3s::s3_error!(
                    InternalError,
                    "missing validated SSE-C key for multipart upload"
                )
            })?;
            let pinned = Box::pin(stream);
            let encrypted_stream =
                crate::crypto::chunker::encrypt_chunk_stream(pinned, Arc::new(ok));
            crate::kubo::add::stream_add(&state.kubo, encrypted_stream, 1).await
        }
    };

    if let Some(progress) = &zip_progress {
        check_zip_input_progress(progress)?;
    }
    let cid = added?;

    let part_size = count_handle.load(Ordering::Relaxed) as i64;

    let cid = if upload.decompress_zip_target.is_some()
        || state.pinning.effective_config().primary_pin_mode == crate::config::PrimaryPinMode::Sync
    {
        crate::kubo::pin::pin_add(&state.kubo, &cid).await?;
        cid
    } else {
        crate::kubo::add::canonical_added_cid(&cid)?
    };

    crate::store::multipart::upsert_part_for_active_upload(
        db,
        &upload_target,
        part_number,
        &cid,
        part_size,
        &cid,
    )
    .await?;

    let server_side_encryption = if enc_mode == EncryptionMode::SseS3 {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    Ok(S3Response::new(UploadPartOutput {
        e_tag: Some(ETag::Strong(cid.clone())),
        server_side_encryption,
        ..Default::default()
    }))
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompletedMultipartArchive {
    pub tags: Vec<ObjectTag>,
    pub publication_policy: PublicationPolicy,
    pub pin_decision: Option<ExtensionDecision>,
    pub zip_intent: Option<crate::pinning::zip_policy::CapturedZipIntent>,
    pub bucket: String,
    pub key: String,
    pub upload_id: String,
    pub upload_target: MultipartUploadTargetIdentity,
    pub encryption_object_id: String,
    pub completion_attempt_id: String,
    pub root_cid: String,
    pub total_size: i64,
    pub content_type: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub encrypted: bool,
    pub key_wrap: Option<String>,
    pub sse_c_key_fingerprint: Option<String>,
    pub decompress_zip_target: Option<String>,
    pub decompress_zip_result: bool,
    pub server_side_encryption: Option<ServerSideEncryption>,
    pub mutation_guard: crate::store::import::ownership::StandardMutationGuard,
    pub mutation_lease: Option<Arc<crate::store::import::ownership::MutationLease>>,
}

/// Verified, still-unpublished input artifact for ZIP v2 MPU.
/// The caller must separately own the authenticated Complete route, execution
/// claim, extraction, publication and upload finalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZipV2AssembledArchive {
    pub archive_cid: String,
    pub archive_size: i64,
    pub input_sha256: String,
}

const ZIP_TRAILER_WINDOW: usize = 65_557;

#[derive(Clone, Copy)]
enum ZipAssemblyFailure {
    InvalidPart,
    IncompleteBody,
}

struct ZipV2StreamAudit {
    hash: Sha256,
    size: i64,
    tail: Vec<u8>,
    eof: bool,
    failure: Option<ZipAssemblyFailure>,
}

impl ZipV2StreamAudit {
    fn new() -> Self {
        Self {
            hash: Sha256::new(),
            size: 0,
            tail: Vec::new(),
            eof: false,
            failure: None,
        }
    }

    fn observe(&mut self, bytes: &[u8]) -> Result<(), ZipAssemblyFailure> {
        let len = i64::try_from(bytes.len()).map_err(|_| ZipAssemblyFailure::InvalidPart)?;
        self.size = self
            .size
            .checked_add(len)
            .ok_or(ZipAssemblyFailure::InvalidPart)?;
        self.hash.update(bytes);
        if bytes.len() >= ZIP_TRAILER_WINDOW {
            self.tail.clear();
            self.tail
                .extend_from_slice(&bytes[bytes.len() - ZIP_TRAILER_WINDOW..]);
        } else {
            let drop = self
                .tail
                .len()
                .saturating_add(bytes.len())
                .saturating_sub(ZIP_TRAILER_WINDOW);
            self.tail.drain(..drop);
            self.tail.extend_from_slice(bytes);
        }
        Ok(())
    }

    fn finish(&self, expected_size: i64) -> S3Result<String> {
        if let Some(failure) = self.failure {
            return Err(zip_assembly_error(failure));
        }
        if !self.eof || self.size != expected_size {
            return Err(zip_assembly_error(ZipAssemblyFailure::IncompleteBody));
        }
        // A local-header-only prefix is not a complete ZIP. The extracting
        // route still owns full ZIP parsing; this only attests a bounded EOCD.
        if !self.tail.windows(4).enumerate().any(|(at, signature)| {
            signature == b"PK\x05\x06"
                && self
                    .tail
                    .get(at + 20..at + 22)
                    .and_then(|bytes| bytes.try_into().ok())
                    .map(u16::from_le_bytes)
                    .is_some_and(|comment| at + 22 + usize::from(comment) == self.tail.len())
        }) {
            return Err(zip_assembly_error(ZipAssemblyFailure::IncompleteBody));
        }
        Ok(hex::encode(self.hash.clone().finalize()))
    }
}

fn zip_assembly_error(failure: ZipAssemblyFailure) -> s3s::S3Error {
    match failure {
        ZipAssemblyFailure::InvalidPart => s3s::s3_error!(
            InvalidPart,
            "ZIP multipart part bytes or checksum do not match"
        ),
        ZipAssemblyFailure::IncompleteBody => s3s::s3_error!(
            IncompleteBody,
            "ZIP multipart CAT stream or ZIP trailer is incomplete"
        ),
    }
}

// Shared with the standard plaintext Complete path. ZIP v2 adds an observer
// rather than duplicating the Kubo CAT -> concat -> add transport.
fn plain_parts_concat_stream(
    kubo: crate::kubo::KuboClient,
    parts: Vec<(String, i64, Option<String>)>,
    audit: Option<Arc<std::sync::Mutex<ZipV2StreamAudit>>>,
) -> impl futures_util::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send + 'static {
    async_stream::stream! {
        for (cid, expected_size, expected_sha256) in parts {
            let part_stream = match crate::kubo::cat::stream_cat(&kubo, &cid, None).await {
                Ok(stream) => stream,
                Err(_) => {
                    if let Some(audit) = &audit {
                        audit.lock().unwrap().failure = Some(ZipAssemblyFailure::IncompleteBody);
                    }
                    yield Err(std::io::Error::other(crate::error::INTERNAL_STORAGE_BACKEND_ERROR));
                    return;
                }
            };
            tokio::pin!(part_stream);
            let mut observed = 0_i64;
            let mut part_hash = Sha256::new();
            while let Some(chunk) = part_stream.next().await {
                match chunk {
                    Ok(chunk) => {
                        if let Some(audit) = &audit {
                            let checked = i64::try_from(chunk.len()).ok().and_then(|len| observed.checked_add(len));
                            if checked.is_none_or(|size| size > expected_size) {
                                audit.lock().unwrap().failure = Some(ZipAssemblyFailure::InvalidPart);
                                yield Err(std::io::Error::other("ZIP multipart part size mismatch"));
                                return;
                            }
                            observed = checked.expect("checked above");
                            part_hash.update(&chunk);
                            let result = audit.lock().unwrap().observe(&chunk);
                            if let Err(failure) = result {
                                audit.lock().unwrap().failure = Some(failure);
                                yield Err(std::io::Error::other("ZIP multipart size overflow"));
                                return;
                            }
                        }
                        yield Ok(chunk);
                    }
                    Err(error) => {
                        if let Some(audit) = &audit {
                            audit.lock().unwrap().failure = Some(ZipAssemblyFailure::IncompleteBody);
                        }
                        yield Err(error);
                        return;
                    }
                }
            }
            if let Some(audit) = &audit
                && (observed != expected_size || expected_sha256.as_ref().is_some_and(|sha| {
                    use base64::Engine as _;
                    base64::engine::general_purpose::STANDARD.encode(part_hash.finalize()) != *sha
                }))
            {
                audit.lock().unwrap().failure = Some(ZipAssemblyFailure::InvalidPart);
                yield Err(std::io::Error::other("ZIP multipart part size or checksum mismatch"));
                return;
            }
        }
        if let Some(audit) = &audit {
            audit.lock().unwrap().eof = true;
        }
    }
}

/// Assemble only a captured ZIP v2 upload. This is deliberately
/// NOT called by legacy Complete or the generic S3 handler; routing must first
/// verify SigV4 and obtain the exact intake record for this upload.
pub async fn assemble_zip_v2_archive(
    state: &Arc<AppState>,
    req: &S3Request<CompleteMultipartUploadInput>,
    intake: &crate::store::multipart::v2_zip::Record,
) -> S3Result<ZipV2AssembledArchive> {
    crate::s3::http::reject_write_conditions(
        &req.headers,
        req.input.if_match.is_some() || req.input.if_none_match.is_some(),
    )?;
    let principal = super::object::principal_id(state, req)?;
    let db = state.store.db();
    let id = &req.input.upload_id;
    if intake.original_upload_id != *id
        || intake.active_upload_id.as_deref() != Some(id)
        || intake.owner != principal
        || intake.bucket != req.input.bucket
        || intake.archive_key != req.input.key
    {
        return Err(s3s::s3_error!(
            AccessDenied,
            "ZIP multipart intake identity mismatch"
        ));
    }
    let persisted = crate::store::multipart::v2_zip::read_by_upload(db, id)
        .await?
        .ok_or_else(|| s3s::s3_error!(NoSuchUpload, "ZIP multipart intake not found"))?;
    if persisted.original_upload_id != intake.original_upload_id
        || persisted.active_upload_id != intake.active_upload_id
        || persisted.owner != intake.owner
        || persisted.bucket != intake.bucket
        || persisted.archive_key != intake.archive_key
        || persisted.execution_id != intake.execution_id
        || persisted.request_fingerprint != intake.request_fingerprint
        || persisted.captured_options != intake.captured_options
        || persisted.captured_config != intake.captured_config
        || persisted.target_prefix != intake.target_prefix
        || persisted.token != intake.token
    {
        return Err(s3s::s3_error!(
            OperationAborted,
            "ZIP multipart intake changed"
        ));
    }
    let execution = crate::store::zip::execution::read(db, &intake.execution_id)
        .await?
        .ok_or_else(|| s3s::s3_error!(OperationAborted, "ZIP multipart execution missing"))?;
    let historical =
        crate::zip::options::decode_historical_zip_options(&intake.captured_options, None)
            .map_err(|_| s3s::s3_error!(InternalError, "invalid captured ZIP multipart options"))?;
    let options = intake.options()?;
    let intent = intake.zip_intent()?.ok_or_else(|| {
        s3s::s3_error!(
            OperationAborted,
            "ZIP capture needs_attention: missing original multipart intent"
        )
    })?;
    let captured_config: serde_json::Value = serde_json::from_str(&intake.captured_config)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid captured ZIP multipart config"))?;
    let contract: serde_json::Value = serde_json::from_str(&execution.request_contract)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid captured ZIP multipart contract"))?;
    if execution.id != *id
        || execution.source != "mpu"
        || execution.owner != principal
        || execution.bucket != req.input.bucket
        || execution.source_key != req.input.key
        || execution.token != intake.token
        || !matches!(execution.state.as_str(), "pending" | "admitted")
        || execution.terminal_result.is_some()
        || execution.request_fingerprint != intake.request_fingerprint
        || execution.captured_options != intake.captured_options
        || execution.request_fingerprint
            != hex::encode(Sha256::digest(execution.request_contract.as_bytes()))
        || options.token != intake.token
        || (!options.publish_source && !options.publish_extracted)
        || (matches!(
            options.targets,
            crate::zip::options::ZipTargets::Source | crate::zip::options::ZipTargets::Both
        ) && !options.publish_source)
        || (matches!(
            options.targets,
            crate::zip::options::ZipTargets::Extracted | crate::zip::options::ZipTargets::Both
        ) && !options.publish_extracted)
        || captured_config["root_default"]
            .as_bool()
            .is_none_or(|default| options.root_enabled != options.root_override.unwrap_or(default))
        || options.result_version != 2
        || contract["version"] != 2
        || contract["owner"] != principal
        || contract["bucket"] != req.input.bucket
        || contract["key"] != req.input.key
        || contract["target_prefix"] != intake.target_prefix
        || contract["publish_source"] != options.publish_source
        || contract["publish_extracted"] != options.publish_extracted
        || contract["token"] != intake.token
        || contract["targets"]
            != serde_json::json!(if intent.controls().targets_explicit {
                options.targets
            } else {
                crate::zip::options::ZipTargets::None
            })
        || contract["root_override"] != serde_json::json!(options.root_override)
    {
        return Err(s3s::s3_error!(
            OperationAborted,
            "ZIP multipart capture or execution mismatch"
        ));
    }
    let upload = crate::store::multipart::get_upload(db, id).await?;
    let mut tags = crate::store::pinning::tags::tags_from_json(&upload.tags_json)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid multipart upload tags"))?;
    tags.sort_by(|left, right| left.key.cmp(&right.key));
    let captured_tags = serde_json::to_value(&tags)
        .map_err(|_| s3s::s3_error!(InternalError, "invalid multipart upload tags"))?;
    if upload.upload_id != *id
        || upload.bucket != req.input.bucket
        || upload.key != req.input.key
        || upload.encryption_mode != "none"
        || upload.key_wrap.is_some()
        || upload.sse_c_key_fingerprint.is_some()
        || upload.decompress_zip_target.as_deref() != Some(intake.target_prefix.as_str())
        || upload.decompress_zip_result != intent.controls().result_enabled
        || crate::store::multipart::decision_from_upload(&upload)?.as_ref()
            != Some(intent.source_decision())
        || upload
            .zip_intent_json
            .as_deref()
            .map(crate::store::pinning::publication::decode_zip_capture_json)
            .transpose()?
            .as_ref()
            != Some(&intent)
        || contract["content_type"] != serde_json::json!(upload.content_type)
        || contract["metadata"] != serde_json::json!(upload.metadata)
        || contract["tags"] != captured_tags
    {
        return Err(s3s::s3_error!(
            InvalidRequest,
            "ZIP multipart upload configuration mismatch"
        ));
    }
    if [
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-customer-algorithm",
        "x-amz-server-side-encryption-customer-key",
        "x-amz-server-side-encryption-customer-key-md5",
    ]
    .iter()
    .any(|header| req.headers.contains_key(*header))
    {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "ZIP multipart cannot use server-side encryption"
        ));
    }
    let completed = req
        .input
        .multipart_upload
        .as_ref()
        .and_then(|body| body.parts.as_ref())
        .ok_or_else(|| s3s::s3_error!(InvalidRequest, "missing multipart upload parts"))?;
    if completed.is_empty() || completed.len() > 10_000 {
        return Err(s3s::s3_error!(
            InvalidRequest,
            "invalid ZIP multipart part count"
        ));
    }
    let mut previous = 0;
    for cp in completed {
        let pn = cp
            .part_number
            .ok_or_else(|| s3s::s3_error!(InvalidArgument, "missing ZIP multipart part number"))?;
        if pn <= previous || pn > 10_000 {
            return Err(s3s::s3_error!(
                InvalidPartOrder,
                "invalid ZIP multipart part order"
            ));
        }
        previous = pn;
    }
    let mut parts = Vec::with_capacity(completed.len());
    let mut total = 0_i64;
    for (index, cp) in completed.iter().enumerate() {
        let pn = cp.part_number.expect("validated above");
        let part = crate::store::multipart::get_part(db, id, pn).await?;
        if cp
            .e_tag
            .as_ref()
            .is_none_or(|etag| !matches!(etag, ETag::Strong(value) if value == &part.etag))
            || part.size < 0
        {
            return Err(s3s::s3_error!(
                InvalidPart,
                "ZIP multipart part ETag or size mismatch"
            ));
        }
        if cp.checksum_crc32.is_some()
            || cp.checksum_crc32c.is_some()
            || cp.checksum_crc64nvme.is_some()
            || cp.checksum_crc64nvme.is_some()
            || cp.checksum_sha1.is_some()
        {
            // Part records store no checksum. Never claim an unchecked checksum was verified.
            return Err(s3s::s3_error!(
                InvalidRequest,
                "unsupported ZIP multipart part checksum"
            ));
        }
        if let Some(sha) = &cp.checksum_sha256 {
            use base64::Engine as _;
            if !base64::engine::general_purpose::STANDARD
                .decode(sha)
                .is_ok_and(|bytes| bytes.len() == 32)
            {
                return Err(s3s::s3_error!(
                    InvalidPart,
                    "invalid ZIP multipart SHA256 checksum"
                ));
            }
        }
        if index + 1 < completed.len() && part.size < 5 * 1024 * 1024 {
            return Err(s3s::s3_error!(
                EntityTooSmall,
                "ZIP multipart nonfinal part is too small"
            ));
        }
        total = total
            .checked_add(part.size)
            .ok_or_else(|| s3s::s3_error!(InvalidPart, "ZIP multipart size overflow"))?;
        if total as u64 > state.pinning.zip_extraction_limits().max_archive_bytes() {
            return Err(raw_zip_input_too_large());
        }
        parts.push((part.cid, part.size, cp.checksum_sha256.clone()));
    }
    let audit = Arc::new(std::sync::Mutex::new(ZipV2StreamAudit::new()));
    let stream = plain_parts_concat_stream(state.kubo.clone(), parts, Some(audit.clone()));
    let (stream, progress) = crate::zip::input_budget::ZipInputBudget::new(
        Box::pin(stream),
        state.pinning.zip_extraction_limits().max_archive_bytes(),
    );
    let added = crate::kubo::add::stream_add(&state.kubo, stream, 1).await;
    if progress.limit_exceeded() {
        return Err(raw_zip_input_too_large());
    }
    let sha = audit.lock().unwrap().finish(total)?;
    if historical
        .expected_sha256
        .as_ref()
        .is_some_and(|expected| expected != &sha)
    {
        return Err(s3s::s3_error!(
            OperationAborted,
            "ZIP multipart captured input digest mismatch"
        ));
    }
    check_zip_input_progress(&progress)?;
    let cid = added?;
    if execution
        .input_sha256
        .as_ref()
        .is_some_and(|bound| bound != &sha)
        || execution
            .input_art_cid
            .as_ref()
            .is_some_and(|bound| bound != &cid)
        || execution.input_art_size.is_some_and(|bound| bound != total)
    {
        return Err(s3s::s3_error!(
            OperationAborted,
            "ZIP multipart input differs from bound execution"
        ));
    }
    crate::kubo::pin::pin_add(&state.kubo, &cid).await?;
    Ok(ZipV2AssembledArchive {
        archive_cid: cid,
        archive_size: total,
        input_sha256: sha,
    })
}

#[async_trait::async_trait]
pub(crate) trait CompletedUploadFinalizerStore: Send + Sync {
    async fn commit_object(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: PublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>;

    async fn commit_zip(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: ZipPublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>;

    async fn commit_decided_object(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: PublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
        _decision: &ExtensionDecision,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        self.commit_object(upload_target, request, guard, limits)
            .await
    }

    async fn commit_decided_zip(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: ZipPublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
        _decision: &ExtensionDecision,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        self.commit_zip(upload_target, request, guard, limits).await
    }

    async fn reconcile(
        &self,
        upload_id: &str,
        expected_archive: &PublicationObject,
    ) -> crate::store::pinning::publication::ReconciledPublicationOutcome;
}

struct DatabaseCompletedUploadFinalizer<'a> {
    db: &'a sea_orm::DatabaseConnection,
    pinning: &'a crate::pinning::coordinator::PinningCoordinator,
}

#[async_trait::async_trait]
impl CompletedUploadFinalizerStore for DatabaseCompletedUploadFinalizer<'_> {
    async fn commit_decided_object(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: PublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        _limits: &ProviderLimitMap,
        decision: &ExtensionDecision,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        crate::store::pinning::publication::publish_decided_completed_upload(
            self.db,
            upload_target,
            request,
            Some(guard),
            DecidedPublish {
                decision,
                config: self.pinning.effective_config(),
                mode: self.pinning.control_mode(),
                limits: self.pinning.provider_limits(),
            },
        )
        .await
    }

    async fn commit_decided_zip(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: ZipPublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        _limits: &ProviderLimitMap,
        decision: &ExtensionDecision,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        crate::store::pinning::publication::publish_decided_completed_zip(
            self.db,
            upload_target,
            request,
            Some(guard),
            DecidedPublish {
                decision,
                config: self.pinning.effective_config(),
                mode: self.pinning.control_mode(),
                limits: self.pinning.provider_limits(),
            },
            self.pinning.zip_output_rules(),
        )
        .await
    }

    async fn commit_object(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: PublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        crate::store::pinning::publication::publish_guarded_completed_upload(
            self.db,
            upload_target,
            request,
            guard,
            limits,
            self.pinning.effective_config().primary_pin_mode,
        )
        .await
    }

    async fn commit_zip(
        &self,
        upload_target: &MultipartUploadTargetIdentity,
        request: ZipPublicationRequest,
        guard: crate::store::import::ownership::StandardMutationGuard,
        limits: &ProviderLimitMap,
    ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError> {
        crate::store::pinning::publication::publish_standard_completed_zip(
            self.db,
            upload_target,
            request,
            guard,
            limits,
        )
        .await
    }

    async fn reconcile(
        &self,
        upload_id: &str,
        expected_archive: &PublicationObject,
    ) -> crate::store::pinning::publication::ReconciledPublicationOutcome {
        crate::store::pinning::publication::reconcile_completed_publication(
            self.db,
            upload_id,
            expected_archive,
        )
        .await
    }
}

pub(crate) fn completed_publication_request(
    completed: &CompletedMultipartArchive,
) -> PublicationRequest {
    PublicationRequest {
        object: PublicationObject {
            id: completed.completion_attempt_id.clone(),
            bucket: completed.bucket.clone(),
            key: completed.key.clone(),
            cid: completed.root_cid.clone(),
            logical_size: completed.total_size,
            content_type: completed.content_type.clone(),
            etag: completed.root_cid.clone(),
            metadata: completed.metadata.clone(),
            encrypted: completed.encrypted,
            key_wrap: completed.key_wrap.clone(),
            sse_c_key_fingerprint: completed.sse_c_key_fingerprint.clone(),
            multipart: true,
            created_at: chrono::Utc::now(),
        },
        tags: completed.tags.clone(),
        policy: completed.publication_policy.clone(),
        object_target: PinTargetSpec {
            cid: completed.root_cid.clone(),
            logical_size: completed.total_size,
        },
    }
}

pub async fn finalize_completed_multipart_zip(
    state: &Arc<AppState>,
    completed: &CompletedMultipartArchive,
    request: ZipPublicationRequest,
) -> S3Result<PublicationResult> {
    let store = DatabaseCompletedUploadFinalizer {
        db: state.store.db(),
        pinning: &state.pinning,
    };
    let work = finalize_completed_multipart_zip_with_store(
        completed,
        request,
        state.pinning.provider_limits(),
        &store,
    );
    let result = match &completed.mutation_lease {
        Some(lease) => lease.commit(work).await,
        None => work.await,
    };
    if let Some(lease) = &completed.mutation_lease {
        lease.finish().await;
    }
    result
}

/// Finalize archive, extracted objects, immutable version bindings and root
/// outcome in one guarded completion transaction. Reconcile an unknown commit
/// before exposing any batch receipt or permitting a new completion attempt.
pub async fn finalize_completed_multipart_zip_batch(
    state: &Arc<AppState>,
    completed: &CompletedMultipartArchive,
    request: crate::store::pinning::publication::CapturedZipPublication,
) -> S3Result<PublicationResult> {
    let expected_archive = request
        .source
        .clone()
        .ok_or_else(|| s3s::s3_error!(InternalError, "missing multipart ZIP source"))?;
    if expected_archive.id != completed.completion_attempt_id
        || completed.zip_intent.as_ref() != Some(&request.capture)
    {
        return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
    }
    let has_pin_intent = request
        .capture
        .may_create_pin_refs(!request.successes.is_empty());
    let work = async {
        Ok::<_, s3s::S3Error>(
            crate::store::pinning::publication::publish_captured_zip(
                state.store.db(),
                request,
                state.pinning.effective_config(),
                state.pinning.zip_output_rules(),
                state.pinning.control_mode(),
            )
            .await,
        )
    };
    let commit = match &completed.mutation_lease {
        Some(lease) => lease.commit(work).await,
        None => work.await,
    };
    if let Some(lease) = &completed.mutation_lease {
        lease.finish().await;
    }
    let result = match commit? {
        Ok(results) => results
            .into_iter()
            .find(|(_, result)| result.object_id == completed.completion_attempt_id)
            .map(|(_, result)| result)
            .ok_or_else(|| s3s::s3_error!(InternalError, "missing multipart ZIP source result")),
        Err(source) => {
            // The shared core deliberately does not classify an uncertain commit
            // as a rollback. Reconcile the exact attempt before permitting retry.
            match crate::store::pinning::publication::reconcile_completed_publication(
                state.store.db(),
                &completed.upload_id,
                &expected_archive,
            )
            .await
            {
                crate::store::pinning::publication::ReconciledPublicationOutcome::Committed(
                    result,
                ) => Ok(result),
                crate::store::pinning::publication::ReconciledPublicationOutcome::NotCommitted => {
                    Err(source.into())
                }
                crate::store::pinning::publication::ReconciledPublicationOutcome::Unknown(
                    reconcile_error,
                ) => {
                    let source = bounded_diagnostic(&source);
                    let reconcile_error = bounded_diagnostic(&reconcile_error);
                    Err(s3s::s3_error!(
                        InternalError,
                        "commit outcome unknown ({source}); reconciliation failed ({reconcile_error})"
                    ))
                }
            }
        }
    }?;
    if has_pin_intent {
        state.pinning.notify_pin_work();
    }
    Ok(result)
}

pub(crate) async fn finalize_completed_multipart_zip_with_store<
    S: CompletedUploadFinalizerStore + ?Sized,
>(
    completed: &CompletedMultipartArchive,
    request: ZipPublicationRequest,
    limits: &ProviderLimitMap,
    store: &S,
) -> S3Result<PublicationResult> {
    if request.archive.object.id != completed.completion_attempt_id {
        return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
    }
    let expected_archive = request.archive.object.clone();

    let commit = if let Some(decision) = &completed.pin_decision {
        store
            .commit_decided_zip(
                &completed.upload_target,
                request,
                completed.mutation_guard.clone(),
                limits,
                decision,
            )
            .await
    } else {
        store
            .commit_zip(
                &completed.upload_target,
                request,
                completed.mutation_guard.clone(),
                limits,
            )
            .await
    };
    match commit {
        Ok(result) => Ok(result),
        Err(crate::store::multipart::CommitCompletedUploadError::RolledBack {
            completion_attempt_id,
            source,
        }) => {
            if completion_attempt_id != completed.completion_attempt_id {
                return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
            }
            Err(source.into())
        }
        Err(crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
            completion_attempt_id,
            source,
        }) => {
            if completion_attempt_id != completed.completion_attempt_id {
                return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
            }
            match store
                .reconcile(&completed.upload_id, &expected_archive)
                .await
            {
                crate::store::pinning::publication::ReconciledPublicationOutcome::Committed(
                    result,
                ) => Ok(result),
                crate::store::pinning::publication::ReconciledPublicationOutcome::NotCommitted => {
                    Err(source.into())
                }
                crate::store::pinning::publication::ReconciledPublicationOutcome::Unknown(
                    reconcile_error,
                ) => {
                    let source = bounded_diagnostic(&source);
                    let reconcile_error = bounded_diagnostic(&reconcile_error);
                    Err(s3s::s3_error!(
                        InternalError,
                        "commit outcome unknown ({source}); reconciliation failed ({reconcile_error})"
                    ))
                }
            }
        }
    }
}

fn bounded_diagnostic(error: &impl std::fmt::Display) -> String {
    const MAX_CHARS: usize = 512;
    let diagnostic = error.to_string();
    let mut chars = diagnostic.chars();
    let bounded = chars.by_ref().take(MAX_CHARS).collect::<String>();
    if chars.next().is_some() {
        format!("{bounded}…")
    } else {
        bounded
    }
}

pub async fn finalize_completed_multipart_archive(
    state: &Arc<AppState>,
    completed: &CompletedMultipartArchive,
) -> S3Result<PublicationResult> {
    let store = DatabaseCompletedUploadFinalizer {
        db: state.store.db(),
        pinning: &state.pinning,
    };
    let work = finalize_completed_multipart_archive_with_store(
        completed,
        state.pinning.provider_limits(),
        &store,
    );
    let result = match &completed.mutation_lease {
        Some(lease) => lease.commit(work).await,
        None => work.await,
    };
    if result.is_ok() && !completed.publication_policy.leases.is_empty() {
        state.pinning.notify_pin_work();
    }
    if let Some(lease) = &completed.mutation_lease {
        lease.finish().await;
    }
    result
}

async fn finalize_completed_multipart_archive_with_store<
    S: CompletedUploadFinalizerStore + ?Sized,
>(
    completed: &CompletedMultipartArchive,
    limits: &ProviderLimitMap,
    store: &S,
) -> S3Result<PublicationResult> {
    let request = completed_publication_request(completed);
    let expected_archive = request.object.clone();

    let commit = if let Some(decision) = &completed.pin_decision {
        store
            .commit_decided_object(
                &completed.upload_target,
                request,
                completed.mutation_guard.clone(),
                limits,
                decision,
            )
            .await
    } else {
        store
            .commit_object(
                &completed.upload_target,
                request,
                completed.mutation_guard.clone(),
                limits,
            )
            .await
    };
    match commit {
        Ok(result) => Ok(result),
        Err(crate::store::multipart::CommitCompletedUploadError::RolledBack {
            completion_attempt_id,
            source,
        }) => {
            if completion_attempt_id != completed.completion_attempt_id {
                return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
            }
            Err(source.into())
        }
        Err(crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
            completion_attempt_id,
            source,
        }) => {
            if completion_attempt_id != completed.completion_attempt_id {
                return Err(s3s::s3_error!(InternalError, "completion attempt mismatch"));
            }
            match store
                .reconcile(&completed.upload_id, &expected_archive)
                .await
            {
                crate::store::pinning::publication::ReconciledPublicationOutcome::Committed(
                    result,
                ) => Ok(result),
                crate::store::pinning::publication::ReconciledPublicationOutcome::NotCommitted => {
                    Err(source.into())
                }
                crate::store::pinning::publication::ReconciledPublicationOutcome::Unknown(
                    reconcile_error,
                ) => {
                    let source = bounded_diagnostic(&source);
                    let reconcile_error = bounded_diagnostic(&reconcile_error);
                    Err(s3s::s3_error!(
                        InternalError,
                        "commit outcome unknown ({source}); reconciliation failed ({reconcile_error})"
                    ))
                }
            }
        }
    }
}

/// Publish the selected parts in order. The resulting UnixFS root CID is the object's ETag.
pub async fn complete_multipart_upload(
    state: &Arc<AppState>,
    req: S3Request<CompleteMultipartUploadInput>,
) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
    let completed = complete_multipart_upload_inner(state, req).await?;
    let publication_result = finalize_completed_multipart_archive(state, &completed).await?;

    let warning = completed
        .pin_decision
        .as_ref()
        .and_then(|decision| decision.warning);
    Ok(S3Response::with_headers(
        CompleteMultipartUploadOutput {
            bucket: Some(completed.bucket),
            key: Some(completed.key),
            e_tag: Some(ETag::Strong(completed.root_cid)),
            server_side_encryption: completed.server_side_encryption,
            version_id: publication_result.version_id,
            ..Default::default()
        },
        super::object::pin_warning_headers(warning),
    ))
}

pub async fn complete_multipart_upload_inner(
    state: &Arc<AppState>,
    req: S3Request<CompleteMultipartUploadInput>,
) -> S3Result<CompletedMultipartArchive> {
    crate::s3::http::reject_write_conditions(
        &req.headers,
        req.input.if_match.is_some() || req.input.if_none_match.is_some(),
    )?;
    let bucket = &req.input.bucket;
    let scope = access::scope(state, &req, Some(bucket)).await?;
    let completion_attempt_id = uuid::Uuid::new_v4().to_string();
    let key = &req.input.key;
    let upload_id = &req.input.upload_id;
    let db = state.store.db();
    if access::anonymous_http(&req) {
        crate::s3::route::authorize_zip(
            &scope,
            Action::CompleteMultipartUpload,
            key,
            None,
            None,
            None,
        )?;
    } else if crate::store::multipart::v2_zip::read_by_upload(db, upload_id)
        .await?
        .is_some()
    {
        return Err(s3s::s3_error!(
            NotImplemented,
            "ZIP v2 multipart completion is not available"
        ));
    }

    // s3s parses the XML body into `multipart_upload` for us; each
    // `CompletedPart.e_tag` is already an `ETag` with surrounding quotes
    // stripped by the s3s XML deserializer.
    let completed = req
        .input
        .multipart_upload
        .as_ref()
        .and_then(|m| m.parts.as_ref())
        .ok_or_else(|| s3s::s3_error!(InvalidRequest, "missing multipart upload parts"))?;

    if completed.is_empty() {
        return Err(s3s::s3_error!(
            InvalidRequest,
            "part list must not be empty"
        ));
    }

    // Validate ascending part-number order (gaps allowed). S3 requires the
    // client to present parts in ascending order. Each part must include
    // a part_number.
    let mut last_pn = 0i32;
    for cp in completed.iter() {
        let pn = cp.part_number.ok_or_else(|| {
            s3s::s3_error!(InvalidArgument, "part_number is required for each part")
        })?;
        if pn <= last_pn {
            return Err(s3s::s3_error!(
                InvalidPartOrder,
                "parts must be in ascending order"
            ));
        }
        last_pn = pn;
    }

    let upload = match crate::store::multipart::get_upload_for_key(db, bucket, key, upload_id).await
    {
        Err(error @ crate::error::AppError::NoSuchUpload(_)) => {
            crate::s3::route::authorize_zip(
                &scope,
                Action::CompleteMultipartUpload,
                key,
                None,
                None,
                Some(&[]),
            )?;
            return Err(error.into());
        }
        result => result?,
    };
    let encryption_object_id = upload.object_id.clone();
    let upload_target = MultipartUploadTargetIdentity {
        bucket: upload.bucket.clone(),
        key: upload.key.clone(),
        upload_id: upload.upload_id.clone(),
        initiated_at: upload.created_at,
    };

    if anonymous_continuation(&req, &scope, &upload)? {
        require_anonymous_upload(&upload)?;
    }
    let persisted_decision = crate::store::multipart::decision_from_upload(&upload)?;
    let scope = if upload.decompress_zip_target.is_some() {
        scope.without_public_grants()
    } else {
        scope
    };
    let decompress_zip_target = upload
        .decompress_zip_target
        .as_deref()
        .map(crate::zip::sanitize::normalize_target_prefix)
        .transpose()?;

    if let Some(prefix) = decompress_zip_target.as_deref()
        && let Some(batch) = crate::store::zip::read(db, upload_id).await?
    {
        crate::s3::route::decompress_zip::replay_controls::verify(
            &req.headers,
            &crate::s3::query::decoded_query_pairs(&req.uri)?,
            &crate::zip::options::ZipOptions::Legacy,
            prefix,
            Some(upload.decompress_zip_result),
            crate::s3::route::decompress_zip::captured_root_enabled(&batch.captured_options)?,
        )?;
        if [
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ]
        .iter()
        .any(|name| req.headers.contains_key(*name))
        {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "ZIP multipart cannot use server-side encryption"
            ));
        }
    }

    let tags = upload_tags(&upload)?;
    crate::s3::route::authorize_zip(
        &scope,
        Action::CompleteMultipartUpload,
        key,
        decompress_zip_target.as_deref(),
        None,
        Some(&tags),
    )?;
    let zip_intent = if let Some(prefix) = decompress_zip_target.as_deref() {
        let json = match upload.zip_intent_json.as_deref() {
            Some(json) => json.to_owned(),
            None => {
                crate::store::zip::read(db, upload_id)
                    .await?
                    .ok_or_else(|| s3s::s3_error!(OperationAborted, "ZIP capture needs_attention"))?
                    .captured_options
            }
        };
        let intent = crate::store::pinning::publication::decode_zip_capture_json(&json)?;
        if intent.contract() != crate::pinning::zip_policy::ZipContract::V1
            || intent.bucket() != bucket
            || intent.source_key() != key
            || intent.target_prefix() != prefix
            || intent.origin().request_id != *upload_id
            || intent.origin().principal_id != super::object::principal_id(state, &req)?
            || intent.controls().result_enabled != upload.decompress_zip_result
        {
            return Err(s3s::s3_error!(
                OperationAborted,
                "ZIP multipart capture conflict"
            ));
        }
        Some(intent)
    } else {
        None
    };
    let pin_decision = if let Some(intent) = &zip_intent {
        if persisted_decision.as_ref() != Some(intent.source_decision()) {
            return Err(s3s::s3_error!(
                OperationAborted,
                "ZIP multipart capture conflict"
            ));
        }
        Some(intent.source_decision().clone())
    } else {
        persisted_decision
    };
    // NULL is an unknown historical capture, not permission to reinterpret raw
    // reserved tags or opt into a newly installed policy at completion.
    let publication_policy = if let Some(intent) = &zip_intent {
        let resolved = intent
            .resolve_current_with_rules(
                state.pinning.effective_config(),
                state.pinning.zip_output_rules(),
                state.pinning.control_mode(),
            )
            .map_err(|error| invalid_pinning_argument(&error.to_string()))?;
        resolved
            .validate_durable_current(state.pinning.effective_config())
            .map_err(|error| invalid_pinning_argument(&error.to_string()))?;
        PublicationPolicy {
            tags: tags.clone(),
            leases: resolved.source_intents().to_vec(),
        }
    } else {
        let policy = match &pin_decision {
            Some(decision) => state
                .pinning
                .policy()
                .resolve_captured_publication(
                    PublicationContext {
                        bucket,
                        key,
                        tags: &tags,
                        is_decompress_zip: false,
                    },
                    decision,
                )
                .map_err(crate::error::AppError::from)?,
            None => PublicationPolicy {
                tags: tags.clone(),
                leases: Vec::new(),
            },
        };
        state
            .pinning
            .effective_config()
            .validate_durable_intents(&policy.leases)
            .map_err(|error| invalid_pinning_argument(&error.to_string()))?;
        policy
    };

    if let Some(intent) = &zip_intent {
        crate::store::pinning::publication::preflight_captured_zip_routes(
            intent,
            state.pinning.effective_config(),
            state.pinning.zip_output_rules(),
            state.pinning.control_mode(),
            None,
        )?;
    } else if let Some(decision) = &pin_decision {
        crate::store::pinning::publication::preflight_decided_routes(
            DecidedPublish {
                decision,
                config: state.pinning.effective_config(),
                mode: state.pinning.control_mode(),
                limits: state.pinning.provider_limits(),
            },
            &publication_policy,
        )?;
    }

    let enc_mode = EncryptionMode::parse(&upload.encryption_mode);
    if zip_intent.is_some() && enc_mode != EncryptionMode::None {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "ZIP multipart cannot use encryption"
        ));
    }
    let sse_c_key = match enc_mode {
        EncryptionMode::SseC => {
            Some(validate_sse_c_upload_key(state, upload_id, &req.headers).await?)
        }
        EncryptionMode::None | EncryptionMode::SseS3 => None,
    };

    // Resolve each client-declared part to its stored record, verifying the
    // ETag matches. Collect the (cid, size) pairs needed to build the concat
    // stream.
    let part_numbers = completed
        .iter()
        .map(|part| part.part_number.expect("part_number validated above"))
        .collect::<Vec<_>>();
    let mut selected_parts =
        crate::store::multipart::get_selected_parts(db, upload_id, &part_numbers).await?;
    let mut parts_to_concat: Vec<(String, i64)> = Vec::with_capacity(completed.len());
    for (cp, pn) in completed.iter().zip(part_numbers) {
        let part = selected_parts
            .remove(&pn)
            .ok_or_else(|| crate::error::AppError::InvalidPart(format!("{upload_id}/{pn}")))?;

        if let Some(ref client_etag) = cp.e_tag
            && client_etag.value() != part.etag
        {
            return Err(s3s::s3_error!(InvalidPart, "etag mismatch for part {pn}"));
        }

        parts_to_concat.push((part.cid, part.size));
    }

    if enc_mode == EncryptionMode::SseC {
        preflight_sse_c_part_sizes(&parts_to_concat)?;
    }

    // S3 requires every part except the last to be at least 5 MiB.
    // (The last part has no minimum size.)
    const MIN_PART_SIZE: i64 = 5 * 1024 * 1024;
    let part_count = parts_to_concat.len();
    for (i, (_, size)) in parts_to_concat.iter().enumerate() {
        if i < part_count - 1 && *size < MIN_PART_SIZE {
            let pn = completed[i]
                .part_number
                .expect("part_number validated above");
            return Err(s3s::s3_error!(
                EntityTooSmall,
                "part {pn} is {size} bytes; minimum is {MIN_PART_SIZE} bytes for all but the last part"
            ));
        }
    }

    // Concatenate every part's bytes (in order) and re-add as a single object.
    // The concat stream must be `'static` for `stream_add`.
    let total_size = parts_to_concat.iter().try_fold(0_i64, |total, (_, size)| {
        total
            .checked_add(*size)
            .ok_or_else(|| s3s::s3_error!(InvalidPart, "multipart object size overflow"))
    })?;

    if decompress_zip_target.is_some()
        && u64::try_from(total_size)
            .ok()
            .is_none_or(|size| size > state.pinning.zip_extraction_limits().max_archive_bytes())
    {
        return Err(raw_zip_input_too_large());
    }

    let mutation_guard = if let Some(prefix) = decompress_zip_target.as_deref() {
        crate::store::import::ownership::admit_content_and_prefix_mutation(
            db,
            bucket,
            key,
            prefix,
            crate::import::SupersedeReason::CompleteMultipartUpload,
            chrono::Utc::now(),
        )
        .await?
    } else {
        crate::store::import::ownership::admit_content_mutation(
            db,
            bucket,
            key,
            None,
            crate::import::SupersedeReason::CompleteMultipartUpload,
            chrono::Utc::now(),
        )
        .await?
    };

    if let Some(intent) = &zip_intent {
        let principal = super::object::principal_id(state, &req)?;
        let verification = async {
            let batch = crate::store::zip::read(db, upload_id)
                .await?
                .ok_or_else(|| s3s::s3_error!(OperationAborted, "ZIP capture needs_attention"))?;
            if batch.owner != principal
                || batch.source != "mpu"
                || batch.bucket != *bucket
                || batch.archive_key != *key
                || crate::store::pinning::publication::decode_zip_capture_json(
                    &batch.captured_options,
                )? != *intent
            {
                return Err(s3s::s3_error!(
                    OperationAborted,
                    "ZIP multipart capture conflict"
                ));
            }
            Ok::<_, s3s::S3Error>(())
        }
        .await;
        if let Err(error) = verification {
            crate::store::import::ownership::release_standard_mutation(db, &mutation_guard).await?;
            return Err(error);
        }
        // Bind the exact ordered client Complete contract while the upload and
        // its validated parts still exist. A retry with changed ETags/checksums
        // must not replace the original contract, even if no root was added yet.
        if let Err(error) = crate::store::zip::BatchAdmission::capture_mpu_complete(
            db, &principal, bucket, key, upload_id, completed,
        )
        .await
        {
            crate::store::import::ownership::release_standard_mutation(db, &mutation_guard).await?;
            if matches!(error, crate::error::AppError::InvalidZipParameter(_)) {
                let mut conflict =
                    s3s::s3_error!(OperationAborted, "ZIP multipart Complete request conflict");
                conflict.set_status_code(http::StatusCode::CONFLICT);
                return Err(conflict);
            }
            return Err(error.into());
        }
    }

    let lease = Arc::new(crate::store::import::ownership::MutationLease::start(
        db,
        &mutation_guard,
    ));
    let result = lease.run(async {
    let part_cids: Vec<String> = parts_to_concat.iter().map(|(c, _)| c.clone()).collect();

    let kubo = state.kubo.clone();

    let defer_pin = decompress_zip_target.is_none()
        && state.pinning.effective_config().primary_pin_mode == crate::config::PrimaryPinMode::Async;
    let root_cid = match enc_mode {
        EncryptionMode::None if defer_pin => {
            crate::kubo::directory::build_file_root(&kubo, &parts_to_concat).await
                .map_err(|error| crate::error::AppError::kubo_rpc_detail(error.to_string()))?
        }
        EncryptionMode::None => {
            let concat_stream = plain_parts_concat_stream(
                kubo.clone(),
                parts_to_concat.iter().map(|(cid, size)| (cid.clone(), *size, None)).collect(),
                None,
            );
            if decompress_zip_target.is_some() {
                let (stream, progress) = crate::zip::input_budget::ZipInputBudget::new(
                    Box::pin(concat_stream), state.pinning.zip_extraction_limits().max_archive_bytes(),
                );
                let added = crate::kubo::add::stream_add(&state.kubo, stream, 1).await;
                check_zip_input_progress(&progress)?;
                added?
            } else {
                crate::kubo::add::stream_add(&state.kubo, concat_stream, 1).await?
            }
        }
        EncryptionMode::SseS3 | EncryptionMode::SseC => {
            // Encrypted: each part was independently encrypted with its own
            // chunk boundaries. Concatenating ciphertexts and then decrypting
            // with fixed CIPHER_CHUNK splitting would fail at part boundaries
            // (the last chunk of each part may be smaller than CIPHER_CHUNK).
            //
            // Fix: decrypt each part to plaintext, concatenate the plaintext
            // streams, then re-encrypt the whole as a single object.
            let ok = match enc_mode {
                EncryptionMode::SseS3 => {
                    let wrapped = upload.key_wrap.as_ref().ok_or_else(|| {
                        s3s::s3_error!(InternalError, "missing key_wrap for SSE-S3 upload")
                    })?;
                    state
                        .master_key
                        .unwrap(wrapped)
                        .map_err(|e| s3s::s3_error!(InternalError, "key unwrap: {e}"))?
                }
                EncryptionMode::SseC => sse_c_key.ok_or_else(|| {
                    s3s::s3_error!(
                        InternalError,
                        "missing validated SSE-C key for multipart complete"
                    )
                })?,
                _ => unreachable!(),
            };
            let ok_arc = Arc::new(ok);
            if enc_mode == EncryptionMode::SseC {
                authenticate_sse_c_parts(&kubo, &parts_to_concat, ok_arc.clone()).await?;
            }
            // Step 1: Build a plaintext concat stream by decrypting each part.
            // We use an out-of-band flag to capture decryption failures,
            // because the error gets buried inside reqwest's body stream and
            // its Display does not include the source chain.
            let decrypt_err: Arc<std::sync::Mutex<Option<crate::error::AppError>>> =
                Arc::new(std::sync::Mutex::new(None));
            let decrypt_kubo = kubo.clone();
            let decrypt_ok = ok_arc.clone();
            let err_flag = decrypt_err.clone();
            let plaintext_concat = async_stream::stream! {
                for cid in &part_cids {
                    let part_stream = crate::kubo::cat::stream_cat(&decrypt_kubo, cid, None)
                        .await
                        .map_err(|_| std::io::Error::other(crate::error::INTERNAL_STORAGE_BACKEND_ERROR))?;
                    let decrypted = crate::crypto::chunker::decrypt_chunk_stream(
                        part_stream,
                        decrypt_ok.clone(),
                    );
                    let mut s = Box::pin(decrypted);
                    while let Some(chunk) = s.next().await {
                        match chunk {
                            Ok(b) => yield Ok(b),
                            Err(crate::error::AppError::Crypto(msg)) => {
                                // Capture the error out-of-band, then terminate
                                // the stream so stream_add fails fast.
                                *err_flag.lock().unwrap() =
                                    Some(crate::error::AppError::Crypto(msg));
                                yield Err(std::io::Error::other(
                                    "decryption failed",
                                ));
                                return;
                            }
                            Err(error @ crate::error::AppError::KuboRpc { .. }) => {
                                *err_flag.lock().unwrap() = Some(error);
                                yield Err(std::io::Error::other(
                                    crate::error::INTERNAL_STORAGE_BACKEND_ERROR,
                                ));
                                return;
                            }
                            Err(_) => {
                                yield Err(std::io::Error::other(
                                    crate::error::INTERNAL_STORAGE_BACKEND_ERROR,
                                ));
                                return;
                            }
                        }
                    }
                }
            };

            // Step 2: Re-encrypt the concatenated plaintext as a single object.
            let encrypted_stream =
                crate::crypto::chunker::encrypt_chunk_stream(Box::pin(plaintext_concat), ok_arc);

            let root_result = crate::kubo::add::stream_add(&state.kubo, encrypted_stream, 1).await;

            // Check the out-of-band decryption error flag FIRST — if the
            // decrypt failed, the stream_add error is just a side effect.
            if let Some(error) = decrypt_err.lock().unwrap().take() {
                return match error {
                    crate::error::AppError::Crypto(_) => Err(s3s::s3_error!(
                        InvalidPart,
                        "failed to decrypt part during complete — SSE-C key may not match the key used to upload parts"
                    )),
                    error @ crate::error::AppError::KuboRpc { .. } => Err(error.into()),
                    _ => Err(s3s::s3_error!(
                        InternalError,
                        "{}",
                        crate::error::INTERNAL_STORAGE_BACKEND_ERROR
                    )),
                };
            }

            root_result?
        }
    };

    let root_cid = if defer_pin {
        crate::kubo::add::canonical_added_cid(&root_cid)?
    } else {
        crate::kubo::pin::pin_add(&state.kubo, &root_cid).await?;
        root_cid
    };

    let (encrypted, key_wrap): (bool, Option<String>) = match enc_mode {
        EncryptionMode::None => (false, None),
        EncryptionMode::SseS3 => (true, upload.key_wrap.clone()),
        EncryptionMode::SseC => (true, None),
    };

    let server_side_encryption = if encrypted && key_wrap.is_some() {
        Some(ServerSideEncryption::from_static("AES256"))
    } else {
        None
    };

    Ok(CompletedMultipartArchive {
        tags,
        publication_policy,
        pin_decision,
        zip_intent,
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        upload_target,
        encryption_object_id,
        completion_attempt_id,
        root_cid,
        total_size,
        content_type: upload.content_type,
        metadata: upload.metadata,
        encrypted,
        key_wrap,
        sse_c_key_fingerprint: upload.sse_c_key_fingerprint,
        decompress_zip_target,
        decompress_zip_result: upload.decompress_zip_result,
        server_side_encryption,
        mutation_guard,
        mutation_lease: Some(lease.clone()),
    })
    }).await;
    if result.is_err() {
        lease.finish().await;
    }
    result
}

/// Abort a multipart upload, discarding its database records.
pub async fn abort_multipart_upload(
    state: &Arc<AppState>,
    req: S3Request<AbortMultipartUploadInput>,
) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let upload_id = &req.input.upload_id;
    let db = state.store.db();

    let txn = db.begin().await.map_err(crate::error::AppError::from)?;
    crate::store::import::ownership::lock_bucket_for_ownership(&txn, bucket).await?;
    let upload = crate::store::multipart::get_upload(&txn, upload_id).await?;
    if upload.bucket != *bucket || upload.key != *key {
        return Err(crate::error::AppError::NoSuchUpload(upload_id.clone()).into());
    }
    let target = MultipartUploadTargetIdentity {
        bucket: upload.bucket,
        key: upload.key,
        upload_id: upload.upload_id,
        initiated_at: upload.created_at,
    };
    use crate::store::multipart::AbortExactIncompleteUploadResult;
    match crate::store::multipart::cancel_exact_incomplete_upload_in_transaction(&txn, &target)
        .await?
    {
        AbortExactIncompleteUploadResult::Applied => {}
        AbortExactIncompleteUploadResult::AlreadySatisfied
        | AbortExactIncompleteUploadResult::Stale => {
            return Err(crate::error::AppError::NoSuchUpload(upload_id.clone()).into());
        }
    }
    txn.commit().await.map_err(crate::error::AppError::from)?;

    Ok(S3Response::new(AbortMultipartUploadOutput::default()))
}

/// List the parts already uploaded for a multipart upload.
pub async fn list_parts(
    state: &Arc<AppState>,
    req: S3Request<ListPartsInput>,
) -> S3Result<S3Response<ListPartsOutput>> {
    let bucket = &req.input.bucket;
    let key = &req.input.key;
    let upload_id = &req.input.upload_id;
    let db = state.store.db();

    crate::store::multipart::get_upload_for_key(db, bucket, key, upload_id).await?;
    let parts = crate::store::multipart::list_parts(db, upload_id).await?;

    let parts_dto: Vec<Part> = parts
        .into_iter()
        .map(|p| Part {
            part_number: Some(p.part_number),
            e_tag: Some(ETag::Strong(p.etag)),
            size: Some(p.size),
            last_modified: Some(Timestamp::from(SystemTime::from(p.uploaded_at))),
            ..Default::default()
        })
        .collect();

    Ok(S3Response::new(ListPartsOutput {
        bucket: Some(bucket.clone()),
        key: Some(key.clone()),
        upload_id: Some(upload_id.clone()),
        parts: Some(parts_dto),
        ..Default::default()
    }))
}

#[cfg(test)]
mod tests {
    mod concat_stream_tests;
    mod measurement_complete_tests;
    mod metadata_complete_tests;
    use super::*;
    use bytes::Bytes;
    use sea_orm::{
        ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, FromQueryResult,
        PaginatorTrait, QueryFilter, Statement, TransactionTrait,
    };
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    enum FakeCommitResult {
        Ok,
        RolledBack(String),
        OutcomeUnknown(String),
    }

    #[derive(Clone, Copy)]
    enum FakeReconcileResult {
        Committed,
        NotCommitted,
        Unknown,
    }

    struct FakeFinalizerStore {
        commit: FakeCommitResult,
        reconcile: FakeReconcileResult,
        commit_calls: AtomicUsize,
        reconcile_calls: AtomicUsize,
        committed_requests: Mutex<
            Vec<(
                MultipartUploadTargetIdentity,
                PublicationRequest,
                ProviderLimitMap,
            )>,
        >,
        committed_zip_requests: Mutex<
            Vec<(
                MultipartUploadTargetIdentity,
                ZipPublicationRequest,
                ProviderLimitMap,
            )>,
        >,
        reconciled_archives: Mutex<Vec<(String, PublicationObject)>>,
    }

    impl FakeFinalizerStore {
        fn new(commit: FakeCommitResult, reconcile: FakeReconcileResult) -> Self {
            Self {
                commit,
                reconcile,
                commit_calls: AtomicUsize::new(0),
                reconcile_calls: AtomicUsize::new(0),
                committed_requests: Mutex::new(Vec::new()),
                committed_zip_requests: Mutex::new(Vec::new()),
                reconciled_archives: Mutex::new(Vec::new()),
            }
        }
    }

    struct BlockingUnknownFinalizerStore {
        db: sea_orm::DatabaseConnection,
        commit_signal: tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        reconcile_signal: tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_reconcile: tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl CompletedUploadFinalizerStore for FakeFinalizerStore {
        async fn commit_object(
            &self,
            upload_target: &MultipartUploadTargetIdentity,
            request: PublicationRequest,
            _guard: crate::store::import::ownership::StandardMutationGuard,
            limits: &ProviderLimitMap,
        ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>
        {
            self.commit_calls.fetch_add(1, Ordering::SeqCst);
            self.committed_requests.lock().unwrap().push((
                upload_target.clone(),
                request.clone(),
                limits.clone(),
            ));
            match &self.commit {
                FakeCommitResult::Ok => Ok(PublicationResult {
                    object_id: request.object.id,
                    version_id: Some("fake-object-version".to_owned()),
                }),
                FakeCommitResult::RolledBack(completion_attempt_id) => Err(
                    crate::store::multipart::CommitCompletedUploadError::RolledBack {
                        completion_attempt_id: completion_attempt_id.clone(),
                        source: crate::error::AppError::Internal("forced rollback".to_owned()),
                    },
                ),
                FakeCommitResult::OutcomeUnknown(completion_attempt_id) => Err(
                    crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
                        completion_attempt_id: completion_attempt_id.clone(),
                        source: crate::error::AppError::Internal(
                            "forced unknown commit outcome".to_owned(),
                        ),
                    },
                ),
            }
        }

        async fn reconcile(
            &self,
            upload_id: &str,
            expected_archive: &PublicationObject,
        ) -> crate::store::pinning::publication::ReconciledPublicationOutcome {
            self.reconcile_calls.fetch_add(1, Ordering::SeqCst);
            self.reconciled_archives
                .lock()
                .unwrap()
                .push((upload_id.to_owned(), expected_archive.clone()));
            match self.reconcile {
                FakeReconcileResult::Committed => {
                    crate::store::pinning::publication::ReconciledPublicationOutcome::Committed(
                        PublicationResult {
                            object_id: expected_archive.id.clone(),
                            version_id: Some("fake-reconciled-version".to_owned()),
                        },
                    )
                }
                FakeReconcileResult::NotCommitted => {
                    crate::store::pinning::publication::ReconciledPublicationOutcome::NotCommitted
                }
                FakeReconcileResult::Unknown => {
                    crate::store::pinning::publication::ReconciledPublicationOutcome::Unknown(
                        crate::error::AppError::Internal(format!(
                            "forced query failure {}",
                            "q".repeat(2_000)
                        )),
                    )
                }
            }
        }

        async fn commit_zip(
            &self,
            upload_target: &MultipartUploadTargetIdentity,
            request: ZipPublicationRequest,
            _guard: crate::store::import::ownership::StandardMutationGuard,
            limits: &ProviderLimitMap,
        ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>
        {
            self.commit_calls.fetch_add(1, Ordering::SeqCst);
            self.committed_zip_requests.lock().unwrap().push((
                upload_target.clone(),
                request.clone(),
                limits.clone(),
            ));
            match &self.commit {
                FakeCommitResult::Ok => Ok(PublicationResult {
                    object_id: request.archive.object.id,
                    version_id: Some("fake-zip-version".to_owned()),
                }),
                FakeCommitResult::RolledBack(completion_attempt_id) => Err(
                    crate::store::multipart::CommitCompletedUploadError::RolledBack {
                        completion_attempt_id: completion_attempt_id.clone(),
                        source: crate::error::AppError::Internal("forced rollback".to_owned()),
                    },
                ),
                FakeCommitResult::OutcomeUnknown(completion_attempt_id) => Err(
                    crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
                        completion_attempt_id: completion_attempt_id.clone(),
                        source: crate::error::AppError::Internal(
                            "forced unknown commit outcome".to_owned(),
                        ),
                    },
                ),
            }
        }
    }

    #[async_trait::async_trait]
    impl CompletedUploadFinalizerStore for BlockingUnknownFinalizerStore {
        async fn commit_object(
            &self,
            _upload_target: &MultipartUploadTargetIdentity,
            request: PublicationRequest,
            _guard: crate::store::import::ownership::StandardMutationGuard,
            _limits: &ProviderLimitMap,
        ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>
        {
            if let Some(signal) = self.commit_signal.lock().await.take() {
                let _ = signal.send(());
            }
            Err(
                crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
                    completion_attempt_id: request.object.id,
                    source: crate::error::AppError::Internal(
                        "forced unknown commit outcome".to_owned(),
                    ),
                },
            )
        }

        async fn reconcile(
            &self,
            upload_id: &str,
            expected_archive: &PublicationObject,
        ) -> crate::store::pinning::publication::ReconciledPublicationOutcome {
            if let Some(signal) = self.reconcile_signal.lock().await.take() {
                let _ = signal.send(());
            }
            if let Some(release) = self.release_reconcile.lock().await.take() {
                let _ = release.await;
            }
            crate::store::pinning::publication::reconcile_completed_publication(
                &self.db,
                upload_id,
                expected_archive,
            )
            .await
        }

        async fn commit_zip(
            &self,
            _upload_target: &MultipartUploadTargetIdentity,
            request: ZipPublicationRequest,
            _guard: crate::store::import::ownership::StandardMutationGuard,
            _limits: &ProviderLimitMap,
        ) -> Result<PublicationResult, crate::store::multipart::CommitCompletedUploadError>
        {
            if let Some(signal) = self.commit_signal.lock().await.take() {
                let _ = signal.send(());
            }
            Err(
                crate::store::multipart::CommitCompletedUploadError::OutcomeUnknown {
                    completion_attempt_id: request.archive.object.id,
                    source: crate::error::AppError::Internal(
                        "forced unknown commit outcome".to_owned(),
                    ),
                },
            )
        }
    }

    async fn test_state_with_bucket_and_kubo(name: &str, kubo_uri: String) -> Arc<AppState> {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, name, None).await.unwrap();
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

    async fn test_state_with_bucket(name: &str) -> Arc<AppState> {
        test_state_with_bucket_and_kubo(name, "http://127.0.0.1:5001".to_owned()).await
    }

    fn configured_pinning_coordinator(
        trigger: &str,
        provider_mode: &str,
        prefix: &str,
        allow_decompressed: bool,
    ) -> Arc<crate::pinning::coordinator::PinningCoordinator> {
        use crate::config::{PinningConfig, PolicyConfig, ProviderConfig};
        use crate::pinning::config::ValidatedPinningConfig;

        let provider = |name: &str, priority: u32| ProviderConfig {
            cluster: None,
            name: name.to_owned(),
            kind: "noop".to_owned(),
            token_env: None,
            endpoint: None,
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
                providers: vec![provider("alpha", 1), provider("beta", 2)],
                policies: vec![PolicyConfig {
                    bucket: "test-bucket".to_owned(),
                    prefix: prefix.to_owned(),
                    trigger: trigger.to_owned(),
                    provider_mode: provider_mode.to_owned(),
                    providers: vec!["alpha".to_owned(), "beta".to_owned()],
                    default_duration: "1h".to_owned(),
                    max_duration: "24h".to_owned(),
                    allow_decompressed,
                }],
            },
            |_| None,
        )
        .unwrap();
        crate::pinning::coordinator::PinningCoordinator::build(validated).unwrap()
    }

    async fn pinning_test_state(
        kubo_uri: String,
        trigger: &str,
        provider_mode: &str,
        prefix: &str,
        allow_decompressed: bool,
    ) -> Arc<AppState> {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "test-bucket", None)
            .await
            .unwrap();
        let store = crate::store::Store::new(db);
        let pinning =
            configured_pinning_coordinator(trigger, provider_mode, prefix, allow_decompressed);
        Arc::new(AppState {
            kubo: crate::kubo::KuboClient::new(kubo_uri),
            cold_kubo: None,
            store,
            credentials: Default::default(),
            master_key: crate::crypto::key::MasterKey::from_hex(
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap(),
            pinning,
        })
    }

    fn multipart_create_request_with_tagging(
        bucket: &str,
        key: &str,
        tagging: &str,
    ) -> S3Request<CreateMultipartUploadInput> {
        let mut request = multipart_create_request(bucket, key);
        request
            .headers
            .insert("x-amz-tagging", tagging.parse().unwrap());
        request
    }

    async fn create_tagged_upload(state: &Arc<AppState>, key: &str, tagging: &str) -> String {
        create_multipart_upload(
            state,
            multipart_create_request_with_tagging("test-bucket", key, tagging),
        )
        .await
        .unwrap()
        .output
        .upload_id
        .unwrap()
    }

    async fn pinning_row_counts(state: &Arc<AppState>) -> [i64; 2] {
        let db = state.store.db();
        let row = db
            .query_one(Statement::from_string(
                db.get_database_backend(),
                "SELECT (SELECT COUNT(*) FROM pin_refs) AS refs,
                    (SELECT COUNT(*) FROM pin_resources) AS resources",
            ))
            .await
            .unwrap()
            .unwrap();
        [
            row.try_get("", "refs").unwrap(),
            row.try_get("", "resources").unwrap(),
        ]
    }

    #[derive(FromQueryResult)]
    struct FilePin {
        provider: String,
        cid: String,
        source: String,
        expires_at: i64,
        logical_size: i64,
        action: Option<String>,
    }

    async fn file_pins(state: &Arc<AppState>, owner: &str) -> Vec<FilePin> {
        let db = state.store.db();
        FilePin::find_by_statement(Statement::from_sql_and_values(
            db.get_database_backend(),
            "SELECT r.provider, r.cid, r.source, r.expires_at, p.logical_size, p.action
             FROM pin_refs r JOIN pin_resources p ON p.provider = r.provider AND p.cid = r.cid
             WHERE r.owner_object_id = $1 ORDER BY r.provider",
            [owner.into()],
        ))
        .all(db)
        .await
        .unwrap()
    }

    const PIN_ROOT_CID: &str = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
    const PREVIOUS_PIN_CID: &str = "bafkreigh2akiscaildc6ii5zji4bq7kly5k3s7svv6q2wx2nn5rtj5xuu4";

    async fn file_backed_test_state_with_bucket_and_kubo(
        name: &str,
        kubo_uri: String,
        directory: &tempfile::TempDir,
    ) -> Arc<AppState> {
        let database_path = directory.path().join("multipart-concurrency.sqlite");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            database_path.display().to_string().replace('\\', "/")
        );
        let mut options = sea_orm::ConnectOptions::new(database_url);
        options.max_connections(4).min_connections(2);
        let db = sea_orm::Database::connect(options).await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, name, None).await.unwrap();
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

    async fn multipart_kubo(add_cids: &[&str]) -> MockServer {
        let kubo = MockServer::start().await;
        let responses: Arc<Vec<String>> = Arc::new(
            add_cids
                .iter()
                .map(|cid| format!("{{\"Hash\":\"{cid}\",\"Size\":\"5\"}}\n"))
                .collect(),
        );
        let response_index = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with({
                let responses = responses.clone();
                let response_index = response_index.clone();
                move |_: &wiremock::Request| {
                    let index = response_index.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(200).set_body_string(responses[index].clone())
                }
            })
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[]}"))
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/rm"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[]}"))
            .mount(&kubo)
            .await;
        kubo
    }

    async fn seed_plain_upload(state: &Arc<AppState>, upload_id: &str) {
        crate::store::multipart::create_upload(
            state.store.db(),
            upload_id,
            "encryption-object-1",
            "test-bucket",
            "archive.zip",
            "none",
            None,
            None,
            Some("application/zip"),
            None,
            &[],
            None,
            true,
        )
        .await
        .unwrap();
    }

    fn upload_part_request(upload_id: &str, bytes: &'static [u8]) -> S3Request<UploadPartInput> {
        S3Request {
            input: UploadPartInput {
                bucket: "test-bucket".to_owned(),
                key: "archive.zip".to_owned(),
                part_number: 1,
                upload_id: upload_id.to_owned(),
                body: Some(StreamingBlob::from(s3s::Body::from(Bytes::from_static(
                    bytes,
                )))),
                ..Default::default()
            },
            method: http::Method::PUT,
            uri: format!("/test-bucket/archive.zip?partNumber=1&uploadId={upload_id}")
                .parse()
                .unwrap(),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: Some(test_credentials()),
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn complete_request(upload_id: &str, etag: &str) -> S3Request<CompleteMultipartUploadInput> {
        S3Request {
            input: CompleteMultipartUploadInput {
                bucket: "test-bucket".to_owned(),
                key: "archive.zip".to_owned(),
                upload_id: upload_id.to_owned(),
                multipart_upload: Some(CompletedMultipartUpload {
                    parts: Some(vec![CompletedPart {
                        e_tag: Some(ETag::Strong(etag.to_owned())),
                        part_number: Some(1),
                        ..Default::default()
                    }]),
                }),
                ..Default::default()
            },
            method: http::Method::POST,
            uri: format!("/test-bucket/archive.zip?uploadId={upload_id}")
                .parse()
                .unwrap(),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: Some(test_credentials()),
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn abort_request(upload_id: &str) -> S3Request<AbortMultipartUploadInput> {
        S3Request {
            input: AbortMultipartUploadInput {
                bucket: "test-bucket".to_owned(),
                key: "archive.zip".to_owned(),
                upload_id: upload_id.to_owned(),
                ..Default::default()
            },
            method: http::Method::DELETE,
            uri: format!("/test-bucket/archive.zip?uploadId={upload_id}")
                .parse()
                .unwrap(),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    async fn independent_multipart_connection(
        directory: &tempfile::TempDir,
    ) -> sea_orm::DatabaseConnection {
        let path = directory.path().join("multipart-concurrency.sqlite");
        let mut options = sea_orm::ConnectOptions::new(format!(
            "sqlite://{}?mode=rwc",
            path.display().to_string().replace('\\', "/")
        ));
        options.max_connections(1).min_connections(1);
        sea_orm::Database::connect(options).await.unwrap()
    }

    #[tokio::test]
    async fn explicit_abort_is_bucket_locked_and_maps_missing_or_mismatch_to_no_such_upload() {
        let kubo = MockServer::start().await;
        let directory = tempfile::tempdir().unwrap();
        let state =
            file_backed_test_state_with_bucket_and_kubo("test-bucket", kubo.uri(), &directory)
                .await;
        let other = independent_multipart_connection(&directory).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::bucket::create(&other, "other-bucket", None)
            .await
            .unwrap();

        for (id, bucket, key) in [
            ("absent", "test-bucket", "archive.zip"),
            ("upload-1", "other-bucket", "archive.zip"),
            ("upload-1", "test-bucket", "other.zip"),
        ] {
            let mut request = abort_request(id);
            request.input.bucket = bucket.to_owned();
            request.input.key = key.to_owned();
            let error = abort_multipart_upload(&state, request).await.unwrap_err();
            assert_eq!(error.code().as_str(), "NoSuchUpload");
        }

        let txn = other.begin().await.unwrap();
        crate::store::import::ownership::lock_bucket_for_ownership(&txn, "test-bucket")
            .await
            .unwrap();
        crate::store::entities::multipart_upload::Entity::update_many()
            .col_expr(
                crate::store::entities::multipart_upload::Column::Key,
                sea_orm::sea_query::Expr::value("changed.zip"),
            )
            .filter(crate::store::entities::multipart_upload::Column::UploadId.eq("upload-1"))
            .exec(&txn)
            .await
            .unwrap();
        let abort = abort_multipart_upload(&state, abort_request("upload-1"));
        tokio::pin!(abort);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut abort)
                .await
                .is_err()
        );
        txn.commit().await.unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), abort)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code().as_str(), "NoSuchUpload");
        assert_eq!(
            crate::store::multipart::get_upload(&other, "upload-1")
                .await
                .unwrap()
                .key,
            "changed.zip"
        );
        assert!(kubo.received_requests().await.unwrap().is_empty());
        other.close().await.unwrap();
    }

    #[tokio::test]
    async fn upload_part_after_abort_returns_no_such_upload_without_resurrection() {
        let kubo = multipart_kubo(&["QmLatePart"]).await;
        let directory = tempfile::tempdir().unwrap();
        let state =
            file_backed_test_state_with_bucket_and_kubo("test-bucket", kubo.uri(), &directory)
                .await;
        let other = independent_multipart_connection(&directory).await;
        seed_plain_upload(&state, "upload-1").await;
        let upload = crate::store::multipart::get_upload(&other, "upload-1")
            .await
            .unwrap();
        let target = crate::lifecycle::model::MultipartUploadTargetIdentity {
            bucket: upload.bucket,
            key: upload.key,
            upload_id: upload.upload_id,
            initiated_at: upload.created_at,
        };
        let (entered_tx, entered_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let body = async_stream::stream! {
            entered_tx.send(()).unwrap();
            resume_rx.await.unwrap();
            yield Ok::<_, std::io::Error>(Bytes::from_static(b"late part"));
        };
        let mut request = upload_part_request("upload-1", b"");
        request.input.body = Some(StreamingBlob::wrap(body));
        let part = tokio::spawn({
            let state = state.clone();
            async move { upload_part(&state, request).await }
        });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .unwrap()
            .unwrap();
        let txn = other.begin().await.unwrap();
        crate::store::import::ownership::lock_bucket_for_ownership(&txn, "test-bucket")
            .await
            .unwrap();
        assert_eq!(
            crate::store::multipart::abort_exact_incomplete_upload_in_transaction(&txn, &target,)
                .await
                .unwrap(),
            crate::store::multipart::AbortExactIncompleteUploadResult::Applied
        );
        txn.commit().await.unwrap();
        resume_tx.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), part)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code().as_str(), "NoSuchUpload");
        assert!(matches!(
            crate::store::multipart::get_upload(&other, "upload-1").await,
            Err(crate::error::AppError::NoSuchUpload(_))
        ));
        assert!(
            crate::store::multipart::list_parts(&other, "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_pin_add_count(&kubo, "QmLatePart", 1).await;
        assert_no_pin_removes(&kubo, &["QmLatePart"]).await;
        other.close().await.unwrap();
    }

    fn get_object_request(key: &str) -> S3Request<GetObjectInput> {
        S3Request {
            input: GetObjectInput {
                bucket: "test-bucket".to_owned(),
                key: key.to_owned(),
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/test-bucket/{key}").parse().unwrap(),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    async fn read_object_through_get(state: &Arc<AppState>, key: &str) -> Vec<u8> {
        let response = crate::s3::ops::object::get_object(state, get_object_request(key))
            .await
            .unwrap();
        let mut body = response.output.body.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        bytes
    }

    async fn seed_ordinary_shared_object(state: &Arc<AppState>, cid: &str, size: i64) {
        crate::store::object::upsert(
            state.store.db(),
            "ordinary-object",
            "test-bucket",
            "ordinary.txt",
            cid,
            size,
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
        let object =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "ordinary.txt")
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
                        chrono::Utc::now(),
                    )
                    .await
                })
            })
            .await
            .unwrap();
    }

    fn completed_archive(completion_attempt_id: &str) -> CompletedMultipartArchive {
        let tags = vec![crate::pinning::tags::ObjectTag::new("team", "storage")];
        CompletedMultipartArchive {
            tags: tags.clone(),
            publication_policy: crate::pinning::policy::PublicationPolicy {
                tags,
                leases: Vec::new(),
            },
            pin_decision: None,
            zip_intent: None,
            bucket: "test-bucket".to_owned(),
            key: "archive.zip".to_owned(),
            upload_id: "upload-1".to_owned(),
            upload_target: MultipartUploadTargetIdentity {
                bucket: "test-bucket".to_owned(),
                key: "archive.zip".to_owned(),
                upload_id: "upload-1".to_owned(),
                initiated_at: chrono::Utc::now(),
            },
            encryption_object_id: "encryption-object-1".to_owned(),
            completion_attempt_id: completion_attempt_id.to_owned(),
            root_cid: "QmRoot".to_owned(),
            total_size: 9,
            content_type: Some("application/zip".to_owned()),
            metadata: Some(serde_json::json!({"source": "multipart"})),
            encrypted: false,
            key_wrap: None,
            sse_c_key_fingerprint: None,
            decompress_zip_target: None,
            decompress_zip_result: true,
            server_side_encryption: None,
            mutation_guard: crate::store::import::ownership::StandardMutationGuard {
                bucket: "test-bucket".to_owned(),
                key: "archive.zip".to_owned(),
                mutation_id: "mutation-1".to_owned(),
                expected_generation: 1,
                mutation_prefix: None,
            },
            mutation_lease: None,
        }
    }

    fn completed_zip_request(completed: &CompletedMultipartArchive) -> ZipPublicationRequest {
        ZipPublicationRequest {
            archive: completed_publication_request(completed),
            entries: vec![
                PublicationObject::from_put(
                    "entry-a".to_owned(),
                    &completed.bucket,
                    "out/a.txt",
                    "QmEntryA".to_owned(),
                    3,
                    None,
                    None,
                    false,
                    None,
                    None,
                    chrono::Utc::now(),
                ),
                PublicationObject::from_put(
                    "entry-b".to_owned(),
                    &completed.bucket,
                    "out/b.txt",
                    "QmEntryB".to_owned(),
                    4,
                    None,
                    None,
                    false,
                    None,
                    None,
                    chrono::Utc::now(),
                ),
            ],
        }
    }

    #[tokio::test]
    async fn test_pinning_multipart_zip_outcome_unknown_reconciles_exact_attempt() {
        let completed = completed_archive("completion-attempt-1");
        let request = completed_zip_request(&completed);

        for (reconcile, expected_success) in [
            (FakeReconcileResult::Committed, true),
            (FakeReconcileResult::NotCommitted, false),
            (FakeReconcileResult::Unknown, false),
        ] {
            let store = FakeFinalizerStore::new(
                FakeCommitResult::OutcomeUnknown("completion-attempt-1".to_owned()),
                reconcile,
            );

            let result = finalize_completed_multipart_zip_with_store(
                &completed,
                request.clone(),
                &no_provider_limits(),
                &store,
            )
            .await;

            assert_eq!(result.is_ok(), expected_success);
            assert_eq!(store.commit_calls.load(Ordering::SeqCst), 1);
            assert_eq!(store.reconcile_calls.load(Ordering::SeqCst), 1);
            assert!(store.committed_requests.lock().unwrap().is_empty());
            let zip_requests = store.committed_zip_requests.lock().unwrap();
            assert_eq!(zip_requests.len(), 1);
            assert_eq!(zip_requests[0].0, completed.upload_target);
            assert_eq!(zip_requests[0].1.archive.object.id, "completion-attempt-1");
            drop(zip_requests);
            let reconciled = store.reconciled_archives.lock().unwrap();
            assert_eq!(reconciled.len(), 1);
            assert_eq!(reconciled[0].0, "upload-1");
            assert_eq!(reconciled[0].1.id, "completion-attempt-1");
            match reconcile {
                FakeReconcileResult::Committed => {
                    assert_eq!(result.unwrap().object_id, "completion-attempt-1");
                }
                FakeReconcileResult::NotCommitted => {
                    let error = result.unwrap_err();
                    assert_eq!(error.code().as_str(), "InternalError");
                    assert_eq!(
                        error.message(),
                        Some("internal error: forced unknown commit outcome")
                    );
                }
                FakeReconcileResult::Unknown => {
                    let error = result.unwrap_err();
                    assert_eq!(error.code().as_str(), "InternalError");
                    assert!(
                        error
                            .message()
                            .is_some_and(|message| message.contains("reconciliation failed"))
                    );
                }
            }
        }

        let mismatched =
            FakeFinalizerStore::new(FakeCommitResult::Ok, FakeReconcileResult::Committed);
        let mut mismatched_request = request;
        mismatched_request.archive.object.id = "wrong-attempt".to_owned();
        let error = finalize_completed_multipart_zip_with_store(
            &completed,
            mismatched_request,
            &no_provider_limits(),
            &mismatched,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code().as_str(), "InternalError");
        assert_eq!(mismatched.commit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(mismatched.reconcile_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn completed_multipart_reconciliation_checks_internal_object_not_public_version() {
        let completed = completed_archive("internal-completion-attempt");
        let request = completed_zip_request(&completed);
        let store = FakeFinalizerStore::new(
            FakeCommitResult::OutcomeUnknown("internal-completion-attempt".to_owned()),
            FakeReconcileResult::Committed,
        );

        let result = finalize_completed_multipart_zip_with_store(
            &completed,
            request,
            &no_provider_limits(),
            &store,
        )
        .await
        .unwrap();

        assert_eq!(result.object_id, "internal-completion-attempt");
        assert_ne!(
            result.version_id.as_deref(),
            Some("internal-completion-attempt")
        );
        let reconciled = store.reconciled_archives.lock().unwrap();
        assert_eq!(reconciled.len(), 1);
        assert_eq!(reconciled[0].1.id, "internal-completion-attempt");
    }

    fn no_provider_limits() -> ProviderLimitMap {
        ProviderLimitMap::new()
    }

    async fn assert_pin_add_count(kubo: &MockServer, cid: &str, expected: usize) {
        let expected_query = format!("arg={cid}");
        let requests = kubo.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| {
                    request.url.path() == "/api/v0/pin/add"
                        && request.url.query() == Some(expected_query.as_str())
                })
                .count(),
            expected,
            "unexpected pin/add count for {cid}"
        );
    }

    async fn assert_no_pin_removes(kubo: &MockServer, cids: &[&str]) {
        let requests = kubo.received_requests().await.unwrap();
        for cid in cids {
            let expected_query = format!("arg={cid}");
            assert!(
                !requests.iter().any(|request| {
                    request.url.path() == "/api/v0/pin/rm"
                        && request.url.query() == Some(expected_query.as_str())
                }),
                "must not remove pin for {cid}"
            );
        }
    }

    fn test_credentials() -> s3s::auth::Credentials {
        s3s::auth::Credentials {
            access_key: "test".into(),
            secret_key: s3s::auth::SecretKey::from("test"),
        }
    }

    fn multipart_create_request(bucket: &str, key: &str) -> S3Request<CreateMultipartUploadInput> {
        S3Request {
            input: CreateMultipartUploadInput {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                ..Default::default()
            },
            method: http::Method::POST,
            uri: format!("/{bucket}/{key}?uploads").parse().unwrap(),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: Some(test_credentials()),
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    async fn public_write_does_not_authorize_zip_intake_or_manual_pin_parts() {
        let kubo = multipart_kubo(&["QmPart"]).await;
        let mut state = test_state_with_bucket_and_kubo("fixture", kubo.uri()).await;
        Arc::get_mut(&mut state).unwrap().pinning =
            configured_pinning_coordinator("request", "one", "", false);
        crate::store::bucket::create_with_acl(
            state.store.db(),
            "test-bucket",
            Some("owner"),
            Some("public-read-write"),
        )
        .await
        .unwrap();
        let source_only = || {
            let mut req = multipart_create_request("test-bucket", "archive.zip");
            req.uri = "/test-bucket/archive.zip?uploads&decompress-zip=out/"
                .parse()
                .unwrap();
            req.headers
                .insert(crate::zip::options::ZIP_CONTRACT, "v2".parse().unwrap());
            req.headers.insert(
                crate::zip::options::PUBLISH_EXTRACTED,
                "false".parse().unwrap(),
            );
            req
        };
        let denied = create_multipart_upload(&state, source_only())
            .await
            .unwrap_err();
        assert_eq!(denied.code().as_str(), "AccessDenied");
        let mut owner = source_only();
        owner.credentials.as_mut().unwrap().access_key = "owner".into();
        let id = create_multipart_upload(&state, owner)
            .await
            .unwrap()
            .output
            .upload_id
            .unwrap();
        assert!(
            crate::store::multipart::v2_zip::read_by_upload(state.store.db(), &id)
                .await
                .unwrap()
                .is_some()
        );

        let mut create = multipart_create_request_with_tagging(
            "test-bucket",
            "archive.zip",
            "ipfs-s3%3Apin=true",
        );
        create.credentials.as_mut().unwrap().access_key = "owner".into();
        let id = create_multipart_upload(&state, create)
            .await
            .unwrap()
            .output
            .upload_id
            .unwrap();
        let denied = upload_part(&state, upload_part_request(&id, b"part"))
            .await
            .unwrap_err();
        assert_eq!(denied.code().as_str(), "AccessDenied");
        assert!(kubo.received_requests().await.unwrap().is_empty());
        let mut owner_part = upload_part_request(&id, b"part");
        owner_part.credentials.as_mut().unwrap().access_key = "owner".into();
        assert_eq!(
            upload_part(&state, owner_part)
                .await
                .unwrap()
                .output
                .e_tag
                .unwrap()
                .value(),
            "QmPart"
        );
    }

    #[tokio::test]
    async fn legacy_static_key_signs_mpu_that_anonymous_requests_cannot_resume() {
        use axum::{body::Body, error_handling::HandleError};
        use http::{Method, Request, StatusCode};
        use tower::ServiceExt as _;

        let legacy_key = "ipfs-s3:anonymous";
        let mut config = crate::config::Config::default_for_test();
        config.auth.credentials[0].access_key = legacy_key.to_owned();
        let mut state = test_state_with_bucket("fixture").await;
        Arc::get_mut(&mut state).unwrap().credentials =
            crate::auth::GatewayCredentials::from_config(&config).unwrap();
        crate::store::bucket::create_with_acl(
            state.store.db(),
            "test-bucket",
            Some(legacy_key),
            Some("public-read-write"),
        )
        .await
        .unwrap();
        let mut builder =
            s3s::service::S3ServiceBuilder::new(crate::s3::handler::S3Impl::new(state.clone()));
        builder.set_auth(crate::auth::GatewayAuth::new(state.clone()));
        builder.set_access(access::GatewayAccess(state.clone()));
        let app = axum::Router::new().fallback_service(HandleError::new(
            builder.build(),
            |_: s3s::HttpError| async { StatusCode::INTERNAL_SERVER_ERROR },
        ));
        let uri = crate::s3::sigv4::presign_sigv4_query(
            &Method::POST,
            "http://localhost",
            "test-bucket",
            "archive.zip",
            &[("uploads", "")],
            legacy_key,
            "test",
            None,
            60,
            chrono::Utc::now(),
        );
        let create = Request::post(uri)
            .header("host", "localhost")
            .header("content-length", "0")
            .body(Body::empty())
            .unwrap();
        let created = app.clone().oneshot(create).await.unwrap();
        let status = created.status();
        let body = axum::body::to_bytes(created.into_body(), 8192)
            .await
            .unwrap();
        let xml = std::str::from_utf8(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{xml}");
        let id = xml
            .split_once("<UploadId>")
            .unwrap()
            .1
            .split_once("</UploadId>")
            .unwrap()
            .0;
        assert!(uuid::Uuid::parse_str(id).is_ok());
        let upload = crate::store::multipart::get_upload(state.store.db(), id)
            .await
            .unwrap();
        let decision = crate::store::multipart::decision_from_upload(&upload)
            .unwrap()
            .unwrap();
        assert_eq!(decision.origin.principal_id, legacy_key);

        let complete = r#"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"QmPart"</ETag></Part></CompleteMultipartUpload>"#;
        for request in [
            Request::put(format!(
                "/test-bucket/archive.zip?partNumber=1&uploadId={id}"
            ))
            .header("content-length", "4")
            .body(Body::from("part"))
            .unwrap(),
            Request::post(format!("/test-bucket/archive.zip?uploadId={id}"))
                .header("content-type", "application/xml")
                .header("content-length", complete.len().to_string())
                .body(Body::from(complete))
                .unwrap(),
        ] {
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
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

    async fn authentication_kubo(bodies: HashMap<String, Vec<u8>>) -> MockServer {
        let kubo = MockServer::start().await;
        let bodies = Arc::new(bodies);
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(move |request: &wiremock::Request| {
                let cid = request
                    .url
                    .query_pairs()
                    .find(|(name, _)| name == "arg")
                    .map(|(_, value)| value.into_owned())
                    .expect("cat CID");
                match bodies.get(&cid) {
                    Some(body) => ResponseTemplate::new(200).set_body_bytes(body.clone()),
                    None => ResponseTemplate::new(404).set_body_string("unknown CID"),
                }
            })
            .mount(&kubo)
            .await;
        kubo
    }

    fn fixed_encrypted_chunk(
        key: &crate::crypto::ObjectKey,
        nonce_byte: u8,
        plaintext: &[u8],
    ) -> Vec<u8> {
        crate::crypto::aes_gcm::encrypt_chunk(key, &[nonce_byte; 12], plaintext)
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn authenticate_sse_c_parts_preflights_all_negative_sizes_before_cat() {
        let kubo = authentication_kubo(HashMap::from([
            ("valid".to_owned(), Vec::new()),
            ("negative".to_owned(), Vec::new()),
        ]))
        .await;
        let parts = vec![("valid".to_owned(), 0), ("negative".to_owned(), -1)];

        let error = authenticate_sse_c_parts(
            &crate::kubo::KuboClient::new(kubo.uri()),
            &parts,
            Arc::new(crate::crypto::ObjectKey { bytes: [7; 32] }),
        )
        .await
        .unwrap_err();

        assert_eq!(error.code().as_str(), "InvalidPart");
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn authenticate_sse_c_parts_maps_a_stalled_kubo_body_to_fixed_internal_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (first_chunk_sent, first_chunk_observed) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0_u8; 1];
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nX\r\n")
                .await
                .unwrap();
            first_chunk_sent.send(()).unwrap();
            std::future::pending::<()>().await;
        });

        let client = crate::kubo::KuboClient::new_with_timeouts(
            endpoint,
            Duration::from_secs(300),
            Duration::from_millis(50),
        );
        let parts = vec![("QmStalled".to_owned(), 1)];
        let authentication = tokio::spawn(async move {
            authenticate_sse_c_parts(
                &client,
                &parts,
                Arc::new(crate::crypto::ObjectKey { bytes: [7; 32] }),
            )
            .await
        });
        first_chunk_observed.await.unwrap();
        let error = tokio::time::timeout(Duration::from_secs(2), authentication)
            .await
            .expect("a stalled Kubo part body must not hang authentication")
            .unwrap()
            .expect_err("a stalled Kubo part body must fail authentication");

        assert_eq!(error.code().as_str(), "InternalError");
        assert_eq!(
            error.message(),
            Some(crate::error::INTERNAL_STORAGE_BACKEND_ERROR)
        );
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn authenticate_sse_c_parts_checked_size_overflow_is_invalid_part() {
        let error = checked_part_plaintext_size(i64::MAX, 1).unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidPart");
    }

    #[tokio::test]
    async fn authenticate_sse_c_parts_enforces_exact_recorded_plaintext_size() {
        let key = crate::crypto::ObjectKey { bytes: [7; 32] };
        let full = vec![0x41; crate::crypto::chunker::CHUNK_SIZE];
        let tail = b"tail";
        let mut exact_multi = fixed_encrypted_chunk(&key, 1, &full);
        exact_multi.extend_from_slice(&fixed_encrypted_chunk(&key, 2, tail));
        let full_boundary = fixed_encrypted_chunk(&key, 3, &full);
        let mut truncated = fixed_encrypted_chunk(&key, 4, b"truncated");
        truncated.pop();
        let mut invalid_tag = fixed_encrypted_chunk(&key, 5, b"tag");
        *invalid_tag.last_mut().unwrap() ^= 0x80;
        let kubo = authentication_kubo(HashMap::from([
            ("empty".to_owned(), Vec::new()),
            ("truncated".to_owned(), truncated),
            ("boundary".to_owned(), full_boundary),
            ("invalid-tag".to_owned(), invalid_tag),
            ("exact".to_owned(), exact_multi),
        ]))
        .await;
        let client = crate::kubo::KuboClient::new(kubo.uri());
        let key = Arc::new(key);

        authenticate_sse_c_parts(&client, &[("empty".to_owned(), 0)], key.clone())
            .await
            .unwrap();

        for (cid, expected) in [
            ("empty", 1_i64),
            ("truncated", 9),
            (
                "boundary",
                i64::try_from(crate::crypto::chunker::CHUNK_SIZE).unwrap() - 1,
            ),
            ("invalid-tag", 3),
        ] {
            let error =
                authenticate_sse_c_parts(&client, &[(cid.to_owned(), expected)], key.clone())
                    .await
                    .unwrap_err();
            assert_eq!(error.code().as_str(), "InvalidPart", "case {cid}");
        }

        authenticate_sse_c_parts(
            &client,
            &[(
                "exact".to_owned(),
                i64::try_from(crate::crypto::chunker::CHUNK_SIZE + tail.len()).unwrap(),
            )],
            key,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn create_sse_c_persists_exact_fingerprint() {
        let state = test_state_with_bucket("test-bucket").await;
        let mut req = multipart_create_request("test-bucket", "archive.zip");
        req.headers = valid_sse_c_headers();
        let expected_fingerprint = state
            .master_key
            .sse_c_key_fingerprint(&extract_sse_c_key(&req.headers).unwrap());

        let response = create_multipart_upload(&state, req).await.unwrap();
        let upload_id = response.output.upload_id.unwrap();
        let upload = crate::store::entities::multipart_upload::Entity::find_by_id(upload_id)
            .one(state.store.db())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(upload.encryption_mode, "sse_c");
        assert!(upload.key_wrap.is_none());
        assert_eq!(
            upload.sse_c_key_fingerprint.as_deref(),
            Some(expected_fingerprint.as_str())
        );
    }

    #[tokio::test]
    async fn create_sse_c_rejects_invalid_or_partial_headers_before_insert() {
        use base64::Engine;

        let state = test_state_with_bucket("test-bucket").await;
        let mut malformed_headers = Vec::new();

        let mut wrong_md5 = valid_sse_c_headers();
        wrong_md5.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            base64::engine::general_purpose::STANDARD
                .encode([0; 16])
                .parse()
                .unwrap(),
        );
        malformed_headers.push(wrong_md5);

        for missing_header in [
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ] {
            let mut headers = valid_sse_c_headers();
            headers.remove(missing_header);
            malformed_headers.push(headers);
        }

        let mut mixed_headers = valid_sse_c_headers();
        mixed_headers.insert(
            "x-amz-server-side-encryption",
            http::HeaderValue::from_static("AES256"),
        );
        malformed_headers.push(mixed_headers);

        for headers in malformed_headers {
            let mut req = multipart_create_request("test-bucket", "archive.zip");
            req.headers = headers;
            assert_eq!(
                create_multipart_upload(&state, req)
                    .await
                    .unwrap_err()
                    .code()
                    .as_str(),
                "InvalidArgument"
            );
            assert!(
                crate::store::entities::multipart_upload::Entity::find()
                    .all(state.store.db())
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn create_plain_and_sse_s3_store_no_sse_c_fingerprint() {
        let state = test_state_with_bucket("test-bucket").await;

        let plain =
            create_multipart_upload(&state, multipart_create_request("test-bucket", "plain.zip"))
                .await
                .unwrap();
        let mut sse_s3_req = multipart_create_request("test-bucket", "sse-s3.zip");
        sse_s3_req.headers.insert(
            "x-amz-server-side-encryption",
            http::HeaderValue::from_static("AES256"),
        );
        let sse_s3 = create_multipart_upload(&state, sse_s3_req).await.unwrap();

        for upload_id in [
            plain.output.upload_id.unwrap(),
            sse_s3.output.upload_id.unwrap(),
        ] {
            let upload = crate::store::entities::multipart_upload::Entity::find_by_id(upload_id)
                .one(state.store.db())
                .await
                .unwrap()
                .unwrap();
            assert!(upload.sse_c_key_fingerprint.is_none());
        }
    }

    #[tokio::test]
    async fn create_multipart_upload_decodes_shared_query_once() {
        let state = test_state_with_bucket("test-bucket").await;
        let mut req = multipart_create_request("test-bucket", "archive.zip");
        req.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2Fnested%2F&decompress-zip-result=false"
            .parse()
            .unwrap();

        create_multipart_upload(&state, req).await.unwrap();

        let upload = crate::store::entities::multipart_upload::Entity::find()
            .one(state.store.db())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            upload.decompress_zip_target.as_deref(),
            Some("prefix/nested/")
        );
        assert!(!upload.decompress_zip_result);
    }

    #[tokio::test]
    async fn create_multipart_upload_rejects_invalid_query_utf8() {
        let state = test_state_with_bucket("test-bucket").await;
        let mut req = multipart_create_request("test-bucket", "archive.zip");
        req.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=%FF"
            .parse()
            .unwrap();

        assert_eq!(
            create_multipart_upload(&state, req)
                .await
                .unwrap_err()
                .code()
                .as_str(),
            "InvalidArgument"
        );
    }

    #[tokio::test]
    async fn create_multipart_upload_rejects_decompress_sse() {
        let state = test_state_with_bucket("test-bucket").await;
        let mut req = multipart_create_request("test-bucket", "archive.zip");
        req.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2F"
            .parse()
            .unwrap();
        req.headers.insert(
            "x-amz-server-side-encryption",
            http::HeaderValue::from_static("AES256"),
        );

        assert_eq!(
            create_multipart_upload(&state, req)
                .await
                .unwrap_err()
                .code()
                .as_str(),
            "InvalidArgument"
        );
    }

    #[test]
    fn decompress_upload_options_preserve_single_values_and_reject_duplicate_or_malformed_controls()
    {
        let single = "/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2Fnested%2F&decompress-zip-result=false"
            .parse::<http::Uri>().unwrap();
        assert_eq!(
            parse_decompress_upload_options(&single).unwrap(),
            (Some("prefix/nested/".to_owned()), false)
        );
        let defaults = "/test-bucket/archive.zip?uploads"
            .parse::<http::Uri>()
            .unwrap();
        assert_eq!(
            parse_decompress_upload_options(&defaults).unwrap(),
            (None, true)
        );
        for query in [
            "decompress-zip=first%2F&decompress-zip-result=false&decompress-zip=last%2Fnested%2F&decompress-zip-result=False",
            "decompress-zip=prefix%2F&decompress-zip-result=False",
            "decompress-zip=prefix%2F&decompress-zip-result=false&decompress-zip-result=false",
            "decompress-zip=prefix%2F&decompress-zip-result=true&decompress-zip-result=false",
            "decompress-zip=prefix%2F&decompress-zip-result=false&decompress-zip-result=true",
        ] {
            let uri = format!("/test-bucket/archive.zip?uploads&{query}")
                .parse()
                .unwrap();
            assert_eq!(
                parse_decompress_upload_options(&uri)
                    .unwrap_err()
                    .code()
                    .as_str(),
                "InvalidRequest",
                "{query}"
            );
        }
    }

    #[test]
    fn decompress_upload_options_validate_every_target_and_reject_duplicate_queries() {
        let single = "/test-bucket/archive.zip?uploads&decompress-zip=prefix%2F"
            .parse::<http::Uri>()
            .unwrap();
        assert_eq!(
            parse_decompress_upload_options(&single).unwrap(),
            (Some("prefix/".to_owned()), true)
        );
        let encoded_once = "/test-bucket/archive.zip?uploads&decompress-zip=prefix%252Fnested%252F"
            .parse::<http::Uri>()
            .unwrap();
        let pairs = crate::s3::query::decoded_query_pairs(&encoded_once).unwrap();
        assert_eq!(
            pairs
                .iter()
                .find(|(name, _)| name == "decompress-zip")
                .unwrap()
                .1,
            "prefix%2Fnested%2F"
        );
        for query in [
            "decompress-zip=../bad",
            "decompress-zip=../bad&decompress-zip=prefix%2F",
            "decompress-zip=prefix%2F&decompress-zip=../bad",
            "decompress-zip=prefix%2F&decompress-zip=prefix%2F",
            "decompress-zip=first%2F&decompress-zip=last%2F",
            "decompress-zip=prefix%2F&decompress%2Dzip=prefix%2F",
        ] {
            let uri = format!("/test-bucket/archive.zip?uploads&{query}")
                .parse()
                .unwrap();
            assert_eq!(
                parse_decompress_upload_options(&uri)
                    .unwrap_err()
                    .code()
                    .as_str(),
                "InvalidRequest",
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn create_multipart_upload_rejects_decompress_with_any_sse_header() {
        for header in [
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ] {
            let state = test_state_with_bucket("test-bucket").await;
            let mut req = multipart_create_request("test-bucket", "archive.zip");
            req.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2F"
                .parse()
                .unwrap();
            req.headers.insert(
                http::header::HeaderName::from_static(header),
                http::HeaderValue::from_static("bogus"),
            );

            assert_eq!(
                create_multipart_upload(&state, req)
                    .await
                    .unwrap_err()
                    .code()
                    .as_str(),
                "InvalidArgument",
                "header {header} must be rejected before encryption parsing"
            );
        }
    }

    #[tokio::test]
    async fn upload_part_replacement_keeps_old_and_new_part_pins() {
        let kubo = multipart_kubo(&["QmOldPart", "QmNewPart"]).await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_plain_upload(&state, "upload-1").await;

        upload_part(&state, upload_part_request("upload-1", b"old"))
            .await
            .unwrap();
        upload_part(&state, upload_part_request("upload-1", b"new data"))
            .await
            .unwrap();

        let part = crate::store::multipart::get_part(state.store.db(), "upload-1", 1)
            .await
            .unwrap();
        assert_eq!(part.cid, "QmNewPart");
        assert_eq!(part.size, 8);
        assert_pin_add_count(&kubo, "QmOldPart", 1).await;
        assert_pin_add_count(&kubo, "QmNewPart", 1).await;
        assert_no_pin_removes(&kubo, &["QmOldPart", "QmNewPart"]).await;
    }

    #[tokio::test]
    async fn upload_part_initial_db_failure_keeps_new_pin() {
        let kubo = multipart_kubo(&["QmNewPart"]).await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_plain_upload(&state, "upload-1").await;
        state
            .store
            .db()
            .execute(Statement::from_string(
                DatabaseBackend::Sqlite,
                "CREATE TRIGGER fail_part_insert BEFORE INSERT ON multipart_parts \
                 BEGIN SELECT RAISE(FAIL, 'forced part insert failure'); END;",
            ))
            .await
            .unwrap();

        let error = upload_part(&state, upload_part_request("upload-1", b"new"))
            .await
            .unwrap_err();

        assert_eq!(error.code().as_str(), "InternalError");
        assert!(
            crate::store::multipart::list_parts(state.store.db(), "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_pin_add_count(&kubo, "QmNewPart", 1).await;
        assert_no_pin_removes(&kubo, &["QmNewPart"]).await;
    }

    #[tokio::test]
    async fn upload_part_db_failure_keeps_new_pin_and_old_row() {
        let kubo = multipart_kubo(&["QmNewPart"]).await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmOldPart",
            3,
            "QmOldPart",
        )
        .await
        .unwrap();
        state
            .store
            .db()
            .execute(Statement::from_string(
                DatabaseBackend::Sqlite,
                "CREATE TRIGGER fail_part_update BEFORE UPDATE ON multipart_parts \
                 BEGIN SELECT RAISE(FAIL, 'forced part update failure'); END;",
            ))
            .await
            .unwrap();

        let error = upload_part(&state, upload_part_request("upload-1", b"new"))
            .await
            .unwrap_err();

        assert_eq!(error.code().as_str(), "InternalError");
        let part = crate::store::multipart::get_part(state.store.db(), "upload-1", 1)
            .await
            .unwrap();
        assert_eq!(part.cid, "QmOldPart");
        assert_pin_add_count(&kubo, "QmNewPart", 1).await;
        assert_no_pin_removes(&kubo, &["QmOldPart", "QmNewPart"]).await;
    }

    #[tokio::test]
    async fn complete_inner_returns_archive_with_distinct_encryption_and_attempt_identities() {
        let kubo = multipart_kubo(&["QmRoot", "QmRoot"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        let controls = crate::zip::options::parse_authenticated_zip_controls(
            &http::HeaderMap::new(),
            &[
                ("decompress-zip".into(), "prefix/".into()),
                ("decompress-zip-result".into(), "false".into()),
            ],
            &[],
            true,
            state.pinning.zip_root_default(),
        )
        .unwrap()
        .unwrap();
        let intent = crate::pinning::zip_policy::capture_zip_intent(
            state.pinning.effective_config(),
            state.pinning.decompress_zip_config(),
            state.pinning.control_mode(),
            crate::pinning::zip_policy::ZipCaptureContext {
                bucket: "test-bucket",
                source_key: "archive.zip",
                target_prefix: "prefix/",
                tags: &[],
            },
            &controls,
            DecisionOrigin::new("test", "upload-1"),
        )
        .unwrap();
        let txn = state.store.db().begin().await.unwrap();
        crate::store::import::ownership::lock_bucket_for_ownership(&txn, "test-bucket")
            .await
            .unwrap();
        let mut admission = crate::s3::route::decompress_zip::legacy_batch_admission(
            "mpu",
            "upload-1",
            "test",
            "test-bucket",
            "archive.zip",
            "prefix/",
            intent.controls().root.enabled(),
        );
        admission.captured_options = serde_json::json!({
            "root_enabled": intent.controls().root.enabled(), "target_prefix": "prefix/",
            "result_enabled": false, "zip_intent": intent, "tags": [],
        })
        .to_string();
        let original =
            crate::store::zip::BatchAdmission::admit_legacy_in_transaction(&txn, &admission)
                .await
                .unwrap();
        assert_eq!(
            crate::store::pinning::publication::decode_zip_capture_json(&original.captured_options)
                .unwrap(),
            intent
        );
        crate::store::multipart::create_upload_with_zip_intent(
            &txn,
            "upload-1",
            "encryption-object-1",
            "test-bucket",
            "archive.zip",
            "none",
            None,
            None,
            Some("application/zip"),
            Some(serde_json::json!({"source": "multipart"})),
            &[],
            Some("prefix/"),
            false,
            Some(intent.source_decision()),
            Some(&intent),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();

        let mut first_request = complete_request("upload-1", "QmPart");
        first_request.credentials =
            multipart_create_request("test-bucket", "archive.zip").credentials;
        assert_eq!(
            crate::s3::ops::object::principal_id(&state, &first_request).unwrap(),
            intent.origin().principal_id
        );
        let mut second_request = complete_request("upload-1", "QmPart");
        second_request.credentials =
            multipart_create_request("test-bucket", "archive.zip").credentials;
        let first = complete_multipart_upload_inner(&state, first_request)
            .await
            .unwrap();
        let second = complete_multipart_upload_inner(&state, second_request)
            .await
            .unwrap();

        assert_eq!(first.bucket, "test-bucket");
        assert_eq!(first.key, "archive.zip");
        assert_eq!(first.upload_id, "upload-1");
        assert_eq!(first.encryption_object_id, "encryption-object-1");
        assert_eq!(second.encryption_object_id, "encryption-object-1");
        uuid::Uuid::parse_str(&first.completion_attempt_id).unwrap();
        uuid::Uuid::parse_str(&second.completion_attempt_id).unwrap();
        assert_ne!(first.completion_attempt_id, second.completion_attempt_id);
        assert_eq!(first.root_cid, "QmRoot");
        assert_eq!(second.root_cid, "QmRoot");
        assert_eq!(first.total_size, 9);
        assert_eq!(first.content_type.as_deref(), Some("application/zip"));
        assert_eq!(
            first.metadata,
            Some(serde_json::json!({"source": "multipart"}))
        );
        assert!(!first.encrypted);
        assert!(first.key_wrap.is_none());
        assert_eq!(first.decompress_zip_target.as_deref(), Some("prefix/"));
        assert!(!first.decompress_zip_result);
        assert!(first.server_side_encryption.is_none());
        assert!(
            crate::store::entities::object::Entity::find_by_id(&first.completion_attempt_id)
                .one(state.store.db())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            crate::store::entities::object::Entity::find_by_id(&second.completion_attempt_id)
                .one(state.store.db())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_ok()
        );
        assert!(
            crate::store::multipart::get_part(state.store.db(), "upload-1", 1)
                .await
                .is_ok()
        );
        assert_pin_add_count(&kubo, "QmRoot", 2).await;
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn complete_inner_sse_reencrypts_with_an_embedded_random_nonce() {
        let object_key = crate::crypto::key::ObjectKey { bytes: [7; 32] };
        let master_key = crate::crypto::key::MasterKey::from_hex(
            "0000000000000000000000000000000000000000000000000000000000000000",
        )
        .unwrap();
        let wrapped_key = master_key.wrap(&object_key).unwrap();
        let part_nonce = [0x21; 12];
        let encrypted_part =
            crate::crypto::aes_gcm::encrypt_chunk(&object_key, &part_nonce, b"part data").unwrap();
        let kubo = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v0/add"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"Hash\":\"QmRoot\",\"Size\":\"9\"}\n"),
            )
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/pin/add"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"Pins\":[]}"))
            .mount(&kubo)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(encrypted_part))
            .mount(&kubo)
            .await;
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        crate::store::bucket::create(&db, "test-bucket", None)
            .await
            .unwrap();
        let state = Arc::new(AppState {
            kubo: crate::kubo::KuboClient::new(kubo.uri()),
            cold_kubo: None,
            store: crate::store::Store::new(db),
            credentials: Default::default(),
            master_key,
            pinning: crate::pinning::coordinator::PinningCoordinator::disabled_for_test(),
        });
        crate::store::multipart::create_upload(
            state.store.db(),
            "upload-1",
            "encryption-object-1",
            "test-bucket",
            "archive.zip",
            "sse_s3",
            Some(&wrapped_key),
            None,
            Some("application/zip"),
            None,
            &[],
            None,
            true,
        )
        .await
        .unwrap();
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmEncryptedPart",
            9,
            "QmEncryptedPart",
        )
        .await
        .unwrap();

        let completed = complete_multipart_upload_inner(
            &state,
            complete_request("upload-1", "QmEncryptedPart"),
        )
        .await
        .unwrap();

        assert_eq!(completed.encryption_object_id, "encryption-object-1");
        assert!(completed.encrypted);
        assert_eq!(completed.key_wrap.as_deref(), Some(wrapped_key.as_str()));
        let requests = kubo.received_requests().await.unwrap();
        let add_body = &requests
            .iter()
            .find(|request| request.url.path() == "/api/v0/add")
            .unwrap()
            .body;
        let frame_len = b"part data".len() + 12 + 16;
        assert!(add_body.windows(frame_len).any(|window| {
            crate::crypto::aes_gcm::decrypt_chunk(&object_key, window)
                .is_ok_and(|plaintext| plaintext.as_ref() == b"part data")
        }));
    }

    #[tokio::test]
    async fn shared_part_cid_survives_upload_part_replacement() {
        let kubo = multipart_kubo(&["QmNewPart"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"shared bytes"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_ordinary_shared_object(&state, "QmSharedPart", 12).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmSharedPart",
            12,
            "QmSharedPart",
        )
        .await
        .unwrap();

        upload_part(&state, upload_part_request("upload-1", b"replacement"))
            .await
            .unwrap();

        assert_eq!(
            read_object_through_get(&state, "ordinary.txt").await,
            b"shared bytes"
        );
        assert_no_pin_removes(&kubo, &["QmSharedPart", "QmNewPart"]).await;
    }

    #[tokio::test]
    async fn shared_part_cid_survives_abort() {
        let kubo = multipart_kubo(&[]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"shared bytes"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_ordinary_shared_object(&state, "QmSharedPart", 12).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmSharedPart",
            12,
            "QmSharedPart",
        )
        .await
        .unwrap();

        abort_multipart_upload(&state, abort_request("upload-1"))
            .await
            .unwrap();

        assert_eq!(
            read_object_through_get(&state, "ordinary.txt").await,
            b"shared bytes"
        );
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_err()
        );
        assert!(
            crate::store::multipart::list_parts(state.store.db(), "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_no_pin_removes(&kubo, &["QmSharedPart"]).await;
    }

    #[tokio::test]
    async fn shared_part_cid_survives_complete() {
        let kubo = multipart_kubo(&["QmRoot"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"shared bytes"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_ordinary_shared_object(&state, "QmSharedPart", 12).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmSharedPart",
            12,
            "QmSharedPart",
        )
        .await
        .unwrap();

        complete_multipart_upload(&state, complete_request("upload-1", "QmSharedPart"))
            .await
            .unwrap();

        assert_eq!(
            read_object_through_get(&state, "ordinary.txt").await,
            b"shared bytes"
        );
        assert_no_pin_removes(&kubo, &["QmSharedPart", "QmRoot"]).await;
    }

    #[tokio::test]
    async fn complete_single_part_equal_root_keeps_readable_cid() {
        let kubo = multipart_kubo(&["QmPart"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        crate::store::bucket::set_versioning_state(
            state.store.db(),
            "test-bucket",
            crate::store::object_version::BucketVersioningState::Enabled,
        )
        .await
        .unwrap();
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();

        let response = complete_multipart_upload(&state, complete_request("upload-1", "QmPart"))
            .await
            .unwrap();
        uuid::Uuid::parse_str(response.output.version_id.as_deref().unwrap()).unwrap();

        let latest =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
                .await
                .unwrap();
        assert_eq!(latest.cid, "QmPart");
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_err()
        );
        assert!(
            crate::store::multipart::list_parts(state.store.db(), "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            read_object_through_get(&state, "archive.zip").await,
            b"part data"
        );
        assert_no_pin_removes(&kubo, &["QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalizer_outcome_unknown_committed_reconciles_full_request_once() {
        let kubo = MockServer::start().await;
        let archive = completed_archive("attempt-1");
        let store = FakeFinalizerStore::new(
            FakeCommitResult::OutcomeUnknown("attempt-1".to_owned()),
            FakeReconcileResult::Committed,
        );

        finalize_completed_multipart_archive_with_store(&archive, &no_provider_limits(), &store)
            .await
            .unwrap();

        assert_eq!(store.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.reconcile_calls.load(Ordering::SeqCst), 1);
        {
            let requests = store.committed_requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].0, archive.upload_target);
            assert_eq!(requests[0].1.object.id, "attempt-1");
            assert_eq!(requests[0].1.object.bucket, archive.bucket);
            assert_eq!(requests[0].1.object.key, archive.key);
            assert_eq!(requests[0].1.object.cid, "QmRoot");
            assert_eq!(requests[0].1.object.logical_size, archive.total_size);
            assert_eq!(requests[0].1.object.content_type, archive.content_type);
            assert_eq!(requests[0].1.object.etag, archive.root_cid);
            assert_eq!(requests[0].1.object.metadata, archive.metadata);
            assert_eq!(requests[0].1.object.encrypted, archive.encrypted);
            assert_eq!(requests[0].1.object.key_wrap, archive.key_wrap);
            assert_eq!(
                requests[0].1.object.sse_c_key_fingerprint,
                archive.sse_c_key_fingerprint
            );
            assert!(requests[0].1.object.multipart);
            assert_eq!(requests[0].1.tags, archive.tags);
            assert_eq!(requests[0].1.policy, archive.publication_policy);
            assert_eq!(requests[0].1.object_target.cid, archive.root_cid);
            assert_eq!(requests[0].1.object_target.logical_size, archive.total_size);
            assert!(requests[0].2.is_empty());
        }
        {
            let reconciled = store.reconciled_archives.lock().unwrap();
            assert_eq!(reconciled.len(), 1);
            assert_eq!(reconciled[0].0, "upload-1");
            assert_eq!(reconciled[0].1.id, "attempt-1");
        }
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalizer_success_and_rolled_back_preserve_decision_table() {
        let kubo = MockServer::start().await;
        let archive = completed_archive("attempt-1");
        let committed = FakeFinalizerStore::new(FakeCommitResult::Ok, FakeReconcileResult::Unknown);
        finalize_completed_multipart_archive_with_store(
            &archive,
            &no_provider_limits(),
            &committed,
        )
        .await
        .unwrap();
        assert_eq!(committed.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(committed.reconcile_calls.load(Ordering::SeqCst), 0);

        let rolled_back = FakeFinalizerStore::new(
            FakeCommitResult::RolledBack("attempt-1".to_owned()),
            FakeReconcileResult::Unknown,
        );
        let error = finalize_completed_multipart_archive_with_store(
            &archive,
            &no_provider_limits(),
            &rolled_back,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code().as_str(), "InternalError");
        assert_eq!(rolled_back.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(rolled_back.reconcile_calls.load(Ordering::SeqCst), 0);
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalizer_outcome_unknown_not_committed_returns_original_error() {
        let kubo = MockServer::start().await;
        let archive = completed_archive("attempt-1");
        let store = FakeFinalizerStore::new(
            FakeCommitResult::OutcomeUnknown("attempt-1".to_owned()),
            FakeReconcileResult::NotCommitted,
        );

        let error = finalize_completed_multipart_archive_with_store(
            &archive,
            &no_provider_limits(),
            &store,
        )
        .await
        .unwrap_err();

        assert_eq!(error.code().as_str(), "InternalError");
        assert!(error.to_string().contains("forced unknown commit outcome"));
        assert_eq!(store.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.reconcile_calls.load(Ordering::SeqCst), 1);
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalizer_outcome_unknown_query_failure_reports_bounded_diagnostics() {
        let kubo = MockServer::start().await;
        let archive = completed_archive("attempt-1");
        let store = FakeFinalizerStore::new(
            FakeCommitResult::OutcomeUnknown("attempt-1".to_owned()),
            FakeReconcileResult::Unknown,
        );

        let error = finalize_completed_multipart_archive_with_store(
            &archive,
            &no_provider_limits(),
            &store,
        )
        .await
        .unwrap_err();

        assert_eq!(error.code().as_str(), "InternalError");
        assert!(error.to_string().contains("forced unknown commit outcome"));
        assert!(error.to_string().contains("forced query failure"));
        assert!(error.to_string().contains("reconciliation failed"));
        assert!(error.to_string().len() < 1_200);
        assert_eq!(store.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.reconcile_calls.load(Ordering::SeqCst), 1);
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalizer_rejects_error_for_different_completion_attempt() {
        let kubo = MockServer::start().await;
        let archive = completed_archive("attempt-1");
        let store = FakeFinalizerStore::new(
            FakeCommitResult::OutcomeUnknown("other-attempt".to_owned()),
            FakeReconcileResult::Committed,
        );

        let error = finalize_completed_multipart_archive_with_store(
            &archive,
            &no_provider_limits(),
            &store,
        )
        .await
        .unwrap_err();

        assert_eq!(error.code().as_str(), "InternalError");
        assert_eq!(store.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.reconcile_calls.load(Ordering::SeqCst), 0);
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_finalize_delete_trigger_reports_rolled_back_and_keeps_all_pins() {
        let kubo = multipart_kubo(&["QmRootFirst", "QmRootRetry"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        crate::store::object::upsert(
            state.store.db(),
            "old-object",
            "test-bucket",
            "archive.zip",
            "QmOld",
            3,
            Some("text/plain"),
            "QmOld",
            None,
            false,
            None,
            None,
            false,
        )
        .await
        .unwrap();
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();

        let first = complete_multipart_upload_inner(&state, complete_request("upload-1", "QmPart"))
            .await
            .unwrap();
        state
            .store
            .db()
            .execute(Statement::from_string(
                DatabaseBackend::Sqlite,
                "CREATE TRIGGER fail_multipart_upload_delete \
                 BEFORE DELETE ON multipart_uploads \
                 BEGIN SELECT RAISE(FAIL, 'forced multipart delete failure'); END;",
            ))
            .await
            .unwrap();

        let finalize_error = finalize_completed_multipart_archive(&state, &first)
            .await
            .unwrap_err();
        assert_eq!(finalize_error.code().as_str(), "InternalError");
        assert_eq!(
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip",)
                .await
                .unwrap()
                .id,
            "old-object"
        );
        assert!(
            crate::store::entities::object::Entity::find_by_id(&first.completion_attempt_id)
                .one(state.store.db())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_ok()
        );
        assert!(
            crate::store::multipart::get_part(state.store.db(), "upload-1", 1)
                .await
                .is_ok()
        );
        assert_no_pin_removes(&kubo, &["QmRootFirst", "QmPart"]).await;

        state
            .store
            .db()
            .execute(Statement::from_string(
                DatabaseBackend::Sqlite,
                "DROP TRIGGER fail_multipart_upload_delete",
            ))
            .await
            .unwrap();
        let second =
            complete_multipart_upload_inner(&state, complete_request("upload-1", "QmPart"))
                .await
                .unwrap();
        finalize_completed_multipart_archive(&state, &second)
            .await
            .unwrap();

        let latest =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
                .await
                .unwrap();
        assert_eq!(latest.id, second.completion_attempt_id);
        let old = crate::store::entities::object::Entity::find_by_id("old-object")
            .one(state.store.db())
            .await
            .unwrap()
            .unwrap();
        assert!(!old.is_latest);
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_err()
        );
        assert!(
            crate::store::multipart::list_parts(state.store.db(), "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_no_pin_removes(&kubo, &["QmRootFirst", "QmRootRetry", "QmPart"]).await;
    }

    #[tokio::test]
    async fn outcome_unknown_attempt_a_does_not_adopt_attempt_b_commit() {
        let kubo = MockServer::start().await;
        let state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();
        let mut archive_a = completed_archive("attempt-a");
        archive_a.mutation_guard = crate::store::import::ownership::admit_content_mutation(
            state.store.db(),
            &archive_a.bucket,
            &archive_a.key,
            None,
            crate::import::SupersedeReason::CompleteMultipartUpload,
            chrono::Utc::now(),
        )
        .await
        .unwrap();
        let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
        let (reconcile_tx, reconcile_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let a_store = Arc::new(BlockingUnknownFinalizerStore {
            db: state.store.db().clone(),
            commit_signal: tokio::sync::Mutex::new(Some(commit_tx)),
            reconcile_signal: tokio::sync::Mutex::new(Some(reconcile_tx)),
            release_reconcile: tokio::sync::Mutex::new(Some(release_rx)),
        });

        let a_task = tokio::spawn({
            let store = a_store.clone();
            async move {
                finalize_completed_multipart_archive_with_store(
                    &archive_a,
                    &no_provider_limits(),
                    store.as_ref(),
                )
                .await
            }
        });
        commit_rx.await.unwrap();
        reconcile_rx.await.unwrap();

        let mut archive_b = completed_archive("attempt-b");
        archive_b.upload_target.initiated_at =
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .unwrap()
                .created_at;
        archive_b.mutation_guard = crate::store::import::ownership::admit_content_mutation(
            state.store.db(),
            &archive_b.bucket,
            &archive_b.key,
            None,
            crate::import::SupersedeReason::CompleteMultipartUpload,
            chrono::Utc::now(),
        )
        .await
        .unwrap();
        let b_result = finalize_completed_multipart_archive(&state, &archive_b).await;
        release_tx.send(()).unwrap();
        let a_result = a_task.await.unwrap();

        assert!(a_result.is_err());
        assert!(b_result.is_ok());
        assert!(
            crate::store::entities::object::Entity::find_by_id("attempt-a")
                .one(state.store.db())
                .await
                .unwrap()
                .is_none()
        );
        let winner = crate::store::entities::object::Entity::find_by_id("attempt-b")
            .one(state.store.db())
            .await
            .unwrap()
            .unwrap();
        assert!(winner.is_latest);
        assert_eq!(winner.cid, "QmRoot");
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_err()
        );
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn concurrent_complete_same_upload_uses_distinct_attempt_ids() {
        let kubo = multipart_kubo(&["QmRoot", "QmRoot"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let directory = tempfile::tempdir().unwrap();
        let state =
            file_backed_test_state_with_bucket_and_kubo("test-bucket", kubo.uri(), &directory)
                .await;
        seed_plain_upload(&state, "upload-1").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            "upload-1",
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(3));

        let spawn_complete = |state: Arc<AppState>, barrier: Arc<tokio::sync::Barrier>| {
            tokio::spawn(async move {
                let completed =
                    complete_multipart_upload_inner(&state, complete_request("upload-1", "QmPart"))
                        .await
                        .unwrap();
                let attempt_id = completed.completion_attempt_id.clone();
                let encryption_object_id = completed.encryption_object_id.clone();
                barrier.wait().await;
                let result = finalize_completed_multipart_archive(&state, &completed).await;
                (attempt_id, encryption_object_id, result)
            })
        };
        let first = spawn_complete(state.clone(), barrier.clone());
        let second = spawn_complete(state.clone(), barrier.clone());
        barrier.wait().await;

        let first = first.await.unwrap();
        let second = second.await.unwrap();
        assert_ne!(first.0, second.0);
        assert_eq!(first.1, "encryption-object-1");
        assert_eq!(second.1, "encryption-object-1");
        assert_ne!(first.2.is_ok(), second.2.is_ok());
        let (winner_attempt_id, loser_attempt_id) = if first.2.is_ok() {
            (&first.0, &second.0)
        } else {
            (&second.0, &first.0)
        };

        let latest =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
                .await
                .unwrap();
        assert_eq!(&latest.id, winner_attempt_id);
        assert_eq!(latest.cid, "QmRoot");
        assert!(
            crate::store::entities::object::Entity::find_by_id(loser_attempt_id)
                .one(state.store.db())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            crate::store::multipart::get_upload(state.store.db(), "upload-1")
                .await
                .is_err()
        );
        assert!(
            crate::store::multipart::list_parts(state.store.db(), "upload-1")
                .await
                .unwrap()
                .is_empty()
        );
        assert_pin_add_count(&kubo, "QmRoot", 2).await;
        assert_no_pin_removes(&kubo, &["QmRoot", "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_create_persists_normalized_tags_before_any_part_publication() {
        let kubo = multipart_kubo(&[]).await;
        let state = pinning_test_state(kubo.uri(), "request", "one", "", false).await;

        let upload_id = create_tagged_upload(
            &state,
            "archive.zip",
            "team=storage&ipfs-s3%3Apin=true&space=hello+world",
        )
        .await;
        let upload = crate::store::multipart::get_upload(state.store.db(), &upload_id)
            .await
            .unwrap();

        assert_eq!(
            crate::store::pinning::tags::tags_from_json(&upload.tags_json).unwrap(),
            vec![
                crate::pinning::tags::ObjectTag::new("team", "storage"),
                crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
                crate::pinning::tags::ObjectTag::new("space", "hello world"),
            ]
        );
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pinning_create_rejects_invalid_controls_before_database_or_kubo_work() {
        let kubo = multipart_kubo(&[]).await;
        let state = pinning_test_state(kubo.uri(), "request", "one", "", false).await;
        let cases = [
            (
                "ipfs-s3%3Apin=true&ipfs-s3%3Aretain-until=2026-08-01T00%3A00%3A00Z",
                None,
                "InvalidArgument",
            ),
            (
                "ipfs-s3%3Apin=true&ipfs-s3%3Aduration=25h",
                None,
                "InvalidArgument",
            ),
            (
                "ipfs-s3%3Apin=true&ipfs-s3%3Acontent=decompressed",
                None,
                "InvalidRequest",
            ),
            (
                "ipfs-s3%3Apin=true&ipfs-s3%3Acontent=decompressed",
                Some("/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2F"),
                "InvalidArgument",
            ),
            (
                "ipfs-s3%3Aunknown=sensitive-control-value",
                None,
                "InvalidArgument",
            ),
        ];

        for (tagging, uri, expected_code) in cases {
            let mut request =
                multipart_create_request_with_tagging("test-bucket", "archive.zip", tagging);
            if let Some(uri) = uri {
                request.uri = uri.parse().unwrap();
            }
            let error = create_multipart_upload(&state, request).await.unwrap_err();
            assert_eq!(
                error.code().as_str(),
                expected_code,
                "tagging={tagging:?}, uri={uri:?}"
            );
            assert!(!error.to_string().contains("sensitive-control-value"));
        }

        let no_match = pinning_test_state(kubo.uri(), "request", "one", "allowed/", true).await;
        let error = create_multipart_upload(
            &no_match,
            multipart_create_request_with_tagging(
                "test-bucket",
                "archive.zip",
                "ipfs-s3%3Apin=true",
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidArgument");
        assert_eq!(
            crate::store::entities::multipart_upload::Entity::find()
                .count(no_match.store.db())
                .await
                .unwrap(),
            0
        );

        assert_eq!(
            crate::store::entities::multipart_upload::Entity::find()
                .count(state.store.db())
                .await
                .unwrap(),
            0
        );
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn legacy_remote_intents_reject_new_mpu_before_upload_or_io() {
        use crate::config::{OptionalPinControlMode, PinningConfig, PolicyConfig, ProviderConfig};
        use crate::pinning::config::ValidatedPinningConfig;
        use crate::store::entities::{multipart_upload, standard_mutation_lease};
        let kubo = multipart_kubo(&[]).await;
        let mut state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
        for (mode, trigger, tagging, prefix, expected_ok) in [
            (
                OptionalPinControlMode::Strict,
                "request",
                "ipfs-s3%3Apin=true",
                "",
                false,
            ),
            (OptionalPinControlMode::Strict, "always", "", "", false),
            (
                OptionalPinControlMode::Warn,
                "always",
                "ipfs-s3%3Apin=true",
                "",
                false,
            ),
            (
                OptionalPinControlMode::Warn,
                "request",
                "ipfs-s3%3Apin=false",
                "",
                true,
            ),
            (
                OptionalPinControlMode::Warn,
                "request",
                "ipfs-s3%3Apin=true",
                "allowed/",
                true,
            ),
        ] {
            let config = ValidatedPinningConfig::from_raw(
                &PinningConfig {
                    providers: vec![ProviderConfig {
                        cluster: None,
                        name: "remote".into(),
                        kind: "pinata".into(),
                        token_env: Some("PINNING_TOKEN".into()),
                        endpoint: None,
                        api: None,
                        strategy: None,
                        upload_endpoint: None,
                        enabled: true,
                        priority: 1,
                        max_bytes: 1024,
                        max_pins: 20,
                        requests_per_second: None,
                    }],
                    policies: vec![PolicyConfig {
                        bucket: "test-bucket".into(),
                        prefix: prefix.into(),
                        trigger: trigger.into(),
                        provider_mode: "one".into(),
                        providers: vec!["remote".into()],
                        default_duration: "1h".into(),
                        max_duration: "24h".into(),
                        allow_decompressed: false,
                    }],
                    ..Default::default()
                },
                |_| Some("test-secret".into()),
            )
            .unwrap();
            Arc::get_mut(&mut state).unwrap().pinning =
                crate::pinning::coordinator::PinningCoordinator::build_with_kubo_and_mode(
                    config, None, mode,
                )
                .unwrap();
            let req = if tagging.is_empty() {
                multipart_create_request("test-bucket", "object")
            } else {
                multipart_create_request_with_tagging("test-bucket", "object", tagging)
            };
            let result = create_multipart_upload(&state, req).await;
            if expected_ok {
                assert!(result.is_ok());
            } else {
                assert_eq!(result.unwrap_err().code().as_str(), "InvalidArgument");
            }
        }
        assert_eq!(
            multipart_upload::Entity::find()
                .count(state.store.db())
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            standard_mutation_lease::Entity::find()
                .count(state.store.db())
                .await
                .unwrap(),
            0
        );
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pinning_create_accepts_decompressed_control_only_with_allowed_zip_context() {
        let kubo = multipart_kubo(&[]).await;
        let state = pinning_test_state(kubo.uri(), "request", "one", "", true).await;
        let mut request = multipart_create_request_with_tagging(
            "test-bucket",
            "archive.zip",
            "ipfs-s3%3Apin=true&ipfs-s3%3Acontent=decompressed",
        );
        request.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=prefix%2F"
            .parse()
            .unwrap();

        let upload_id = create_multipart_upload(&state, request)
            .await
            .unwrap()
            .output
            .upload_id
            .unwrap();
        let upload = crate::store::multipart::get_upload(state.store.db(), &upload_id)
            .await
            .unwrap();
        assert_eq!(upload.decompress_zip_target.as_deref(), Some("prefix/"));
        assert_eq!(
            crate::store::pinning::tags::tags_from_json(&upload.tags_json).unwrap(),
            vec![
                crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
                crate::pinning::tags::ObjectTag::new("ipfs-s3:content", "decompressed"),
            ]
        );
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert!(kubo.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn upload_part_pinning_rows_remain_empty_and_abort_never_remotely_unpins() {
        let kubo = multipart_kubo(&["QmPart"]).await;
        let state = pinning_test_state(kubo.uri(), "request", "one", "", false).await;
        let upload_id =
            create_tagged_upload(&state, "archive.zip", "team=storage&ipfs-s3%3Apin=true").await;

        upload_part(&state, upload_part_request(&upload_id, b"part"))
            .await
            .unwrap();
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);

        abort_multipart_upload(&state, abort_request(&upload_id))
            .await
            .unwrap();
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert_no_pin_removes(&kubo, &["QmPart"]).await;
    }

    #[tokio::test]
    async fn multipart_unavailable_manual_provider_rejects_before_admission_or_kubo() {
        use crate::pinning::decision::DecisionEffect;
        use crate::store::entities::{import_destination, standard_mutation_lease};

        for zip in [false, true] {
            let kubo = multipart_kubo(&["QmPart", "QmRoot"]).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part"))
                .mount(&kubo)
                .await;
            let mut state = pinning_test_state(kubo.uri(), "request", "one", "", true).await;
            let mut create = multipart_create_request_with_tagging(
                "test-bucket",
                "archive.zip",
                "ipfs-s3%3Apin=true",
            );
            if zip {
                create.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=out%2F"
                    .parse()
                    .unwrap();
            }
            let upload_id = create_multipart_upload(&state, create)
                .await
                .unwrap()
                .output
                .upload_id
                .unwrap();
            let persisted = crate::store::multipart::get_upload(state.store.db(), &upload_id)
                .await
                .unwrap();
            let decision = crate::store::multipart::decision_from_upload(&persisted)
                .unwrap()
                .unwrap();
            assert_eq!(decision.effect, DecisionEffect::Accepted);
            assert_eq!(decision.origin.principal_id, "test");
            if zip {
                let capture = crate::store::pinning::publication::decode_zip_capture_json(
                    persisted.zip_intent_json.as_deref().unwrap(),
                )
                .unwrap();
                assert_eq!(capture.origin(), &decision.origin);
                assert_eq!(capture.source_decision(), &decision);
            }

            let part_etag = upload_part(&state, upload_part_request(&upload_id, b"part"))
                .await
                .unwrap()
                .output
                .e_tag
                .unwrap();
            assert_eq!(part_etag.value(), "QmPart");
            let before = kubo.received_requests().await.unwrap();
            assert_eq!(before.len(), 2, "zip={zip}");
            assert_eq!(
                import_destination::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0
            );
            if zip {
                let mut unauthenticated = complete_request(&upload_id, part_etag.value());
                unauthenticated.credentials = None;
                let denied = complete_multipart_upload_inner(&state, unauthenticated)
                    .await
                    .unwrap_err();
                assert_eq!(denied.code().as_str(), "AccessDenied");
                assert_eq!(
                    denied.message(),
                    Some("authenticated principal is required")
                );
                assert_eq!(
                    standard_mutation_lease::Entity::find()
                        .count(state.store.db())
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(
                    import_destination::Entity::find()
                        .count(state.store.db())
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(kubo.received_requests().await.unwrap().len(), before.len());
            }

            let mut current = state.pinning.effective_config().clone();
            for provider in &mut current.providers {
                provider.identity.retired = true;
            }
            Arc::get_mut(&mut state).unwrap().pinning =
                crate::pinning::coordinator::PinningCoordinator::build(current).unwrap();

            let mut complete = complete_request(&upload_id, part_etag.value());
            if zip {
                complete.credentials =
                    multipart_create_request("test-bucket", "archive.zip").credentials;
                assert_eq!(
                    crate::s3::ops::object::principal_id(&state, &complete).unwrap(),
                    decision.origin.principal_id
                );
            }
            let result = complete_multipart_upload_inner(&state, complete).await;
            let error = result.unwrap_err();
            assert_eq!(error.code().as_str(), "InvalidArgument", "zip={zip}");
            assert_eq!(
                kubo.received_requests().await.unwrap().len(),
                before.len(),
                "zip={zip}"
            );
            assert_eq!(
                import_destination::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0,
                "zip={zip}"
            );
            assert_eq!(
                standard_mutation_lease::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0,
                "zip={zip}"
            );
            assert!(
                crate::store::multipart::get_part(state.store.db(), &upload_id, 1)
                    .await
                    .is_ok()
            );
            assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        }
    }

    #[tokio::test]
    async fn missing_durable_provider_identity_rejects_complete_before_kubo_or_admission() {
        use crate::{
            config::Config,
            pinning::{config::ValidatedPinningConfig, coordinator::PinningCoordinator},
            store::entities::{import_destination, standard_mutation_lease},
        };

        for zip in [false, true] {
            let kubo = multipart_kubo(&["QmUnexpectedRoot"]).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part"))
                .mount(&kubo)
                .await;
            let mut state = test_state_with_bucket_and_kubo("test-bucket", kubo.uri()).await;
            let config: Config = toml::from_str(
                r#"
                [pinning_identity]
                primary_storage_domain = 'local'
                [[pinning_identity.providers]]
                config_name = 'remote'
                provider_id = 'mpu-account'
                display_name = 'Remote'
                backend = 'filebase'
                scope = 'mpu-scope'
                storage_domain = 'remote'
                credential_revision = 1
                endpoint_revision = 1
                secret_ref = 'env:MPU_ROUTE_TOKEN'
                api_profile = 'filebase-psa'
                strategy = 'cid'
                [[pinning.providers]]
                name = 'remote'
                kind = 'filebase'
                token_env = 'MPU_ROUTE_TOKEN'
                priority = 1
                max_bytes = 1000
                max_pins = 100
                [[pinning.policies]]
                bucket = 'test-bucket'
                trigger = 'request'
                provider_mode = 'one'
                providers = ['remote']
                default_duration = '1h'
                max_duration = '24h'
            "#,
            )
            .unwrap();
            let pinning = PinningCoordinator::build(
                ValidatedPinningConfig::from_config(&config, |_| Some("test-token".into()))
                    .unwrap(),
            )
            .unwrap();
            Arc::get_mut(&mut state).unwrap().pinning = pinning;
            let mut create = multipart_create_request_with_tagging(
                "test-bucket",
                "archive.zip",
                "ipfs-s3%3Apin=true",
            );
            if zip {
                create.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=out%2F"
                    .parse()
                    .unwrap();
            }
            let upload_id = create_multipart_upload(&state, create)
                .await
                .unwrap()
                .output
                .upload_id
                .unwrap();
            let upload = crate::store::multipart::get_upload(state.store.db(), &upload_id)
                .await
                .unwrap();
            let decision = crate::store::multipart::decision_from_upload(&upload)
                .unwrap()
                .unwrap();
            assert_eq!(decision.origin.principal_id, "test");
            if zip {
                let capture = crate::store::pinning::publication::decode_zip_capture_json(
                    upload.zip_intent_json.as_deref().unwrap(),
                )
                .unwrap();
                assert_eq!(capture.origin(), &decision.origin);
                assert_eq!(capture.source_decision(), &decision);
            }
            decision.validate_snapshot().unwrap();
            crate::store::multipart::upsert_part(
                state.store.db(),
                &upload_id,
                1,
                "QmPart",
                4,
                "QmPart",
            )
            .await
            .unwrap();
            if zip {
                let mut unauthenticated = complete_request(&upload_id, "QmPart");
                unauthenticated.credentials = None;
                let denied = complete_multipart_upload_inner(&state, unauthenticated)
                    .await
                    .unwrap_err();
                assert_eq!(denied.code().as_str(), "AccessDenied");
                assert_eq!(
                    denied.message(),
                    Some("authenticated principal is required")
                );
                assert_eq!(
                    standard_mutation_lease::Entity::find()
                        .count(state.store.db())
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(
                    import_destination::Entity::find()
                        .count(state.store.db())
                        .await
                        .unwrap(),
                    0
                );
                assert!(kubo.received_requests().await.unwrap().is_empty());
            }
            let mut current = state.pinning.effective_config().clone();
            current.providers[0].identity.provider_id = "legacy:remote".into();
            Arc::get_mut(&mut state).unwrap().pinning = PinningCoordinator::build(current).unwrap();

            let mut complete = complete_request(&upload_id, "QmPart");
            if zip {
                complete.credentials =
                    multipart_create_request("test-bucket", "archive.zip").credentials;
                assert_eq!(
                    crate::s3::ops::object::principal_id(&state, &complete).unwrap(),
                    decision.origin.principal_id
                );
            }
            let result = complete_multipart_upload_inner(&state, complete).await;
            let error = result.unwrap_err();
            assert_eq!(error.code().as_str(), "InvalidArgument", "zip={zip}");
            assert!(
                kubo.received_requests().await.unwrap().is_empty(),
                "zip={zip}"
            );
            assert_eq!(
                standard_mutation_lease::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                import_destination::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0
            );
            assert!(
                crate::store::multipart::get_part(state.store.db(), &upload_id, 1)
                    .await
                    .is_ok()
            );
            assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        }
    }

    async fn r25_created_zip_mpu(
        state: &Arc<AppState>,
        tagging: &str,
    ) -> crate::store::entities::multipart_upload::Model {
        let mut create =
            multipart_create_request_with_tagging("test-bucket", "archive.zip", tagging);
        create.uri = "/test-bucket/archive.zip?uploads=&decompress-zip=out%2F"
            .parse()
            .unwrap();
        let id = create_multipart_upload(state, create)
            .await
            .unwrap()
            .output
            .upload_id
            .unwrap();
        crate::store::multipart::upsert_part(state.store.db(), &id, 1, "QmPart", 4, "QmPart")
            .await
            .unwrap();
        crate::store::multipart::get_upload(state.store.db(), &id)
            .await
            .unwrap()
    }

    fn r25_authenticated_complete(id: &str) -> S3Request<CompleteMultipartUploadInput> {
        let mut request = complete_request(id, "QmPart");
        request.credentials = multipart_create_request("test-bucket", "archive.zip").credentials;
        request
    }

    #[tokio::test]
    async fn zip_mpu_skips_unavailable_automatic_pinning() {
        use crate::pinning::coordinator::PinningCoordinator;

        for retired in [false, true] {
            let kubo = multipart_kubo(&["QmUnexpectedRoot"]).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part"))
                .mount(&kubo)
                .await;
            let mut state = pinning_test_state(kubo.uri(), "always", "one", "", true).await;
            let zip = crate::config::DecompressZipConfig {
                auto_pin_outputs: Some(true),
                ..Default::default()
            };
            Arc::get_mut(&mut state).unwrap().pinning =
                PinningCoordinator::build_with_decompress_config(
                    state.pinning.effective_config().clone(),
                    None,
                    state.pinning.control_mode(),
                    &zip,
                )
                .unwrap();
            let upload = r25_created_zip_mpu(&state, "").await;
            let batch = crate::store::zip::read(state.store.db(), &upload.upload_id)
                .await
                .unwrap()
                .unwrap();
            let parts = crate::store::multipart::list_parts(state.store.db(), &upload.upload_id)
                .await
                .unwrap();
            let capture = crate::store::pinning::publication::decode_zip_capture_json(
                upload.zip_intent_json.as_deref().unwrap(),
            )
            .unwrap();
            assert!(capture.source_decision().effective_intents.is_empty());
            assert!(capture.controls().targets.extracted);
            let mut current = state.pinning.effective_config().clone();
            for provider in &mut current.providers {
                if retired {
                    provider.identity.retired = true;
                } else {
                    provider.limits.enabled = false;
                }
            }
            Arc::get_mut(&mut state).unwrap().pinning =
                PinningCoordinator::build_with_decompress_config(
                    current,
                    None,
                    state.pinning.control_mode(),
                    &zip,
                )
                .unwrap();
            let completed = complete_multipart_upload_inner(
                &state,
                r25_authenticated_complete(&upload.upload_id),
            )
            .await
            .unwrap();
            assert_eq!(completed.zip_intent.as_ref(), Some(&capture));
            assert!(completed.publication_policy.leases.is_empty());
            assert_eq!(pinning_row_counts(&state).await, [0; 2]);
            assert_eq!(
                crate::store::multipart::get_upload(state.store.db(), &upload.upload_id)
                    .await
                    .unwrap(),
                upload
            );
            assert_eq!(
                crate::store::multipart::list_parts(state.store.db(), &upload.upload_id)
                    .await
                    .unwrap(),
                parts
            );
            assert_eq!(
                crate::store::zip::read(state.store.db(), &upload.upload_id)
                    .await
                    .unwrap()
                    .unwrap(),
                batch
            );
        }
    }

    #[tokio::test]
    async fn r25_zip_mpu_policy_ttl_and_unused_provider_drift_keeps_capture() {
        use crate::pinning::{
            config::LeaseDuration, coordinator::PinningCoordinator, identity::ProviderIdentity,
        };

        let kubo = multipart_kubo(&["QmRoot"]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part"))
            .mount(&kubo)
            .await;
        let mut state = pinning_test_state(kubo.uri(), "request", "one", "", true).await;
        let upload = r25_created_zip_mpu(&state, "ipfs-s3%3Apin=true").await;
        let capture = crate::store::pinning::publication::decode_zip_capture_json(
            upload.zip_intent_json.as_deref().unwrap(),
        )
        .unwrap();
        let batch = crate::store::zip::read(state.store.db(), &upload.upload_id)
            .await
            .unwrap()
            .unwrap();
        let parts = crate::store::multipart::list_parts(state.store.db(), &upload.upload_id)
            .await
            .unwrap();
        let mut current = state.pinning.effective_config().clone();
        current.policies[0].identity.push_str("-current-only");
        current.policies[0].default_duration = LeaseDuration::parse("2h").unwrap();
        current.policies[0].max_duration = LeaseDuration::parse("12h").unwrap();
        let mut unused = current.providers[0].clone();
        unused.name = "unused".into();
        unused.identity = ProviderIdentity::legacy("unused", "noop", None, "noop", "cid");
        unused.identity.endpoint_revision += 1;
        unused.identity.credential_revision += 1;
        current.providers.push(unused);
        let zip: crate::config::DecompressZipConfig = toml::from_str(
            "auto_pin_outputs=false\n[[pin_output_rules]]\nname='current-only-deny'\nbucket='test-bucket'\nprefix='out/'\neffect='deny'\npriority=1\n",
        ).unwrap();
        Arc::get_mut(&mut state).unwrap().pinning =
            PinningCoordinator::build_with_decompress_config(
                current,
                None,
                state.pinning.control_mode(),
                &zip,
            )
            .unwrap();
        let completed =
            complete_multipart_upload_inner(&state, r25_authenticated_complete(&upload.upload_id))
                .await
                .unwrap();
        assert_eq!(completed.zip_intent.as_ref(), Some(&capture));
        assert_eq!(
            completed.pin_decision.as_ref(),
            Some(capture.source_decision())
        );
        assert_eq!(
            completed.publication_policy.leases[0].duration.as_seconds(),
            7200
        );
        assert_eq!(completed.root_cid, "QmRoot");
        assert_eq!(
            crate::store::multipart::get_upload(state.store.db(), &upload.upload_id)
                .await
                .unwrap(),
            upload
        );
        assert_eq!(
            crate::store::multipart::list_parts(state.store.db(), &upload.upload_id)
                .await
                .unwrap(),
            parts
        );
        assert_eq!(
            crate::store::zip::read(state.store.db(), &upload.upload_id)
                .await
                .unwrap()
                .unwrap()
                .captured_options,
            batch.captured_options
        );
        assert_eq!(pinning_row_counts(&state).await, [0; 2]);
        assert!(
            crate::store::entities::object::Entity::find()
                .all(state.store.db())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn legacy_zip_mpu_without_remote_duties_ignores_current_source_automatic_policy() {
        use crate::pinning::{
            config::{PolicyTrigger, ValidatedPinningConfig},
            coordinator::PinningCoordinator,
        };

        for (trigger, prefix, available) in [
            ("request", "", true),
            ("always", "elsewhere/", true),
            ("always", "", false),
        ] {
            let kubo = multipart_kubo(&["QmRoot"]).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part"))
                .mount(&kubo)
                .await;
            let mut state = pinning_test_state(kubo.uri(), trigger, "one", prefix, true).await;
            let mut zip = state.pinning.decompress_zip_config().clone();
            zip.auto_pin_outputs = Some(true);
            let mut original = state.pinning.effective_config().clone();
            for provider in &mut original.providers {
                provider.limits.enabled = available;
            }
            Arc::get_mut(&mut state).unwrap().pinning =
                PinningCoordinator::build_with_decompress_config(
                    original,
                    None,
                    state.pinning.control_mode(),
                    &zip,
                )
                .unwrap();
            let upload = r25_created_zip_mpu(&state, "").await;
            let capture = crate::store::pinning::publication::decode_zip_capture_json(
                upload.zip_intent_json.as_deref().unwrap(),
            )
            .unwrap();
            assert!(capture.source_decision().effective_intents.is_empty());
            assert!(!capture.controls().targets.extracted);
            let mut current = state.pinning.effective_config().clone();
            let mut legacy: crate::config::PinningConfig = toml::from_str(
                "[[providers]]\nname='remote'\nkind='pinata'\ntoken_env='REMOTE_TOKEN'\npriority=1\nmax_bytes=10000\nmax_pins=100\n",
            ).unwrap();
            legacy.providers[0].endpoint = Some(kubo.uri());
            let legacy =
                ValidatedPinningConfig::from_raw(&legacy, |_| Some("test-token".into())).unwrap();
            current.providers = legacy.providers;
            current.provider_limits = legacy.provider_limits;
            current.policies[0].providers = vec!["remote".into()];
            current.policies[0].trigger = PolicyTrigger::Always;
            current.policies[0].prefix.clear();
            let zip: crate::config::DecompressZipConfig = toml::from_str(
                "auto_pin_outputs=true\n[[pin_output_rules]]\nname='new-current-deny'\nbucket='test-bucket'\nprefix='out/'\neffect='deny'\npriority=1\n",
            ).unwrap();
            Arc::get_mut(&mut state).unwrap().pinning =
                PinningCoordinator::build_with_decompress_config(
                    current,
                    None,
                    state.pinning.control_mode(),
                    &zip,
                )
                .unwrap();
            let completed = complete_multipart_upload_inner(
                &state,
                r25_authenticated_complete(&upload.upload_id),
            )
            .await
            .unwrap();
            assert_eq!(completed.zip_intent.as_ref(), Some(&capture));
            assert!(completed.publication_policy.leases.is_empty());
            assert_eq!(pinning_row_counts(&state).await, [0; 2]);
            assert_eq!(
                crate::store::multipart::get_upload(state.store.db(), &upload.upload_id)
                    .await
                    .unwrap()
                    .zip_intent_json,
                upload.zip_intent_json
            );
            assert_eq!(
                crate::store::multipart::get_part(state.store.db(), &upload.upload_id, 1)
                    .await
                    .unwrap()
                    .cid,
                "QmPart"
            );
        }
    }

    #[tokio::test]
    async fn pinning_complete_atomically_publishes_all_mode_from_commit_time() {
        use crate::store::database_clock::database_now;

        let kubo = multipart_kubo(&[PIN_ROOT_CID]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let state = pinning_test_state(kubo.uri(), "request", "all", "", false).await;
        let upload_id = create_tagged_upload(
            &state,
            "archive.zip",
            "team=storage&ipfs-s3%3Apin=true&ipfs-s3%3Aduration=1h",
        )
        .await;
        let upload_created_at = crate::store::multipart::get_upload(state.store.db(), &upload_id)
            .await
            .unwrap()
            .created_at;
        crate::store::multipart::upsert_part(
            state.store.db(),
            &upload_id,
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let before = database_now(state.store.db()).await.unwrap();
        complete_multipart_upload(&state, complete_request(&upload_id, "QmPart"))
            .await
            .unwrap();
        let after = database_now(state.store.db()).await.unwrap();

        let object =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
                .await
                .unwrap();
        uuid::Uuid::parse_str(&object.id).unwrap();
        assert!(object.multipart);
        assert_eq!(object.cid, PIN_ROOT_CID);
        assert_eq!(
            crate::store::pinning::tags::list_object_tags(state.store.db(), &object.id)
                .await
                .unwrap(),
            vec![
                crate::pinning::tags::ObjectTag::new("ipfs-s3:duration", "1h"),
                crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true"),
                crate::pinning::tags::ObjectTag::new("team", "storage"),
            ]
        );
        let pins = file_pins(&state, &object.id).await;
        assert_eq!(pins.len(), 2);
        for (pin, provider) in pins.iter().zip(["alpha", "beta"]) {
            assert_eq!(pin.provider, provider);
            assert_eq!(pin.cid, PIN_ROOT_CID);
            assert_eq!(pin.source, "manual");
            assert_eq!(pin.logical_size, 9);
            assert_eq!(pin.action.as_deref(), Some("submit"));
            let expires = chrono::DateTime::from_timestamp_micros(pin.expires_at).unwrap();
            let requested_at = expires - chrono::TimeDelta::hours(1);
            assert!(requested_at > upload_created_at);
            assert!((before..=after).contains(&requested_at));
        }
        assert!(
            crate::store::multipart::get_upload(state.store.db(), &upload_id)
                .await
                .is_err()
        );
        assert!(
            crate::store::multipart::list_parts(state.store.db(), &upload_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert_pin_add_count(&kubo, PIN_ROOT_CID, 1).await;
        assert_no_pin_removes(&kubo, &[PIN_ROOT_CID, "QmPart"]).await;
    }

    #[tokio::test]
    async fn pinning_complete_ref_or_resource_failure_rolls_back_every_database_change() {
        for failure in ["pin_refs", "pin_resources"] {
            let trigger = format!(
                "CREATE TRIGGER fail_complete_publication BEFORE INSERT ON {failure} BEGIN SELECT RAISE(FAIL, 'forced pin write failure'); END;"
            );
            let kubo = multipart_kubo(&[PIN_ROOT_CID]).await;
            Mock::given(method("POST"))
                .and(path("/api/v0/cat"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
                .mount(&kubo)
                .await;
            let state = pinning_test_state(kubo.uri(), "request", "one", "", false).await;
            crate::store::object::upsert(
                state.store.db(),
                "old-object",
                "test-bucket",
                "archive.zip",
                "QmOld",
                3,
                Some("text/plain"),
                "QmOld",
                None,
                false,
                None,
                None,
                false,
            )
            .await
            .unwrap();
            let upload_id =
                create_tagged_upload(&state, "archive.zip", "team=storage&ipfs-s3%3Apin=true")
                    .await;
            crate::store::multipart::upsert_part(
                state.store.db(),
                &upload_id,
                1,
                "QmPart",
                9,
                "QmPart",
            )
            .await
            .unwrap();
            state.store.db().execute_unprepared(&trigger).await.unwrap();

            let error = complete_multipart_upload(&state, complete_request(&upload_id, "QmPart"))
                .await
                .unwrap_err();

            assert_eq!(error.code().as_str(), "InternalError", "{failure}");
            assert_eq!(
                crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip",)
                    .await
                    .unwrap()
                    .id,
                "old-object",
                "{failure}"
            );
            assert!(
                crate::store::multipart::get_upload(state.store.db(), &upload_id)
                    .await
                    .is_ok(),
                "{failure}"
            );
            assert_eq!(
                crate::store::multipart::list_parts(state.store.db(), &upload_id)
                    .await
                    .unwrap()
                    .len(),
                1,
                "{failure}"
            );
            assert_eq!(pinning_row_counts(&state).await, [0; 2], "{failure}");
            assert_eq!(
                crate::store::entities::object::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                1,
                "{failure}"
            );
            assert_eq!(
                crate::store::entities::object_tag::Entity::find()
                    .count(state.store.db())
                    .await
                    .unwrap(),
                0,
                "{failure}"
            );
            assert_no_pin_removes(&kubo, &[PIN_ROOT_CID, "QmPart"]).await;
        }
    }

    #[tokio::test]
    async fn pinning_complete_overwrite_releases_previous_file_refs() {
        use crate::pinning::policy::PublicationContext;
        use crate::store::pinning::publication::{
            PinTargetSpec, PublicationObject, PublicationRequest,
        };

        let kubo = multipart_kubo(&[PIN_ROOT_CID]).await;
        Mock::given(method("POST"))
            .and(path("/api/v0/cat"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"part data"))
            .mount(&kubo)
            .await;
        let state = pinning_test_state(kubo.uri(), "request", "one", "", false).await;
        let old_tags = vec![crate::pinning::tags::ObjectTag::new("ipfs-s3:pin", "true")];
        let old_policy = state
            .pinning
            .policy()
            .evaluate_publication(PublicationContext {
                bucket: "test-bucket",
                key: "archive.zip",
                tags: &old_tags,
                is_decompress_zip: false,
            })
            .unwrap();
        crate::store::pinning::publication::publish_object(
            state.store.db(),
            PublicationRequest {
                object: PublicationObject::from_put(
                    "old-object".to_owned(),
                    "test-bucket",
                    "archive.zip",
                    PREVIOUS_PIN_CID.to_owned(),
                    3,
                    Some("text/plain".to_owned()),
                    None,
                    false,
                    None,
                    None,
                    chrono::Utc::now(),
                ),
                tags: old_policy.tags.clone(),
                policy: old_policy,
                object_target: PinTargetSpec {
                    cid: PREVIOUS_PIN_CID.to_owned(),
                    logical_size: 3,
                },
            },
            state.pinning.provider_limits(),
        )
        .await
        .unwrap();
        assert_eq!(file_pins(&state, "old-object").await.len(), 1);
        let upload_id =
            create_tagged_upload(&state, "archive.zip", "ipfs-s3%3Apin=true&team=new").await;
        crate::store::multipart::upsert_part(
            state.store.db(),
            &upload_id,
            1,
            "QmPart",
            9,
            "QmPart",
        )
        .await
        .unwrap();

        complete_multipart_upload(&state, complete_request(&upload_id, "QmPart"))
            .await
            .unwrap();

        assert!(file_pins(&state, "old-object").await.is_empty());
        let latest =
            crate::store::object::get_latest(state.store.db(), "test-bucket", "archive.zip")
                .await
                .unwrap();
        let pins = file_pins(&state, &latest.id).await;
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].cid, PIN_ROOT_CID);
        assert_eq!(pinning_row_counts(&state).await, [1, 1]);
        assert_no_pin_removes(&kubo, &[PREVIOUS_PIN_CID, PIN_ROOT_CID, "QmPart"]).await;
    }
}
