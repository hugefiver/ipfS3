use super::*;
use crate::s3::ops::multipart;

fn copy_range(value: &str, size: i64) -> S3Result<Range> {
    let Ok(
        range @ Range::Int {
            last: Some(last), ..
        },
    ) = Range::parse(value)
    else {
        return Err(s3s::s3_error!(InvalidArgument, "expected bytes=first-last"));
    };
    // GET clips the end to EOF; a copy must produce the entire requested span.
    if last >= size as u64 {
        return Err(s3s::s3_error!(
            InvalidRange,
            "copy range exceeds source size"
        ));
    }
    Ok(range)
}

pub(crate) async fn upload_part_copy(
    state: &Arc<AppState>,
    req: S3Request<UploadPartCopyInput>,
) -> S3Result<S3Response<UploadPartCopyOutput>> {
    let input = &req.input;
    let CopySource::Bucket {
        bucket,
        key,
        version_id,
    } = &input.copy_source
    else {
        return Err(s3s::s3_error!(InvalidArgument, "unsupported copy source"));
    };
    let db = state.store.db();
    if let Some(expected) = input.expected_bucket_owner.as_deref()
        && crate::store::bucket::get(db, &input.bucket)
            .await?
            .owner
            .as_deref()
            != Some(expected)
    {
        return Err(s3s::s3_error!(AccessDenied));
    }
    let prepared = multipart::prepare_part(
        state,
        &req,
        &input.bucket,
        &input.key,
        &input.upload_id,
        input.part_number,
    )
    .await?;
    if prepared.enc_mode != EncryptionMode::SseC
        && determine_encryption_mode(&req.headers)? == EncryptionMode::SseC
    {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "destination upload does not use SSE-C"
        ));
    }

    let scope = if let Some(expected) = input.expected_source_bucket_owner.as_deref() {
        let (scope, model) = access::existing_bucket_scope(state, db, &req, bucket).await?;
        if model.owner.as_deref() != Some(expected) {
            return Err(s3s::s3_error!(AccessDenied));
        }
        scope
    } else {
        access::request_bucket_scope(state, &req, bucket).await?
    };
    let selected = select_s3_object(
        state,
        &scope,
        Action::GetObject,
        bucket,
        key,
        version_id.as_deref(),
        false,
    )
    .await?;
    let obj = &selected.object;
    let source_key = match (
        obj.encrypted && obj.key_wrap.is_none(),
        // Unlike CopyObject, a copied part can use a different destination key.
        parse_sse_c_header_set(&req.headers, COPY_SOURCE_SSE_C_HEADERS, &[], false)?,
    ) {
        (true, Some(headers)) => Some(
            authenticate_sse_c_object(state, obj, &selected.read_client, headers)
                .await?
                .key,
        ),
        (false, None) => None,
        _ => {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "copy-source SSE-C headers do not match source encryption"
            ));
        }
    };
    check_preconditions(
        obj,
        input.copy_source_if_match.as_ref(),
        input.copy_source_if_none_match.as_ref(),
        input.copy_source_if_modified_since.as_ref(),
        input.copy_source_if_unmodified_since.as_ref(),
        false,
    )?;
    let range = input
        .copy_source_range
        .as_deref()
        .map(|value| copy_range(value, obj.size))
        .transpose()?;
    let selection = resolve_read_selection(obj, range.as_ref(), None)?;
    let result = if range.is_none()
        && !obj.encrypted
        && prepared.enc_mode == EncryptionMode::None
        && selected.residency.primary.tier == crate::residency::KuboTier::Hot
    {
        multipart::reuse_part(state, prepared, &obj.cid, obj.size).await?
    } else {
        let body = read_object_body(
            state,
            obj,
            &selected.read_client,
            source_key,
            &selection,
            range.is_some(),
            None,
        )
        .await?;
        multipart::write_part(state, prepared, body, Some(selection.end - selection.start)).await?
    };
    Ok(S3Response::new(UploadPartCopyOutput {
        copy_part_result: Some(CopyPartResult {
            e_tag: result.output.e_tag,
            last_modified: Some(Timestamp::from(SystemTime::now())),
            ..Default::default()
        }),
        copy_source_version_id: selected.public_version_id,
        server_side_encryption: result.output.server_side_encryption,
        sse_customer_algorithm: req.input.sse_customer_algorithm,
        sse_customer_key_md5: req.input.sse_customer_key_md5,
        ..Default::default()
    }))
}
