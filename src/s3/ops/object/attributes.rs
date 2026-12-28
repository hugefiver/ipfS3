use super::*;

fn object_parts(
    obj: &object::Model,
    input: &GetObjectAttributesInput,
) -> S3Result<Option<GetObjectAttributesParts>> {
    let marker = input.part_number_marker.unwrap_or(0);
    let max = input.max_parts.unwrap_or(1000).min(1000);
    if marker < 0 || max < 1 {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "Invalid part marker or page size"
        ));
    }
    let mut parts = Vec::new();
    let mut truncated = false;
    let count = crate::store::multipart::layout::visit(
        obj.metadata.as_ref(),
        obj.size as u64,
        |number, start, end| {
            if number <= marker {
                return;
            }
            if parts.len() == max as usize {
                truncated = true;
            } else {
                parts.push(ObjectPart {
                    part_number: Some(number),
                    size: Some((end - start) as i64),
                    ..Default::default()
                });
            }
        },
    )?;
    Ok(count.map(|count| GetObjectAttributesParts {
        is_truncated: Some(truncated),
        max_parts: Some(max),
        part_number_marker: Some(marker),
        next_part_number_marker: parts
            .last()
            .filter(|_| truncated)
            .and_then(|p| p.part_number),
        parts: Some(parts),
        total_parts_count: Some(count),
    }))
}

pub(crate) async fn get_object_attributes(
    state: &Arc<AppState>,
    req: S3Request<GetObjectAttributesInput>,
) -> S3Result<S3Response<GetObjectAttributesOutput>> {
    let input = &req.input;
    let selected = select_s3_object(
        state,
        &get_object_scope(
            state,
            &req,
            &input.bucket,
            input.expected_bucket_owner.as_deref(),
        )
        .await?,
        Action::GetObject,
        &input.bucket,
        &input.key,
        input.version_id.as_deref(),
        false,
    )
    .await?;
    let obj = selected.object;
    let sse_c = obj.encrypted && obj.key_wrap.is_none();
    if sse_c {
        authenticate_sse_c_object(
            state,
            &obj,
            &selected.read_client,
            extract_sse_c_headers(&req.headers)?,
        )
        .await?;
    }
    let mut output = GetObjectAttributesOutput {
        version_id: selected.public_version_id,
        last_modified: Some(Timestamp::from(SystemTime::from(obj.created_at))),
        ..Default::default()
    };
    // s3s preserves each header line; clients also send comma-separated lists.
    for attribute in input
        .object_attributes
        .iter()
        .flat_map(|a| a.as_str().split(','))
    {
        match attribute.trim() {
            ObjectAttributes::ETAG => output.e_tag = Some(ETag::Strong(obj.etag.clone())),
            ObjectAttributes::OBJECT_SIZE => output.object_size = Some(obj.size),
            ObjectAttributes::STORAGE_CLASS => {
                output.storage_class = Some(StorageClass::from_static(
                    selected.residency.storage_class.as_db_str(),
                ));
            }
            ObjectAttributes::OBJECT_PARTS => output.object_parts = object_parts(&obj, input)?,
            ObjectAttributes::CHECKSUM => {}
            _ => return Err(s3s::s3_error!(InvalidArgument, "Unknown object attribute")),
        }
    }
    let mut response = S3Response::new(output);
    if sse_c {
        response.headers.insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
    }
    Ok(response)
}
