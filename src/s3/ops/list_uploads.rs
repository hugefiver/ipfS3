use std::time::SystemTime;

use s3s::{S3Request, S3Response, S3Result, dto::*, s3_error};

use super::object::{
    common_prefix_for_key, project_listing_field, project_optional_listing_field,
    url_encoding_requested,
};
use crate::{
    access,
    error::AppError,
    iam::{Action, Resource},
    state::AppState,
    store::multipart::listing::{self, Cursor},
};

pub async fn list_multipart_uploads(
    state: &AppState,
    req: S3Request<ListMultipartUploadsInput>,
) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
    let txn = super::storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, bucket) =
        access::existing_bucket_scope(state, &txn, &req, &req.input.bucket).await?;
    let input = req.input;
    let prefix = input.prefix.unwrap_or_default();
    access::authorize_scope(
        &scope,
        Action::ListMultipartUploads,
        Resource::Prefix(&prefix),
    )?;
    if input.expected_bucket_owner.is_some() && input.expected_bucket_owner != bucket.owner {
        return Err(s3_error!(AccessDenied));
    }
    let encode = url_encoding_requested(input.encoding_type.as_ref());
    let max = input.max_uploads.unwrap_or(1000);
    if !(1..=1000).contains(&max) || (input.encoding_type.is_some() && !encode) {
        return Err(s3_error!(InvalidArgument));
    }
    let group = |key: &str| common_prefix_for_key(key, &prefix, input.delimiter.as_deref());
    let mut cursor = match (&input.key_marker, &input.upload_id_marker) {
        (None, _) => None,
        (Some(key), id) => {
            let marker = match id {
                Some(id) => {
                    Cursor::Upload(listing::marker(&txn, &bucket.name, &prefix, key, id).await?)
                }
                None => Cursor::Key(key.clone()),
            };
            Some(group(key).map(Cursor::Group).unwrap_or(marker))
        }
    };

    let mut uploads = Vec::new();
    let mut prefixes = Vec::new();
    let mut truncated = false;
    let limit = max as usize + 1;
    'scan: loop {
        let rows = listing::scan(&txn, &bucket.name, &prefix, cursor.as_ref(), limit).await?;
        let exhausted = rows.len() < limit;
        for row in rows {
            let common = group(&row.key);
            if matches!(&cursor, Some(Cursor::Group(last)) if Some(last) == common.as_ref()) {
                continue;
            }
            if uploads.len() + prefixes.len() == max as usize {
                truncated = true;
                break 'scan;
            }
            cursor = Some(if let Some(value) = common {
                prefixes.push(CommonPrefix {
                    prefix: Some(project_listing_field(&value, encode)),
                });
                Cursor::Group(value)
            } else {
                uploads.push(MultipartUpload {
                    key: Some(project_listing_field(&row.key, encode)),
                    upload_id: Some(row.upload_id.clone()),
                    initiated: Some(Timestamp::from(SystemTime::from(row.created_at))),
                    owner: bucket.owner.clone().map(|id| Owner {
                        id: Some(id),
                        display_name: None,
                    }),
                    storage_class: Some(StorageClass::from_static(StorageClass::STANDARD)),
                    ..Default::default()
                });
                Cursor::Upload(row)
            });
        }
        if exhausted {
            break;
        }
    }
    txn.commit().await.map_err(AppError::from)?;
    let (next_key, next_id) = match cursor.filter(|_| truncated) {
        Some(Cursor::Upload(row)) => (Some(row.key), Some(row.upload_id)),
        Some(Cursor::Group(value)) => (Some(value), None),
        _ => (None, None),
    };
    Ok(S3Response::new(ListMultipartUploadsOutput {
        bucket: Some(bucket.name),
        prefix: Some(project_listing_field(&prefix, encode)),
        delimiter: project_optional_listing_field(input.delimiter, encode),
        encoding_type: input.encoding_type,
        key_marker: project_optional_listing_field(input.key_marker, encode),
        upload_id_marker: input.upload_id_marker,
        max_uploads: Some(max),
        is_truncated: Some(truncated),
        next_key_marker: project_optional_listing_field(next_key, encode),
        next_upload_id_marker: next_id,
        uploads: (!uploads.is_empty()).then_some(uploads),
        common_prefixes: (!prefixes.is_empty()).then_some(prefixes),
        ..Default::default()
    }))
}
