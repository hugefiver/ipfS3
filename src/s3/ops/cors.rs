use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use s3s::{S3Request, S3Response, S3Result, dto::*};
use subtle::ConstantTimeEq;

use crate::{
    cors::{
        CorsPutBodyMetadata, Crc64NvmeHeader, MAX_CORS_CONFIGURATION_BYTES,
        SdkChecksumAlgorithmHeader,
    },
    error::{AppError, AppResult},
    state::AppState,
    store::entities::bucket,
};

pub async fn get_bucket_cors(
    state: &Arc<AppState>,
    req: S3Request<GetBucketCorsInput>,
) -> S3Result<S3Response<GetBucketCorsOutput>> {
    let input = req.input;
    let json = crate::store::cors_config::get_optional_configuration_for_owner(
        state.store.db(),
        &input.bucket,
        input.expected_bucket_owner.as_deref(),
    )
    .await?
    .ok_or(AppError::NoSuchCorsConfiguration)?;
    let configuration = crate::cors::config::from_canonical_json(&json)?;
    let configuration = crate::cors::config::to_s3_configuration(&configuration);

    Ok(S3Response::new(GetBucketCorsOutput {
        cors_rules: Some(configuration.cors_rules),
    }))
}

pub async fn put_bucket_cors(
    state: &Arc<AppState>,
    req: S3Request<PutBucketCorsInput>,
) -> S3Result<S3Response<PutBucketCorsOutput>> {
    let input = req.input;
    // Preserve the existing S3 validation order; the store repeats this check under its lock.
    load_bucket_and_verify_owner(
        state.store.db(),
        &input.bucket,
        input.expected_bucket_owner.as_deref(),
    )
    .await?;
    let metadata = req
        .extensions
        .get::<CorsPutBodyMetadata>()
        .copied()
        .ok_or(AppError::InvalidCorsConfiguration)?;
    if metadata.len > MAX_CORS_CONFIGURATION_BYTES {
        return Err(AppError::InvalidCorsConfiguration.into());
    }
    if matches!(
        metadata.sdk_checksum_algorithm,
        SdkChecksumAlgorithmHeader::Invalid
    ) {
        return Err(AppError::InvalidCorsConfiguration.into());
    }

    if input.content_md5.is_none() && input.checksum_algorithm.is_none() {
        return Err(AppError::InvalidCorsConfiguration.into());
    }
    if input.checksum_algorithm.is_none()
        && !matches!(metadata.supplied_crc64nvme, Crc64NvmeHeader::Absent)
    {
        return Err(AppError::InvalidCorsConfiguration.into());
    }

    if let Some(algorithm) = input.checksum_algorithm.as_ref() {
        if algorithm != &ChecksumAlgorithm::from_static("CRC64NVME") {
            return Err(AppError::InvalidCorsConfiguration.into());
        }
        match metadata.supplied_crc64nvme {
            Crc64NvmeHeader::Absent => return Err(AppError::InvalidCorsConfiguration.into()),
            Crc64NvmeHeader::Invalid => return Err(AppError::InvalidCorsDigest.into()),
            Crc64NvmeHeader::Value(supplied)
                if supplied.ct_eq(&metadata.computed_crc64nvme).unwrap_u8() != 1 =>
            {
                return Err(AppError::BadCorsDigest.into());
            }
            Crc64NvmeHeader::Value(_) => {}
        }
    }

    if let Some(encoded) = input.content_md5.as_deref() {
        let decoded = STANDARD
            .decode(encoded.as_bytes())
            .map_err(|_| AppError::InvalidCorsDigest)?;
        let supplied: [u8; 16] = decoded
            .try_into()
            .map_err(|_| AppError::InvalidCorsDigest)?;
        if supplied.ct_eq(&metadata.computed_md5).unwrap_u8() != 1 {
            return Err(AppError::BadCorsDigest.into());
        }
    }

    let configuration = crate::cors::config::validate_and_canonicalize(input.cors_configuration)?;
    let json = crate::cors::config::canonical_json(&configuration)?;
    crate::store::cors_config::put_configuration_for_owner(
        state.store.db(),
        &input.bucket,
        &json,
        input.expected_bucket_owner.as_deref(),
    )
    .await?;
    state.store.cors_absence.invalidate(&input.bucket);

    Ok(S3Response::new(PutBucketCorsOutput::default()))
}

pub async fn delete_bucket_cors(
    state: &Arc<AppState>,
    req: S3Request<DeleteBucketCorsInput>,
) -> S3Result<S3Response<DeleteBucketCorsOutput>> {
    let input = req.input;
    crate::store::cors_config::delete_configuration_for_owner(
        state.store.db(),
        &input.bucket,
        input.expected_bucket_owner.as_deref(),
    )
    .await?;
    state.store.cors_absence.invalidate(&input.bucket);

    Ok(S3Response::new(DeleteBucketCorsOutput::default()))
}

async fn load_bucket_and_verify_owner<C: sea_orm::ConnectionTrait>(
    db: &C,
    bucket_name: &str,
    expected_owner: Option<&str>,
) -> AppResult<bucket::Model> {
    let bucket = crate::store::bucket::get(db, bucket_name).await?;
    verify_expected_owner(bucket.owner.as_deref(), expected_owner)?;
    Ok(bucket)
}

fn verify_expected_owner(
    bucket_owner: Option<&str>,
    expected_owner: Option<&str>,
) -> AppResult<()> {
    match expected_owner {
        None => Ok(()),
        Some(value) if bucket_owner == Some(value) => Ok(()),
        Some(_) => Err(AppError::AccessDenied(
            "expected bucket owner mismatch".to_owned(),
        )),
    }
}
