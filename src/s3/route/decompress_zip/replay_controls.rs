//! Complete may omit admission controls, but may never replace them on replay.
use http::HeaderMap;
use s3s::S3Result;

use crate::{
    pinning::tags::ObjectTag,
    zip::options::{self, ZipOptions, ZipTargets},
};

pub(in crate::s3::route) fn saved_intent(
    value: &serde_json::Value,
) -> S3Result<Option<crate::pinning::zip_policy::CapturedZipIntent>> {
    if value.get("zip_intent").is_none()
        && value.get("schema_version").is_none()
        && value.get("legacy_zip_intent").is_none()
        && value.get("source_decision").is_none()
        && value.get("pin_plan").is_none()
    {
        // Terminal receipts can outlive the executable pin intent. Pending
        // publications still require that intent.
        return Ok(None);
    }
    crate::store::pinning::publication::decode_zip_capture_json(&value.to_string())
        .map(Some)
        .map_err(|_| {
            s3s::s3_error!(
                OperationAborted,
                "ZIP capture needs_attention: invalid original intent evidence"
            )
        })
}

pub(super) fn verify_direct_contract(
    headers: &HeaderMap,
    canonical: &serde_json::Value,
    stored: &str,
) -> S3Result<Option<String>> {
    let mut stored: serde_json::Value =
        serde_json::from_str(stored).map_err(|_| super::mpu_zip_conflict())?;
    let Some(signed) = stored
        .as_object_mut()
        .and_then(|object| object.remove("signed_headers"))
    else {
        return if &stored == canonical {
            Ok(None)
        } else {
            Err(super::mpu_zip_conflict())
        };
    };
    // Read only the original header-value evidence. Authentication of this
    // request remains s3s's job; its SignedHeaders/Authorization shape is irrelevant.
    let mut normalized = canonical.clone();
    let object = normalized
        .as_object_mut()
        .ok_or_else(super::mpu_zip_conflict)?;
    for key in [
        "contract_version",
        "source",
        "content_type",
        "metadata",
        "tags",
    ] {
        object.remove(key);
    }
    if stored != normalized {
        return Err(super::mpu_zip_conflict());
    }
    let mut old_headers = HeaderMap::new();
    let mut expected = None;
    for (name, values) in signed.as_object().ok_or_else(super::mpu_zip_conflict)? {
        let values = values
            .as_array()
            .filter(|values| !values.is_empty())
            .ok_or_else(super::mpu_zip_conflict)?;
        let values = values
            .iter()
            .map(|value| value.as_str().ok_or_else(super::mpu_zip_conflict))
            .collect::<S3Result<Vec<_>>>()?;
        if name == options::ZIP_EXPECTED_SHA256 {
            if values.len() != 1
                || values[0].len() != 64
                || !values[0]
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(super::mpu_zip_conflict());
            }
            expected = Some(values[0].to_owned());
            continue;
        }
        if [
            options::ZIP_CONTRACT,
            options::PUBLISH_SOURCE,
            options::PUBLISH_EXTRACTED,
            options::ZIP_TARGETS,
            options::ZIP_TOKEN,
        ]
        .contains(&name.as_str())
        {
            continue; // Their normalized persisted values were compared above.
        }
        let header = http::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| super::mpu_zip_conflict())?;
        for value in &values {
            old_headers.append(
                header.clone(),
                http::HeaderValue::from_str(value).map_err(|_| super::mpu_zip_conflict())?,
            );
        }
        if name != "content-type" && name != "x-amz-tagging" && !name.starts_with("x-amz-meta-") {
            let actual = headers
                .get_all(&header)
                .iter()
                .map(|value| value.to_str())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| super::mpu_zip_conflict())?;
            if actual != values {
                return Err(super::mpu_zip_conflict());
            }
        }
    }
    let mut tags = super::parse_publication_tags(&old_headers)?;
    tags.sort_by(|left, right| left.key.cmp(&right.key));
    let content_type = old_headers
        .get(http::header::CONTENT_TYPE)
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| super::mpu_zip_conflict())?;
    if canonical.get("tags") != Some(&serde_json::json!(tags))
        || canonical.get("content_type") != Some(&serde_json::json!(content_type))
        || canonical.get("metadata")
            != Some(&serde_json::json!(
                crate::s3::ops::object::extract_custom_metadata(&old_headers)
            ))
    {
        return Err(super::mpu_zip_conflict());
    }
    Ok(expected)
}

pub(crate) fn direct_options(
    parsed: &options::ParsedZipControls,
    saved: &options::ZipV2Options,
) -> S3Result<options::ZipV2Options> {
    let ZipOptions::V2(actual) = &parsed.options else {
        return Err(super::mpu_zip_conflict());
    };
    if actual.publish_source != saved.publish_source
        || actual.publish_extracted != saved.publish_extracted
        || (parsed.targets_explicit && actual.targets != saved.targets)
        || actual.token != saved.token
        || actual.root_override != saved.root_override
        || actual.result_version != saved.result_version
    {
        return Err(super::mpu_zip_conflict());
    }
    // Omitted server-derived defaults are frozen admission facts, never current cfg.
    Ok(saved.clone())
}

pub(crate) fn verify(
    headers: &HeaderMap,
    query: &[(String, String)],
    saved: &ZipOptions,
    prefix: &str,
    result_enabled: Option<bool>,
    root_enabled: bool,
) -> S3Result<()> {
    let mut headers = headers.clone();
    let mut tags = super::parse_publication_tags(&headers)?;
    if let ZipOptions::V2(options) = saved {
        for (name, value) in [
            (options::ZIP_CONTRACT, "v2"),
            (
                options::PUBLISH_SOURCE,
                if options.publish_source {
                    "true"
                } else {
                    "false"
                },
            ),
            (
                options::PUBLISH_EXTRACTED,
                if options.publish_extracted {
                    "true"
                } else {
                    "false"
                },
            ),
            (
                options::ZIP_TARGETS,
                match options.targets {
                    ZipTargets::None => "none",
                    ZipTargets::Source => "source",
                    ZipTargets::Extracted => "extracted",
                    ZipTargets::Both => "both",
                },
            ),
            (options::ZIP_TOKEN, options.token.as_str()),
        ] {
            if !headers.contains_key(name) {
                headers.insert(
                    http::header::HeaderName::from_static(name),
                    http::HeaderValue::from_str(value).map_err(|_| super::mpu_zip_conflict())?,
                );
            }
        }
        if !tags.iter().any(|tag| tag.key == "ipfs-s3:zip-root")
            && let Some(enabled) = options.root_override
        {
            tags.push(ObjectTag::new(
                "ipfs-s3:zip-root",
                if enabled { "true" } else { "false" },
            ));
        }
    }
    // Complete checks the destination against intake separately and may omit the prefix.
    let query = query
        .iter()
        .filter(|(name, _)| name != "ipfs3-zip-target-bucket")
        .cloned()
        .collect::<Vec<_>>();
    let controls =
        options::parse_authenticated_zip_controls(&headers, &query, &tags, true, root_enabled)?
            .ok_or_else(super::mpu_zip_conflict)?;
    if controls
        .target_prefix
        .as_deref()
        .is_some_and(|value| value != prefix)
        || (query
            .iter()
            .any(|(name, _)| name == "decompress-zip-result")
            && result_enabled.is_some_and(|saved| controls.result_enabled != saved))
        || controls.root.enabled() != root_enabled
    {
        return Err(super::mpu_zip_conflict());
    }
    match (saved, &controls.options) {
        (ZipOptions::Legacy, ZipOptions::Legacy) => Ok(()),
        (ZipOptions::V2(saved), ZipOptions::V2(actual)) if saved == actual => Ok(()),
        _ => Err(super::mpu_zip_conflict()),
    }
}
