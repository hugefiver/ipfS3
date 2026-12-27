use std::{
    collections::{BTreeSet, HashMap},
    io,
};

use futures_util::TryStreamExt;
use http::{HeaderMap, HeaderValue, Method, Uri, header};
use s3s::{Body, S3Request, S3Response, S3Result};
use tokio::io::AsyncReadExt;
use tokio_util::io::{ReaderStream, StreamReader};

use crate::{
    access,
    import::pipeline::ImportCoordinator,
    s3::{ops::object, query},
    state::AppState,
    store::pinning::publication::{
        PublicationObject,
        zip::direct::{self, Destination, reuse},
    },
    zip::{
        batch::{FinalZipManifest, ManifestFile},
        input_budget::ZipInputBudget,
    },
};

mod manifest;
mod network;
mod rebuild;
use manifest::{File, Manifest};

pub(super) fn matches(uri: &Uri) -> bool {
    query::query_key_is_present(uri, query::ZIP_REBUILD)
        || query::query_key_is_present(uri, "ipfs3-zip-direct")
        || query::query_key_is_present(uri, "ipfs3-reuse-cid")
        || query::query_key_is_present(uri, "ipfs3-reuse-source")
}

fn invalid() -> s3s::S3Error {
    s3s::s3_error!(InvalidRequest, "invalid or conflicting direct ZIP controls")
}

fn json(value: &impl serde::Serialize) -> S3Result<S3Response<Body>> {
    let body = serde_json::to_vec(value).map_err(|_| s3s::s3_error!(InternalError))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(S3Response::with_headers(Body::from(body), headers))
}

pub(super) async fn call(
    state: &AppState,
    imports: &ImportCoordinator,
    req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    let rebuild = query::query_key_is_present(&req.uri, query::ZIP_REBUILD);
    if req.method != if rebuild { Method::POST } else { Method::PUT } {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    // s3s sets the credential region only for SigV4. SigV2 does not sign custom selectors.
    if req.region.is_none() || req.service.as_deref() != Some("s3") {
        return Err(s3s::s3_error!(AccessDenied, "S3 SigV4 is required"));
    }
    if req
        .headers
        .get_all("x-amz-content-sha256")
        .iter()
        .any(|v| v.as_bytes().starts_with(b"STREAMING-"))
        || req
            .headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|v| {
                v.to_str().is_ok_and(|v| {
                    v.split(',')
                        .any(|e| e.trim().eq_ignore_ascii_case("aws-chunked"))
                })
            })
        || req.headers.contains_key("x-amz-trailer")
    {
        return Err(s3s::s3_error!(
            InvalidRequest,
            "direct ZIP requests do not support AWS chunked signing or trailers"
        ));
    }
    let user = object::principal_id(state, &req)?;
    let (bucket, key) = super::decompress_zip::parse_path_bucket_key(&req.uri)?;
    crate::s3::http::reject_write_conditions(&req.headers, false)?;
    crate::s3::ops::storage_class::require_standard_write_headers(&req.headers)?;
    if req.headers.keys().any(|h| {
        h.as_str().starts_with("x-amz-server-side-encryption")
            || h.as_str().starts_with("x-ipfs3-zip-")
            || h.as_str().starts_with("x-amz-copy-source")
    }) {
        return Err(invalid());
    }
    if rebuild {
        return rebuild::call(state, req, &bucket, &user).await;
    }
    let (mut mode, mut prefix, mut reuse_cid) = (None, None, None);
    let mut network = false;
    let mut seen = BTreeSet::new();
    for (name, value) in query::authenticated_business_query_pairs(&req.uri)? {
        if !seen.insert(name.clone()) {
            return Err(invalid());
        }
        match name.as_str() {
            "ipfs3-zip-direct" if matches!(value.as_str(), "full" | "preflight" | "commit") => {
                mode = Some(value)
            }
            "decompress-zip" => {
                let normalized = crate::zip::sanitize::normalize_target_prefix(&value)?;
                if normalized.len() > 1024
                    || normalized.chars().any(char::is_control)
                    || value.contains("//")
                {
                    return Err(invalid());
                }
                prefix = Some(normalized)
            }
            "ipfs3-reuse-cid" => reuse_cid = Some(manifest::parse_cid(&value)?),
            "ipfs3-reuse-source" if value == "network" => network = true,
            "x-id" if value == "PutObject" => {}
            _ => return Err(invalid()),
        }
    }
    if network
        && (reuse_cid.is_none()
            || mode.is_some()
            || prefix.is_some()
            || req
                .headers
                .keys()
                .any(|name| name.as_str().starts_with("if-") || name == header::RANGE))
    {
        return Err(invalid());
    }
    let (scope, incarnation) =
        access::put_bucket_scope(state, state.store.db(), Some(&user), &bucket).await?;
    let incarnation =
        incarnation.ok_or_else(|| crate::error::AppError::NoSuchBucket(bucket.clone()))?;
    let tags = super::decompress_zip::parse_publication_tags(&req.headers)?;
    let dest = Destination {
        user: &user,
        bucket: &bucket,
        key: &key,
        zip_prefix: prefix.as_deref(),
        network_incarnation: network.then_some(&incarnation),
        tags: &tags,
    };
    let mut reader = StreamReader::new(req.input.map_err(io::Error::other));
    let (mode, prefix) = match (mode.as_deref(), prefix.as_deref(), reuse_cid) {
        (None, None, Some(cid)) => {
            crate::zip::options::parse_authenticated_zip_controls(
                &req.headers,
                &[],
                &tags,
                false,
                false,
            )?;
            dest.authorize(&scope, None)?;
            if reader
                .read(&mut [0; 1])
                .await
                .map_err(|_| s3s::s3_error!(IncompleteBody))?
                != 0
            {
                return Err(s3s::s3_error!(
                    InvalidRequest,
                    "CID reuse requires an empty body"
                ));
            }
            let (size, hits) = if network {
                (
                    network::fetch(state, imports, &cid).await?,
                    reuse::Reusable::default(),
                )
            } else {
                let hits =
                    reuse::probe(state, &bucket, &user, BTreeSet::from([cid.as_str()])).await?;
                (hits.size(&cid).ok_or_else(reuse::miss)?, hits)
            };
            let files = [File {
                path: key.clone(),
                cid: cid.clone(),
                size,
            }];
            let (mut objects, manifest) = outputs(&bucket, "", &files);
            objects[0].content_type = req
                .headers
                .get(header::CONTENT_TYPE)
                .map(|v| v.to_str().map(str::to_owned))
                .transpose()
                .map_err(|_| invalid())?;
            objects[0].metadata = object::extract_custom_metadata(&req.headers);
            let published = direct::publish(state, &dest, &objects, &manifest, &hits).await?;
            let mut headers = object::put_object_ipfs_headers(&cid)?;
            headers.extend(object::pin_warning_headers(published.warning));
            headers.insert(
                header::ETAG,
                HeaderValue::from_str(&format!("\"{cid}\"")).map_err(|_| invalid())?,
            );
            super::decompress_zip::insert_version_id_header(
                &mut headers,
                published.versions[0].1.version_id.as_deref(),
            )?;
            return Ok(S3Response::with_headers(Body::empty(), headers));
        }
        (Some(mode), Some(prefix), None) if tags.is_empty() => (mode, prefix),
        _ => return Err(invalid()),
    };
    dest.authorize(&scope, None)?;
    let limits = state.pinning.zip_extraction_limits();
    let requested = if mode == "full" {
        None
    } else {
        let manifest = manifest::read(&mut reader, mode == "commit", prefix, limits).await?;
        for file in &manifest.files {
            dest.authorize(&scope, Some(&format!("{prefix}{}", file.path)))?;
        }
        if mode == "preflight" {
            let hits = reuse::probe(
                state,
                &bucket,
                &user,
                manifest.files.iter().map(|f| f.cid.as_str()).collect(),
            )
            .await?;
            let missing: Vec<_> = manifest
                .files
                .iter()
                .filter(|f| hits.size(&f.cid) != Some(f.size))
                .map(|f| &f.path)
                .collect();
            return json(&serde_json::json!({"missing": missing}));
        }
        Some(manifest)
    };
    let expected: Option<HashMap<_, _>> = requested.as_ref().map(|m| {
        m.files
            .iter()
            .map(|file| (file.path.as_str(), file))
            .collect()
    });
    let (stream, progress) =
        ZipInputBudget::new(ReaderStream::new(reader), limits.max_archive_bytes());
    let extracted = crate::zip::direct::extract(
        state,
        prefix,
        StreamReader::new(stream.map_err(io::Error::other)),
        limits,
        |path, directory| {
            if let Some(entries) = &expected {
                if directory
                    && (entries.contains_key(path)
                        || path
                            .match_indices('/')
                            .any(|(i, _)| entries.contains_key(&path[..i])))
                {
                    return Err(s3s::s3_error!(
                        InvalidRequest,
                        "ZIP directory conflicts with a manifest file"
                    ));
                }
                if !directory && !entries.contains_key(path) {
                    return Err(s3s::s3_error!(
                        InvalidRequest,
                        "ZIP file absent from manifest"
                    ));
                }
            }
            if !directory {
                dest.authorize(&scope, Some(&format!("{prefix}{path}")))?;
            }
            Ok(())
        },
    )
    .await?;
    if !progress.clean_eof() {
        return Err(s3s::s3_error!(IncompleteBody));
    }
    let uploaded: HashMap<_, _> = extracted
        .iter()
        .map(|entry| (&entry.key[prefix.len()..], entry))
        .collect();
    let (manifest, hits) = if let Some(manifest) = requested {
        let mut omitted = BTreeSet::new();
        for file in &manifest.files {
            match uploaded.get(file.path.as_str()) {
                Some(entry) if entry.cid == file.cid && entry.size == file.size => {}
                Some(_) => {
                    return Err(s3s::s3_error!(
                        InvalidRequest,
                        "uploaded file differs from manifest"
                    ));
                }
                None => {
                    omitted.insert(file.cid.as_str());
                }
            }
        }
        let hits = reuse::probe(state, &bucket, &user, omitted).await?;
        if manifest.files.iter().any(|file| {
            !uploaded.contains_key(file.path.as_str()) && hits.size(&file.cid) != Some(file.size)
        }) {
            return Err(reuse::miss().into());
        }
        (manifest, hits)
    } else {
        (
            Manifest {
                files: extracted
                    .iter()
                    .map(|entry| File {
                        path: entry.key[prefix.len()..].to_owned(),
                        cid: entry.cid.clone(),
                        size: entry.size,
                    })
                    .collect(),
            },
            reuse::Reusable::default(),
        )
    };
    let (objects, rows) = outputs(&bucket, prefix, &manifest.files);
    direct::publish(state, &dest, &objects, &rows, &hits).await?;
    json(&manifest)
}

fn outputs(
    bucket: &str,
    prefix: &str,
    files: &[File],
) -> (Vec<PublicationObject>, FinalZipManifest) {
    let mut objects = Vec::with_capacity(files.len());
    let mut manifest = FinalZipManifest::default();
    for file in files {
        let key = format!("{prefix}{}", file.path);
        objects.push(PublicationObject::from_put(
            uuid::Uuid::new_v4().to_string(),
            bucket,
            &key,
            file.cid.clone(),
            file.size,
            None,
            None,
            false,
            None,
            None,
            chrono::Utc::now(),
        ));
        manifest.successful.push(ManifestFile {
            relative_path: file.path.clone(),
            object_key: key,
            cid: file.cid.clone(),
            size: file.size,
        });
    }
    (objects, manifest)
}
