use std::collections::HashSet;

use s3s::S3Result;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::zip::{
    extract::ZipExtractionLimits,
    sanitize::{SanitizedEntry, sanitize_entry},
};

const MAX_JSON: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest<T = File> {
    pub files: Vec<T>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct File {
    pub path: String,
    pub cid: String,
    pub size: i64,
}

pub(super) fn parse_cid(cid: &str) -> S3Result<String> {
    if cid.contains('/') {
        return Err(s3s::s3_error!(InvalidArgument, "expected a bare file CID"));
    }
    crate::pinning::provider::canonical_cid(cid)
        .map_err(|_| s3s::s3_error!(InvalidArgument, "invalid file CID"))
}

pub(super) async fn read(
    r: &mut (impl AsyncRead + Unpin),
    framed: bool,
    prefix: &str,
    limits: ZipExtractionLimits,
) -> S3Result<Manifest> {
    validate(read_json(r, framed).await?, prefix, limits)
}

pub(super) async fn read_json<T: serde::de::DeserializeOwned>(
    r: &mut (impl AsyncRead + Unpin),
    framed: bool,
) -> S3Result<Manifest<T>> {
    let incomplete = |_| s3s::s3_error!(IncompleteBody, "incomplete manifest");
    let too_large = || s3s::s3_error!(InvalidRequest, "manifest exceeds 1 MiB");
    let bytes = if framed {
        let len = r.read_u32().await.map_err(incomplete)? as usize;
        if len > MAX_JSON {
            return Err(too_large());
        }
        let mut bytes = vec![0; len];
        r.read_exact(&mut bytes).await.map_err(incomplete)?;
        bytes
    } else {
        let mut bytes = Vec::new();
        r.take((MAX_JSON + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .map_err(incomplete)?;
        if bytes.len() > MAX_JSON {
            return Err(too_large());
        }
        bytes
    };
    serde_json::from_slice(&bytes)
        .map_err(|_| s3s::s3_error!(InvalidRequest, "invalid ZIP manifest JSON"))
}

pub(super) fn validate(
    mut manifest: Manifest,
    prefix: &str,
    limits: ZipExtractionLimits,
) -> S3Result<Manifest> {
    validate_files(
        manifest
            .files
            .iter_mut()
            .map(|f| (f.path.as_str(), &mut f.cid, f.size)),
        prefix,
        limits,
    )?;
    Ok(manifest)
}

pub(super) fn validate_files<'a>(
    files: impl ExactSizeIterator<Item = (&'a str, &'a mut String, i64)>,
    prefix: &str,
    limits: ZipExtractionLimits,
) -> S3Result<()> {
    if files.len() as u64 > limits.max_entries() {
        return Err(s3s::s3_error!(InvalidRequest, "too many manifest files"));
    }
    let mut names = HashSet::with_capacity(files.len());
    let mut total = 0u64;
    let mut metadata = 0u64;
    for (path, cid, size) in files {
        add_path(&mut names, path, prefix)?;
        let size = u64::try_from(size)
            .map_err(|_| s3s::s3_error!(InvalidArgument, "negative file size"))?;
        metadata += 4096 + 8 * (prefix.len() + path.len()) as u64;
        if size > limits.max_single_entry_bytes()
            || size > limits.max_decompressed_bytes() - total
            || metadata > limits.max_metadata_bytes()
        {
            return Err(s3s::s3_error!(
                InvalidRequest,
                "manifest exceeds ZIP limits"
            ));
        }
        total += size;
        *cid = parse_cid(cid)?;
    }
    check_collisions(&names)
}

pub(in crate::s3::route) fn validate_export_paths(
    files: &[crate::store::manifest::File],
    prefix: &str,
) -> S3Result<()> {
    let mut names = HashSet::with_capacity(files.len());
    for file in files {
        add_path(&mut names, &file.path, prefix)?;
    }
    check_collisions(&names)
}

fn add_path<'a>(names: &mut HashSet<&'a str>, path: &'a str, prefix: &str) -> S3Result<()> {
    if !matches!(sanitize_entry(path, prefix)?, SanitizedEntry::File { .. })
        || path.split('/').any(str::is_empty)
        || path.chars().any(char::is_control)
        || !names.insert(path)
    {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "invalid or duplicate manifest path"
        ));
    }
    Ok(())
}

fn check_collisions(names: &HashSet<&str>) -> S3Result<()> {
    if names.iter().any(|path| {
        path.match_indices('/')
            .any(|(i, _)| names.contains(&path[..i]))
    }) {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "manifest file/directory conflict"
        ));
    }
    Ok(())
}
