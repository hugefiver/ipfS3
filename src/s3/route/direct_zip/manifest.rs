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
pub(super) struct Manifest {
    pub files: Vec<File>,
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
    let mut manifest: Manifest = serde_json::from_slice(&bytes)
        .map_err(|_| s3s::s3_error!(InvalidRequest, "invalid ZIP manifest JSON"))?;
    if manifest.files.len() as u64 > limits.max_entries() {
        return Err(s3s::s3_error!(InvalidRequest, "too many manifest files"));
    }
    let mut names = HashSet::with_capacity(manifest.files.len());
    let mut total = 0u64;
    let mut metadata = 0u64;
    for file in &mut manifest.files {
        if !matches!(
            sanitize_entry(&file.path, prefix)?,
            SanitizedEntry::File { .. }
        ) || file.path.split('/').any(str::is_empty)
            || file.path.chars().any(char::is_control)
            || !names.insert(file.path.as_str())
        {
            return Err(s3s::s3_error!(
                InvalidArgument,
                "invalid or duplicate manifest path"
            ));
        }
        let size = u64::try_from(file.size)
            .map_err(|_| s3s::s3_error!(InvalidArgument, "negative file size"))?;
        metadata += 4096 + 8 * (prefix.len() + file.path.len()) as u64;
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
        file.cid = parse_cid(&file.cid)?;
    }
    if names.iter().any(|path| {
        path.match_indices('/')
            .any(|(i, _)| names.contains(&path[..i]))
    }) {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "manifest file/directory conflict"
        ));
    }
    Ok(manifest)
}
