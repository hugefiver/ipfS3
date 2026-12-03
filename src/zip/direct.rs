//! Forward-only ZIP input for outputs-only publications.
use std::{collections::BTreeMap, io};

use futures_util::{StreamExt, TryStreamExt};
use s3s::{S3Error, S3Result};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::{compat::FuturesAsyncReadCompatExt, io::ReaderStream};

use super::{
    extract::ZipExtractionLimits,
    integrity::finish_entry,
    local_header::observe_local_headers,
    response::ExtractedEntry,
    sanitize::{SanitizedEntry, sanitize_entry},
};
use crate::state::AppState;

mod central;

fn invalid() -> S3Error {
    s3s::s3_error!(InvalidRequest, "invalid or incomplete direct ZIP")
}

struct LocalFile {
    name: String,
    alias: Option<(Vec<u8>, [u8; 4])>,
    flags: u16,
    method: u16,
    crc: u32,
    size: u64,
    compressed: u64,
}

pub(crate) async fn extract<R: AsyncRead + Unpin + Send>(
    state: &AppState,
    prefix: &str,
    reader: R,
    limits: ZipExtractionLimits,
    accept: impl Fn(&str, bool) -> S3Result<()> + Send + Sync,
) -> S3Result<Vec<ExtractedEntry>> {
    let work = read_archive(state, prefix, reader, limits, accept);
    if let Some(seconds) = limits.processing_deadline_secs() {
        tokio::time::timeout(std::time::Duration::from_secs(seconds), work)
            .await
            .map_err(|_| s3s::s3_error!(InvalidRequest, "ZIP extraction deadline exceeded"))?
    } else {
        work.await
    }
}

async fn read_archive<R: AsyncRead + Unpin + Send>(
    state: &AppState,
    prefix: &str,
    mut reader: R,
    limits: ZipExtractionLimits,
    accept: impl Fn(&str, bool) -> S3Result<()> + Send + Sync,
) -> S3Result<Vec<ExtractedEntry>> {
    let mut signature = [0; 4];
    reader
        .read_exact(&mut signature)
        .await
        .map_err(|_| invalid())?;
    if matches!(&signature, b"PK\x05\x06" | b"PK\x06\x06") {
        central::end(&mut reader, u32::from_le_bytes(signature), 0, 0, 0).await?;
        return Ok(Vec::new());
    }
    let (mut input, probe) = observe_local_headers(io::Cursor::new(signature).chain(reader));
    probe.set_budget(
        limits.max_entries(),
        limits.max_metadata_bytes(),
        prefix.len(),
    );
    let mut zip = async_zip::base::read::stream::ZipFileReader::with_tokio(&mut input);
    let mut files = BTreeMap::new();
    let mut names = std::collections::HashSet::new();
    let mut outputs = Vec::new();
    let mut total = 0;
    let directory_start = loop {
        let offset = probe.position();
        probe.begin_direct();
        let Some(mut entry) = zip.next_with_entry().await.map_err(|_| invalid())? else {
            break offset;
        };
        let meta = probe.take().map_err(|_| invalid())?;
        if !matches!(meta.compression_method, 0 | 8)
            || meta.general_purpose_flags & !0x080e != 0
            || (meta.compression_method == 0 && meta.uses_descriptor())
        {
            return Err(s3s::s3_error!(
                InvalidRequest,
                "unsupported direct ZIP entry encoding"
            ));
        }
        let filename = entry.reader().entry().filename();
        let name = filename.as_str().map_err(|_| invalid())?.to_owned();
        let (name_len, variable) = probe.take_name_and_extra();
        let (raw, extra) = variable.split_at_checked(name_len).ok_or_else(invalid)?;
        let extra = central::extra_fields(extra)?;
        let alias = if let Some(field) = extra.unicode_path {
            // async_zip exposes the alternative only after verifying the CRC of the legacy name.
            if filename.alternative() != Some(raw)
                || field.first() != Some(&1)
                || field.get(5..) != Some(name.as_bytes())
            {
                return Err(invalid());
            }
            let raw_path = String::from_utf8_lossy(raw);
            sanitize_entry(&raw_path, prefix)?;
            if raw_path.ends_with('/') != name.ends_with('/') {
                return Err(invalid());
            }
            Some((raw.to_vec(), field[1..5].try_into().unwrap()))
        } else {
            None
        };
        let path = name.strip_suffix('/').unwrap_or(&name);
        if path.chars().any(char::is_control)
            || path.split('/').any(str::is_empty)
            || !names.insert(path.to_owned())
        {
            return Err(s3s::s3_error!(
                InvalidRequest,
                "invalid or duplicate ZIP path"
            ));
        }
        let target = sanitize_entry(&name, prefix)?;
        let start = probe.position();
        let mut size = 0u64;
        let mut bad_input = false;
        let chunks = ReaderStream::new(entry.reader_mut().compat()).map(|chunk| {
            let result = chunk.and_then(|bytes| {
                size += bytes.len() as u64;
                if size > limits.max_single_entry_bytes()
                    || size > limits.max_decompressed_bytes() - total
                {
                    return Err(io::Error::other("ZIP file exceeds decompression limit"));
                }
                Ok(bytes)
            });
            bad_input |= result.is_err();
            result
        });
        match target {
            SanitizedEntry::Directory => {
                accept(path, true)?;
                chunks
                    .try_for_each(|_| async { Ok(()) })
                    .await
                    .map_err(|_| invalid())?;
            }
            SanitizedEntry::File { key } => {
                accept(path, false)?;
                if outputs.len() as u64 >= limits.max_staged_adds() {
                    return Err(s3s::s3_error!(
                        InvalidRequest,
                        "ZIP staged add limit exceeded"
                    ));
                }
                let added = crate::kubo::add::stream_add(&state.kubo, chunks, 1).await;
                if bad_input {
                    return Err(invalid());
                }
                let cid = crate::kubo::add::canonical_added_cid(&added?)?;
                outputs.push(ExtractedEntry {
                    key,
                    cid,
                    size: size as i64,
                });
            }
        }
        total += size;
        let compressed = probe.position() - start;
        let (ready, valid, crc) = finish_entry(entry, &probe, meta.uses_descriptor(), start, size)
            .await
            .map_err(|_| invalid())?;
        if !valid {
            return Err(invalid());
        }
        files.insert(
            offset,
            LocalFile {
                name,
                alias,
                flags: meta.general_purpose_flags,
                method: meta.compression_method,
                crc,
                size,
                compressed,
            },
        );
        zip = ready;
    };
    if !probe.saw_central_signature() || files.is_empty() {
        return Err(invalid());
    }
    let file_paths = files
        .values()
        .filter(|f| !f.name.ends_with('/'))
        .map(|f| f.name.as_str())
        .collect::<std::collections::HashSet<_>>();
    if files.values().any(|f| {
        f.name
            .match_indices('/')
            .any(|(i, _)| file_paths.contains(&f.name[..i]))
    }) {
        return Err(invalid());
    }
    central::check(&mut input, directory_start, files).await?;
    Ok(outputs)
}
