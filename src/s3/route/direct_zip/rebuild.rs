use std::io;

use bytes::{Buf, Bytes};
use flate2::{Compress, Compression, Crc, FlushCompress, Status};
use futures_util::{Stream, TryStreamExt};
use http::{HeaderMap, HeaderValue, header};
use s3s::{Body, S3Request, S3Response, S3Result, dto::StreamingBlob};
use tokio_util::io::StreamReader;

use super::{File, invalid, manifest, reuse};
use crate::{kubo::KuboClient, rate_limit::DownloadBudget, s3::query, state::AppState};

pub(crate) mod prefix;
mod records;
#[cfg(test)]
mod tests;

pub(super) async fn call(
    state: &AppState,
    req: S3Request<Body>,
    bucket: &str,
    user: &str,
) -> S3Result<S3Response<Body>> {
    let pairs = query::authenticated_business_query_pairs(&req.uri)?;
    if !matches!(pairs.as_slice(), [(name, value)] if name == query::ZIP_REBUILD && value.is_empty())
        || conflicting_headers(&req.headers)
    {
        return Err(invalid());
    }
    let mut reader = StreamReader::new(req.input.map_err(io::Error::other));
    let manifest = manifest::read(
        &mut reader,
        false,
        "",
        state.pinning.zip_extraction_limits(),
    )
    .await?;
    if manifest.files.is_empty() {
        crate::store::bucket::get(state.store.db(), bucket).await?;
    } else {
        let hits = reuse::probe(
            state,
            bucket,
            user,
            manifest.files.iter().map(|f| f.cid.as_str()).collect(),
        )
        .await?;
        if manifest
            .files
            .iter()
            .any(|f| hits.size(&f.cid) != Some(f.size))
        {
            return Err(reuse::miss().into());
        }
    }
    Ok(response(
        state,
        manifest.files,
        req.extensions.get::<DownloadBudget>(),
    ))
}

fn conflicting_headers(headers: &HeaderMap) -> bool {
    headers.keys().any(|name| {
        let name = name.as_str();
        name.starts_with("x-ipfs3-")
            || name.starts_with("x-amz-meta-")
            || name.starts_with("x-amz-grant-")
            || matches!(
                name,
                "range" | "x-amz-acl" | "x-amz-tagging" | "x-amz-storage-class"
            )
    })
}

fn response(
    state: &AppState,
    files: Vec<File>,
    budget: Option<&DownloadBudget>,
) -> S3Response<Body> {
    let body = StreamingBlob::wrap(archive(state.kubo.clone().with_local_reads_only(), files));
    let body = match budget {
        Some(budget) => budget.wrap(body),
        None => body,
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    S3Response::with_headers(body.into(), headers)
}

fn archive(kubo: KuboClient, files: Vec<File>) -> impl Stream<Item = io::Result<Bytes>> {
    async_stream::try_stream! {
        let count = files.len() as u64;
        let mut central = Vec::with_capacity(files.len());
        let mut offset = 0u64;
        for file in files {
            let start = offset;
            let size = file.size as u64;
            let header = records::local(&file.path, size, start);
            offset += header.len() as u64;
            yield header;

            let mut source = crate::kubo::cat::stream_cat(&kubo, &file.cid, None).await
                .map_err(|_| crate::error::kubo_stream_error())?;
            let mut deflater = None;
            let mut input = Bytes::new();
            let mut remaining = size;
            let mut eof = false;
            let data_start = offset;
            let crc = loop {
                if input.is_empty() && !eof {
                    match source.try_next().await? {
                        Some(bytes) if bytes.is_empty() => continue,
                        Some(bytes) => {
                            remaining = remaining.checked_sub(bytes.len() as u64)
                                .ok_or_else(crate::error::kubo_stream_error)?;
                            input = bytes;
                        }
                        None if remaining == 0 => eof = true,
                        None => Err(crate::error::kubo_stream_error())?,
                    }
                }

                // A dropped response can leave only one bounded CPU job.
                let (next, rest, output, status) =
                    tokio::task::spawn_blocking(move || deflate_block(deflater, input, eof))
                        .await.map_err(io::Error::other)??;
                if !output.is_empty() {
                    offset += output.len() as u64;
                    yield output;
                }
                if status == Status::StreamEnd {
                    break next.crc.sum();
                }
                deflater = Some(next);
                input = rest;
            };
            let entry = records::Entry { offset: start, size, compressed: offset - data_start, crc };
            let descriptor = entry.descriptor();
            offset += descriptor.len() as u64;
            central.push(entry.central(&file.path));
            yield descriptor;
        }
        let directory_start = offset;
        for record in central {
            offset += record.len() as u64;
            yield record;
        }
        yield records::end(count, directory_start, offset - directory_start);
    }
}

struct Deflater {
    codec: Compress,
    crc: Crc,
}

fn deflate_block(
    deflater: Option<Deflater>,
    mut input: Bytes,
    eof: bool,
) -> io::Result<(Deflater, Bytes, Bytes, Status)> {
    const BLOCK_SIZE: usize = 64 * 1024;
    let mut deflater = deflater.unwrap_or_else(|| Deflater {
        codec: Compress::new(Compression::fast(), false),
        crc: Crc::new(),
    });
    let mut output = Vec::with_capacity(BLOCK_SIZE);
    let flush = if eof {
        FlushCompress::Finish
    } else {
        FlushCompress::None
    };
    let before = deflater.codec.total_in();
    let status = deflater
        .codec
        .compress_vec(&input[..input.len().min(BLOCK_SIZE)], &mut output, flush)
        .map_err(io::Error::other)?;
    let consumed = (deflater.codec.total_in() - before) as usize;
    if consumed == 0 && output.is_empty() && status != Status::StreamEnd {
        return Err(io::Error::other("Deflate made no progress"));
    }
    deflater.crc.update(&input[..consumed]);
    input.advance(consumed);
    Ok((deflater, input, Bytes::from(output), status))
}
