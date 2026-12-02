use std::io::{self, Write};

use bytes::Bytes;
use flate2::{Compression, Crc, write::DeflateEncoder};
use futures_util::{Stream, TryStreamExt};
use http::{HeaderMap, HeaderValue, header};
use s3s::{Body, S3Request, S3Response, S3Result, dto::StreamingBlob};
use tokio_util::io::StreamReader;

use super::{File, invalid, manifest, reuse};
use crate::{kubo::KuboClient, rate_limit::DownloadBudget, s3::query, state::AppState};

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
        || req.headers.keys().any(|name| {
            let name = name.as_str();
            name.starts_with("x-ipfs3-")
                || name.starts_with("x-amz-meta-")
                || name.starts_with("x-amz-grant-")
                || matches!(
                    name,
                    "range" | "x-amz-acl" | "x-amz-tagging" | "x-amz-storage-class"
                )
        })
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
    let body = StreamingBlob::wrap(archive(
        state.kubo.clone().with_local_reads_only(),
        manifest.files,
    ));
    let body = match req.extensions.get::<DownloadBudget>() {
        Some(budget) => budget.wrap(body),
        None => body,
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    Ok(S3Response::with_headers(body.into(), headers))
}

fn archive(kubo: KuboClient, files: Vec<File>) -> impl Stream<Item = io::Result<Bytes>> {
    async_stream::try_stream! {
        let count = files.len() as u16; // The manifest limit is 10,000 files.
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
            let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
            let mut crc = Crc::new();
            let mut remaining = size;
            let data_start = offset;
            while let Some(chunk) = source.try_next().await? {
                remaining = remaining.checked_sub(chunk.len() as u64)
                    .ok_or_else(crate::error::kubo_stream_error)?;
                for part in chunk.chunks(64 * 1024) {
                    crc.update(part);
                    encoder.write_all(part)?;
                    if !encoder.get_ref().is_empty() {
                        let bytes = Bytes::from(std::mem::take(encoder.get_mut()));
                        offset += bytes.len() as u64;
                        yield bytes;
                    }
                }
            }
            if remaining != 0 {
                Err(crate::error::kubo_stream_error())?;
            }
            let tail = Bytes::from(encoder.finish()?);
            offset += tail.len() as u64;
            if !tail.is_empty() {
                yield tail;
            }
            let entry = records::Entry { offset: start, size, compressed: offset - data_start, crc: crc.sum() };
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
