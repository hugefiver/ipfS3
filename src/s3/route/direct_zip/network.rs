use std::time::Duration;

use futures_util::TryStreamExt;
use s3s::{S3Result, s3_error};
use tokio_util::sync::CancellationToken;

use crate::{
    import::{downloader::DownloadError, pipeline::ImportCoordinator},
    kubo::add::{canonical_added_cid, stream_add},
    state::AppState,
};

pub(super) async fn fetch(
    state: &AppState,
    imports: &ImportCoordinator,
    cid: &str,
) -> S3Result<i64> {
    let config = imports.config();
    let Some(mut source) = config
        .network_cid_gateway
        .clone()
        .filter(|_| imports.enabled())
    else {
        return Err(s3_error!(NotImplemented, "network CID reuse is disabled"));
    };
    source.set_path(&format!("/ipfs/{cid}"));
    let transfer = async {
        let (progress, _) = tokio::sync::watch::channel(0);
        let download = imports
            .downloader()
            .open(&source, progress, CancellationToken::new())
            .await
            .map_err(|error| match error {
                DownloadError::TooLarge => s3_error!(EntityTooLarge),
                DownloadError::HttpStatus(404) => s3_error!(NoSuchKey),
                _ => s3_error!(ServiceUnavailable, "network CID source unavailable"),
            })?;
        let mut size = 0u64;
        let body = download.body.inspect_ok(|bytes| size += bytes.len() as u64);
        // stream_add waits for both source EOF and the complete unpinned add response.
        let root = stream_add(&state.kubo, body, 1).await?;
        if download.total.is_some_and(|expected| size != expected) {
            return Err(s3_error!(IncompleteBody));
        }
        if canonical_added_cid(&root)? != cid {
            return Err(s3_error!(
                InvalidRequest,
                "network file does not match requested CID"
            ));
        }
        i64::try_from(size).map_err(|_| s3_error!(EntityTooLarge))
    };
    tokio::time::timeout(Duration::from_secs(config.raw.job_timeout_secs), transfer)
        .await
        .map_err(|_| s3_error!(RequestTimeout, "network CID transfer timed out"))?
}
