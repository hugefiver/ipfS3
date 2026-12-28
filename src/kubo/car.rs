use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;

use super::{
    KuboClient,
    tier_copy::{self, EXPORT_COMPLETE, EXPORT_PENDING},
};
use crate::{
    error::{AppError, AppResult},
    pinning::cluster::provider::CarValidator,
};

pub(crate) async fn export(
    kubo: &KuboClient,
    root: &str,
) -> AppResult<impl Stream<Item = io::Result<Bytes>> + Send + 'static + use<>> {
    tier_copy::export_car(
        kubo,
        root,
        &CancellationToken::new(),
        Arc::new(AtomicU8::new(EXPORT_PENDING)),
    )
    .await
}

pub(crate) async fn import(
    kubo: &KuboClient,
    root: &cid::Cid,
    mut input: impl Stream<Item = io::Result<Bytes>> + Send + Unpin + 'static,
    max_bytes: u64,
) -> AppResult<()> {
    let mut validator = CarValidator::new_unixfs(&root.to_string(), max_bytes)
        .map_err(|_| AppError::InvalidImportRequest)?;
    let state = Arc::new(AtomicU8::new(EXPORT_PENDING));
    let source = state.clone();
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let upload = async_stream::stream! {
        while let Some(chunk) = input.next().await {
            match chunk {
                Ok(bytes) if validator.feed(&bytes).is_ok() => yield Ok(bytes),
                _ => {
                    let _ = tx.send(Err(AppError::InvalidImportRequest));
                    yield Err(io::Error::other("invalid CAR input"));
                    return;
                }
            }
        }
        match validator.finish_import() {
            Ok(counts) => {
                let _ = tx.send(Ok(counts));
                source.store(EXPORT_COMPLETE, Ordering::Release);
            }
            Err(_) => {
                let _ = tx.send(Err(AppError::InvalidImportRequest));
                yield Err(io::Error::other("incomplete CAR input"));
            }
        }
    };
    let result = tier_copy::import_car(
        kubo,
        reqwest::Body::wrap_stream(upload),
        root,
        false,
        &CancellationToken::new(),
        &state,
    )
    .await;
    // The RPC may have returned early, before the client sent a complete archive.
    let expected = rx.try_recv().ok().transpose()?;
    let actual = result?;
    let counter = |key| actual.get(key).and_then(serde_json::Value::as_u64);
    if expected.is_none() || expected != counter("BlockCount").zip(counter("BlockBytesCount")) {
        return Err(AppError::kubo_rpc_detail("CAR import statistics mismatch"));
    }
    Ok(())
}
