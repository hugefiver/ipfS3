use std::time::Duration;

use chrono::Utc;
use futures_util::{StreamExt, stream};
use tokio_util::sync::CancellationToken;

use crate::{
    kubo::KuboClient,
    store::{Store, primary_pins},
};

pub(super) async fn run(
    store: &Store,
    kubo: Option<&KuboClient>,
    concurrency: usize,
    interval: Duration,
    stop: CancellationToken,
) {
    let Some(kubo) = kubo else {
        return;
    };
    let limit = concurrency.min(32);
    let db = store.db();
    loop {
        let work = async {
            let _writer = store.repo_writer().await;
            let claims = primary_pins::claim(db, limit as i64, Utc::now().timestamp()).await?;
            let full_page = claims.len() == limit;
            stream::iter(claims)
                .for_each_concurrent(limit, |claim| async move {
                    if claim.state == "failed" {
                        tracing::warn!(cid=%claim.cid, "primary pin claims exhausted");
                        return;
                    }
                    let result = crate::kubo::pin::pin_primary_root(kubo, &claim.cid).await;
                    if result.is_err() {
                        tracing::warn!("primary pin failed");
                    }
                    if primary_pins::settle(db, &claim, result.is_ok(), Utc::now().timestamp())
                        .await
                        .is_err()
                    {
                        tracing::warn!("could not save primary pin result");
                    }
                })
                .await;
            Ok::<_, crate::error::AppError>(full_page)
        };
        tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            result = work => match result {
                Ok(true) => continue,
                Ok(false) => {},
                Err(_) => tracing::warn!("could not claim primary pins"),
            },
        }
        tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(interval) => {} }
    }
}
