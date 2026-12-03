use std::{collections::BTreeMap, sync::Arc, time::Duration};

use chrono::{TimeDelta, Utc};
use tokio::{task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    metrics::{Metrics, PinMetrics},
    pinning::{
        config::ProviderLimitMap,
        coordinator::PinningCoordinator,
        provider::{
            PinningProvider, ProviderError, ProviderErrorClass, RemotePinStatus, SubmitPin,
        },
    },
    store::{
        Store,
        pinning::resources::{self, Action, Claim, Outcome},
    },
};

#[path = "primary_worker.rs"]
mod primary;

#[path = "worker_dispatch.rs"]
mod dispatch;

#[cfg(test)]
#[path = "worker_tests.rs"]
mod tests;

pub struct PinningWorkerHandle {
    cancellation: CancellationToken,
    join: JoinHandle<()>,
}

impl PinningWorkerHandle {
    pub async fn shutdown(self, grace: Duration) {
        self.cancellation.cancel();
        let mut join = self.join;
        if tokio::time::timeout(grace, &mut join).await.is_err() {
            join.abort();
            let _ = join.await;
        }
    }
}

pub(crate) fn start(
    coordinator: Arc<PinningCoordinator>,
    store: Store,
    parent: CancellationToken,
    metrics: Option<Arc<Metrics>>,
) -> PinningWorkerHandle {
    let cancellation = parent.child_token();
    let stop = cancellation.clone();
    let join = tokio::spawn(async move {
        let config = coordinator.effective_config();
        let interval = Duration::from_secs(config.worker_interval.as_seconds());
        let lanes = coordinator
            .provider_limits()
            .keys()
            .map(|name| {
                dispatch::Lane::new(
                    coordinator.provider(name).unwrap(),
                    coordinator.request_interval(name),
                    metrics.as_ref().map(|m| m.pin_for(name)),
                )
            })
            .collect();
        tokio::join!(
            dispatch::run(
                store.clone(),
                lanes,
                Arc::new(coordinator.provider_limits().clone()),
                config.worker_concurrency,
                interval,
                coordinator.subscribe_pin_work(),
                stop.clone(),
            ),
            primary::run(
                &store,
                coordinator.primary_kubo.as_ref(),
                config.worker_concurrency,
                interval,
                stop.clone()
            ),
            expire_references(store.clone(), interval, stop, &coordinator),
        );
    });
    PinningWorkerHandle { cancellation, join }
}

async fn expire_references(
    store: Store,
    interval: Duration,
    stop: CancellationToken,
    coordinator: &PinningCoordinator,
) {
    const PAGE: u32 = 128;
    loop {
        let expire = async {
            let _writer = store.repo_writer().await;
            resources::expire(store.db(), Utc::now(), PAGE).await
        };
        let result = tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            result = expire => result,
        };
        match result {
            Ok(count) if count > 0 => {
                coordinator.notify_pin_work();
                if count >= u64::from(PAGE) {
                    continue;
                }
            }
            Err(_) => tracing::warn!("could not expire pin references"),
            _ => {}
        }
        tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(interval) => {} }
    }
}

enum Rescan {
    None,
    Cleanup,
    Provider,
    All,
}

async fn perform(
    store: Store,
    provider: Arc<dyn PinningProvider>,
    claim: Claim,
    limits: Arc<ProviderLimitMap>,
    metrics: Option<Arc<PinMetrics>>,
) -> Rescan {
    let timed = metrics.is_some() || tracing::enabled!(tracing::Level::DEBUG);
    tracing::debug!(name: "pin_dispatched", provider=%claim.provider, cid=%claim.cid, source_cid=%claim.source_cid, action=?claim.action, attempt=claim.attempt, "pin action dispatched");
    let provider_started = timed.then(Instant::now);
    let outcome = execute(provider.as_ref(), &claim).await;
    let elapsed = provider_started.map(|start| start.elapsed());
    if let (Some(metrics), Some(elapsed)) = (&metrics, elapsed) {
        metrics.provider(claim.action, &outcome, elapsed);
    }
    let elapsed_us = elapsed.map(|d| d.as_micros() as u64);
    tracing::debug!(name: "pin_provider_complete", provider=%claim.provider, cid=%claim.cid, action=?claim.action, attempt=claim.attempt, elapsed_us, "pin provider action finished");
    let settle_started = timed.then(Instant::now);
    let mut cleanup = None;
    for attempt in 0..3 {
        match resources::settle_dispatch(
            store.db(),
            &claim,
            outcome.clone(),
            Some(&limits),
            Utc::now(),
        )
        .await
        {
            Ok(settlement) => {
                cleanup = Some(settlement);
                break;
            }
            Err(crate::error::AppError::Database(_)) if attempt < 2 => {
                tokio::time::sleep(Duration::from_millis(250 << attempt)).await;
            }
            Err(_) => {
                tracing::error!(action = ?claim.action, "could not save pin action result");
                break;
            }
        }
    }
    let elapsed = settle_started.map(|start| start.elapsed());
    if let (Some(metrics), Some(elapsed)) = (&metrics, elapsed) {
        metrics.settlement(claim.action, cleanup.as_ref().map(|s| s.applied), elapsed);
    }
    let elapsed_us = elapsed.map(|d| d.as_micros() as u64);
    let cleanup = cleanup.map(|s| s.due_delete);
    tracing::debug!(name: "pin_settle_complete", provider=%claim.provider, cid=%claim.cid, action=?claim.action, attempt=claim.attempt, elapsed_us, settled=cleanup.is_some(), "pin writeback finished");
    match (cleanup, claim.action, outcome) {
        (Some(true), _, _) => Rescan::Cleanup,
        (Some(false), Action::Submit, Outcome::Failed) => Rescan::All,
        (Some(false), _, Outcome::Deleted) | (Some(false), Action::Submit, Outcome::RetryAt(_)) => {
            Rescan::Provider
        }
        _ => Rescan::None,
    }
}

async fn execute(provider: &dyn PinningProvider, claim: &Claim) -> Outcome {
    let error = match claim.action {
        Action::Submit => {
            let request = SubmitPin {
                cid: claim.source_cid.clone(),
                name: claim.cid.clone(),
                metadata: BTreeMap::from([("gateway_job_id".into(), claim.token.clone())]),
            };
            match provider.submit(request).await {
                Ok(pin) if pin.status == RemotePinStatus::Failed => {
                    return Outcome::Rejected(pin.request_id);
                }
                Ok(pin) => return Outcome::Submitted(pin.request_id),
                Err(error) if !error.definitely_not_submitted() => {
                    tracing::warn!(provider=%claim.provider, cid=%claim.cid, class=?error.class, "pin submission has unknown effect");
                    return Outcome::Unknown;
                }
                Err(error) => error,
            }
        }
        Action::Delete => match provider
            .unpin(claim.handle.as_deref().expect("delete claim has a handle"))
            .await
        {
            Ok(()) => return Outcome::Deleted,
            Err(error) => error,
        },
    };
    tracing::warn!(provider=%claim.provider, cid=%claim.cid, action=?claim.action, class=?error.class, "pin action failed");
    retry_or_fail(error, claim.attempt)
}

fn retry_or_fail(error: ProviderError, attempt: i32) -> Outcome {
    use ProviderErrorClass::{Ambiguous, NotSubmitted, Quota, RateLimited, Transient};
    if attempt >= 8
        || !matches!(
            error.class,
            RateLimited | Quota | NotSubmitted | Transient | Ambiguous
        )
    {
        return Outcome::Failed;
    }
    let delay = error
        .retry_after
        .unwrap_or(Duration::from_secs(1 << (attempt - 1)))
        .min(Duration::from_secs(300));
    Outcome::RetryAt(Utc::now() + TimeDelta::from_std(delay).unwrap())
}
