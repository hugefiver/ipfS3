use std::{sync::Arc, time::Duration};

use sea_orm::{ConnectionTrait, DatabaseConnection, Statement};
use tokio::{
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{MaintenanceConfig, Participant, cold};
use crate::{
    error::{AppError, AppResult},
    kubo::KuboClient,
    store::{database_clock::database_now, hot_unpin},
};

const HANDSHAKE: Duration = Duration::from_secs(1);
const WINDOW_WAIT: Duration = Duration::from_secs(2);

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

pub fn start(
    participant: Arc<Participant>,
    db: DatabaseConnection,
    kubo: KuboClient,
    config: MaintenanceConfig,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let watch = async {
            let mut interval = tokio::time::interval(HANDSHAKE);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! { biased; _ = stop.cancelled() => break, _ = interval.tick() => {} }
                if participant.observe().await.is_err() {
                    tracing::warn!("repository handshake failed");
                }
            }
        };
        let schedule = async {
            let mut interval =
                tokio::time::interval(Duration::from_secs(config.poll_interval_secs.get().into()));
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! { biased; _ = stop.cancelled() => break, _ = interval.tick() => {} }
                if tick(&participant, &db, &kubo, &config).await.is_err() {
                    tracing::warn!("repository maintenance tick failed");
                }
            }
        };
        // HTTP drain may be waiting for a repair, so cancel it before leave().
        let stop_recoveries = async {
            stop.cancelled().await;
            participant.recovery.shutdown().await;
        };
        tokio::join!(watch, schedule, stop_recoveries);
    })
}

async fn gc_due(db: &DatabaseConnection, config: &MaintenanceConfig) -> AppResult<bool> {
    let row = db
        .query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT last_gc FROM repo_maintenance WHERE id=1",
        ))
        .await?
        .ok_or_else(|| AppError::Internal("repository maintenance singleton missing".into()))?;
    let last: i64 = row.try_get("", "last_gc")?;
    Ok(database_now(db).await?.timestamp().saturating_sub(last)
        >= i64::from(config.gc_min_interval_secs.get()))
}

async fn tick(
    participant: &Participant,
    db: &DatabaseConnection,
    kubo: &KuboClient,
    config: &MaintenanceConfig,
) -> AppResult<()> {
    if !hot_unpin::any_enabled(db).await? || super::admission::owner(db).await?.is_some() {
        return Ok(());
    }
    let hot = hot_unpin::has_due(db).await?;
    let gc = if gc_due(db, config).await? {
        match cold::pressured(kubo, config.gc_pressure_percent).await {
            Ok(true) => (hot || !hot_unpin::has_unknown(db).await?) && !cold::protected(db).await?,
            Ok(false) => false,
            Err(_) => {
                tracing::warn!("could not determine repository pressure");
                false
            }
        }
    } else {
        false
    };
    if !hot && !gc {
        return Ok(());
    }
    let epoch = Uuid::new_v4().to_string();
    if !request_window(db, &epoch).await? {
        return Ok(());
    }
    let mut uncertain = false;
    let result = async {
        participant.observe().await?;
        let deadline = Instant::now() + WINDOW_WAIT;
        while !drained(db, &epoch).await? {
            if Instant::now() >= deadline {
                tracing::debug!(%epoch, "repository maintenance skipped: missing writer acknowledgements");
                return Ok(false);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if !hot_unpin::any_enabled(db).await? {
            return Ok(false);
        }
        if hot {
            uncertain = true;
            match hot_unpin::run_page(db, kubo).await {
                Ok(batch) => {
                    uncertain = false;
                    tracing::info!(
                        attempted = batch.attempted,
                        acknowledged = batch.acknowledged,
                        unknown = batch.unknown,
                        "repository hot unpin batch finished"
                    );
                    if batch.unknown != 0 {
                        return Ok(false);
                    }
                }
                Err(error) => {
                    uncertain = hot_unpin::may_be_running(db).await?;
                    return Err(error);
                }
            }
        }
        if gc
            && gc_due(db, config).await?
            && !hot_unpin::has_unknown(db).await?
            && !cold::protected(db).await?
            && !cold::queue_unconfirmed(db).await?
        {
            uncertain = true;
            cold::collect(kubo).await?;
            uncertain = false;
            tracing::info!(%epoch, "primary repository GC completed");
            return Ok(true);
        }
        Ok(false)
    }
    .await;
    if uncertain {
        tracing::error!(%epoch, "repository held closed; verify daemon completion before operator recovery");
    } else {
        release(db, &epoch, matches!(result, Ok(true))).await?;
        participant.observe().await?;
    }
    result.map(|_| ())
}

async fn request_window(db: &DatabaseConnection, epoch: &str) -> AppResult<bool> {
    let updated = db
        .execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            "UPDATE repo_maintenance SET owner=$1 WHERE id=1 AND owner IS NULL",
            [epoch.into()],
        ))
        .await?;
    Ok(updated.rows_affected() == 1)
}

async fn drained(db: &DatabaseConnection, epoch: &str) -> AppResult<bool> {
    Ok(db.query_one(Statement::from_sql_and_values(db.get_database_backend(),
        "SELECT id FROM repo_maintenance WHERE id=1 AND owner=$1 AND NOT EXISTS (SELECT 1 FROM repo_gateways WHERE parked IS NULL OR parked<>$1)", [epoch.into()])).await?.is_some())
}

async fn release(db: &DatabaseConnection, epoch: &str, gc_finished: bool) -> AppResult<()> {
    let timestamp = if gc_finished {
        database_now(db).await?.timestamp()
    } else {
        0
    };
    let updated = db.execute(Statement::from_sql_and_values(db.get_database_backend(),
        "UPDATE repo_maintenance SET owner=NULL,last_gc=CASE WHEN CAST($1 AS BIGINT)>0 THEN $1 ELSE last_gc END WHERE id=1 AND owner=$2", [timestamp.into(), epoch.into()])).await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::Internal(
            "repository maintenance ownership changed".into(),
        ));
    }
    Ok(())
}
