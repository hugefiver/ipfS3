use std::sync::Arc;

use sea_orm::{ConnectionTrait, DatabaseConnection, Statement};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use uuid::Uuid;

use crate::error::{AppError, AppResult};

pub struct Participant {
    db: DatabaseConnection,
    instance: String,
    gate: Arc<RwLock<()>>,
    parked: Mutex<Parked>,
    pub(crate) recovery: Arc<crate::store::RecoveryTasks>,
}

struct Parked {
    guard: Option<OwnedRwLockWriteGuard<()>>,
    epoch: Option<String>,
}

impl Participant {
    // Register closed: an already-running RPC may have checked the membership before this insert.
    pub(crate) async fn join(db: DatabaseConnection) -> AppResult<Arc<Self>> {
        let instance = Uuid::new_v4().to_string();
        let gate = Arc::new(RwLock::new(()));
        let guard = Some(gate.clone().write_owned().await);
        db.execute(Statement::from_sql_and_values(
            db.get_database_backend(),
            "INSERT INTO repo_gateways(instance) VALUES ($1)",
            [instance.as_str().into()],
        ))
        .await?;
        tracing::info!(%instance, "registered repository writer");
        let participant = Arc::new(Self {
            db,
            instance,
            gate,
            parked: Mutex::new(Parked { guard, epoch: None }),
            recovery: Default::default(),
        });
        participant.observe().await?;
        Ok(participant)
    }

    pub(crate) async fn writer(&self) -> OwnedRwLockReadGuard<()> {
        self.gate.clone().read_owned().await
    }

    pub(crate) fn try_writer(&self) -> Result<OwnedRwLockReadGuard<()>, tokio::sync::TryLockError> {
        self.gate.clone().try_read_owned()
    }

    pub(crate) async fn observe(&self) -> AppResult<()> {
        let mut parked = self.parked.lock().await;
        let epoch = owner(&self.db).await?;
        let Some(epoch) = epoch else {
            parked.guard = None;
            parked.epoch = None;
            return Ok(());
        };
        if parked.epoch.as_ref() == Some(&epoch) {
            return Ok(());
        }
        if parked.guard.is_none() {
            // Claim polls can coincide with every handshake tick. Queue briefly so short
            // readers can drain; an ongoing transfer still makes this round skip.
            let Ok(guard) = tokio::time::timeout(
                std::time::Duration::from_millis(150),
                self.gate.clone().write_owned(),
            )
            .await
            else {
                return Ok(());
            };
            parked.guard = Some(guard);
        }
        // Keep the guard in shared process state even if the acknowledgement is cancelled or lost.
        let changed = self
            .db
            .execute(Statement::from_sql_and_values(
                self.db.get_database_backend(),
                "UPDATE repo_gateways SET parked=$1 WHERE instance=$2",
                [epoch.as_str().into(), self.instance.as_str().into()],
            ))
            .await?;
        if changed.rows_affected() != 1 {
            return Err(AppError::Internal(
                "repository writer registration missing".into(),
            ));
        }
        parked.epoch = Some(epoch);
        Ok(())
    }

    /// Called after the HTTP server and all background workers have stopped.
    pub async fn leave(&self) -> AppResult<()> {
        self.recovery.shutdown().await;
        let mut parked = self.parked.lock().await;
        if parked.guard.is_none() {
            parked.guard = Some(self.gate.clone().try_write_owned().map_err(|_| {
                AppError::Internal("repository writers still active at shutdown".into())
            })?);
        }
        self.db
            .execute(Statement::from_sql_and_values(
                self.db.get_database_backend(),
                "DELETE FROM repo_gateways WHERE instance=$1",
                [self.instance.as_str().into()],
            ))
            .await?;
        Ok(())
    }
}

pub(super) async fn owner(db: &DatabaseConnection) -> AppResult<Option<String>> {
    let row = db
        .query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT owner FROM repo_maintenance WHERE id=1",
        ))
        .await?
        .ok_or_else(|| AppError::Internal("repository maintenance singleton missing".into()))?;
    Ok(row.try_get("", "owner")?)
}

#[tokio::test]
async fn leave_cancels_blocked_recovery_before_unregistering() {
    use tokio::sync::oneshot;

    let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
    let mut store = crate::store::Store::open(db.clone()).await.unwrap();
    let participant = store.join_repo().await.unwrap();
    let (started, running) = oneshot::channel();
    let (transfer, blocked) = oneshot::channel::<()>();
    store.spawn_recovery("version".into(), async move {
        started.send(()).unwrap();
        blocked.await.unwrap();
    });
    running.await.unwrap();
    assert!(participant.gate.try_write().is_err());
    tokio::time::timeout(std::time::Duration::from_secs(3), participant.leave())
        .await
        .unwrap()
        .unwrap();
    assert!(transfer.is_closed());
    assert!(
        db.query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT instance FROM repo_gateways"
        ))
        .await
        .unwrap()
        .is_none()
    );
}
