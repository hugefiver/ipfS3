use std::{collections::HashMap, sync::Mutex};

use tokio::{sync::watch, task::JoinHandle};

use super::Store;
use crate::residency::recovery::{Repair, RepairResult};

const MAX_RECOVERIES: usize = 4;

struct Active {
    task: JoinHandle<()>,
    repair: Option<Repair>,
}

pub(crate) struct RecoveryTasks(Mutex<Option<HashMap<String, Active>>>);

impl Default for RecoveryTasks {
    fn default() -> Self {
        Self(Mutex::new(Some(HashMap::new())))
    }
}

impl Store {
    pub(crate) fn spawn_recovery(
        &self,
        version_row_id: String,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        self.register_recovery(version_row_id, None, work);
    }

    pub(crate) fn spawn_repair(
        &self,
        version_row_id: String,
        work: impl Future<Output = RepairResult> + Send + 'static,
    ) -> Option<Repair> {
        let (tx, rx) = watch::channel(None);
        self.register_recovery(version_row_id, Some(rx), async move {
            tx.send_replace(Some(work.await));
        })
    }

    fn register_recovery(
        &self,
        version_row_id: String,
        repair: Option<Repair>,
        work: impl Future<Output = ()> + Send + 'static,
    ) -> Option<Repair> {
        let mut tasks = self.recovery.0.lock().unwrap();
        let active = tasks.as_mut()?;
        active.retain(|_, entry| {
            !entry.task.is_finished()
                && entry.repair.as_ref().is_none_or(|rx| rx.borrow().is_none())
        });
        if let Some(entry) = active.get(&version_row_id) {
            return entry.repair.clone();
        }
        if active.len() >= MAX_RECOVERIES {
            return None;
        }
        let store = self.clone();
        let task = tokio::spawn(async move {
            let _writer = store.repo_writer().await;
            work.await;
        });
        active.insert(
            version_row_id,
            Active {
                task,
                repair: repair.clone(),
            },
        );
        repair
    }
}

impl RecoveryTasks {
    pub(crate) async fn shutdown(&self) {
        let tasks = self.0.lock().unwrap().take().unwrap_or_default();
        for entry in tasks.values() {
            entry.task.abort();
        }
        for entry in tasks.into_values() {
            let _ = entry.task.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Database;
    use tokio::sync::oneshot;

    fn submit(store: &Store, version: &str) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        store.spawn_recovery(version.into(), async move {
            let _ = tx.send(());
        });
        rx
    }

    #[tokio::test]
    async fn full_pool_joins_only_repairs_and_releases_failed_work() {
        let store = Store::new(Database::connect("sqlite::memory:").await.unwrap());
        let (release, wait) = oneshot::channel();
        let mut first = store
            .spawn_repair("first".into(), async move {
                wait.await.unwrap();
                RepairResult::Failed
            })
            .unwrap();
        for i in 1..MAX_RECOVERIES {
            store.spawn_recovery(i.to_string(), std::future::pending());
        }
        let submit_repair =
            |version: &str| store.spawn_repair(version.into(), std::future::pending());
        assert!(submit_repair("overflow").is_none());
        assert!(submit_repair("1").is_none());
        let mut joined = submit_repair("first").unwrap();
        release.send(()).unwrap();
        for rx in [&mut first, &mut joined] {
            rx.changed().await.unwrap();
            assert!(matches!(*rx.borrow(), Some(RepairResult::Failed)));
        }
        let mut retry = submit_repair("first").unwrap();
        store.recovery.shutdown().await;
        assert!(retry.changed().await.is_err());
        assert!(submit_repair("late").is_none());
    }

    #[tokio::test]
    async fn coalesces_versions_and_reuses_capacity_without_a_participant() {
        let store = Store::new(Database::connect("sqlite::memory:").await.unwrap());
        let (release, wait) = oneshot::channel();
        let (done, finished) = oneshot::channel();
        store.spawn_recovery("first".into(), async move {
            wait.await.unwrap();
            done.send(()).unwrap();
        });
        assert!(submit(&store.clone(), "first").await.is_err());
        for i in 1..MAX_RECOVERIES {
            store.spawn_recovery(i.to_string(), std::future::pending());
        }
        assert!(submit(&store, "overflow").await.is_err());
        release.send(()).unwrap();
        finished.await.unwrap();
        submit(&store, "first").await.unwrap();
        store.recovery.shutdown().await;
        assert_eq!(
            submit(&store, "late").try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
    }
}
