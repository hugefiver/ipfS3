use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(2);
const CAPACITY: usize = 1024;

#[derive(Default)]
pub(crate) struct AbsenceCache(Mutex<Entries>);

#[derive(Default)]
struct Entries {
    deadlines: HashMap<String, Instant>,
    generation: u64,
}

impl AbsenceCache {
    pub(super) async fn read<E>(
        &self,
        bucket: &str,
        load: impl Future<Output = Result<Option<String>, E>>,
    ) -> Result<Option<String>, E> {
        let started = Instant::now();
        let generation = {
            let entries = self.0.lock().unwrap();
            if entries
                .deadlines
                .get(bucket)
                .is_some_and(|&end| started < end)
            {
                return Ok(None);
            }
            entries.generation
        };
        let value = load.await?;
        if value.is_none() {
            let mut entries = self.0.lock().unwrap();
            // A committed local write must win over any earlier read still in flight.
            if entries.generation == generation {
                if entries.deadlines.len() == CAPACITY {
                    entries.deadlines.clear();
                }
                entries.deadlines.insert(bucket.to_owned(), started + TTL);
            }
        }
        Ok(value)
    }

    pub(crate) fn invalidate(&self, bucket: &str) {
        let mut entries = self.0.lock().unwrap();
        entries.generation = entries.generation.wrapping_add(1);
        entries.deadlines.remove(bucket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn invalidation_fences_pending_reads_and_absence_expires() {
        let cache = AbsenceCache::default();
        cache
            .read("bucket", async {
                cache.invalidate("bucket");
                Ok::<_, ()>(None)
            })
            .await
            .unwrap();
        assert_eq!(cache.read("bucket", async { Err(()) }).await, Err(()));
        cache
            .read("bucket", async { Ok::<_, ()>(None) })
            .await
            .unwrap();
        assert_eq!(cache.read("bucket", async { Err(()) }).await, Ok(None));
        tokio::time::advance(TTL).await;
        assert_eq!(cache.read("bucket", async { Err(()) }).await, Err(()));
    }
}
