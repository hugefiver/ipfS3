use super::*;
use sea_orm::{Database, TransactionTrait};

#[tokio::test]
async fn async_primary_queue_deduplicates_claims_and_fences_late_pin_results() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    let tx = db.begin().await.unwrap();
    enqueue(&tx, &["a", "a", "b"]).await.unwrap();
    tx.commit().await.unwrap();
    let mut now = 100;
    let first = claim(&db, 1, now).await.unwrap().pop().unwrap();
    assert_eq!(first.cid, "a");
    let second = claim(&db, 4, now).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].cid, "b");
    settle(&db, &second[0], true, now).await.unwrap();
    now += LEASE_SECONDS;
    let mut next = claim(&db, 1, now).await.unwrap().pop().unwrap();
    assert_eq!(next.cid, "a");
    db.execute_unprepared("INSERT INTO hot_unpin_receipts(cid,state) VALUES ('a','restoring')")
        .await
        .unwrap();
    settle(&db, &first, true, now).await.unwrap();
    assert!(crate::store::hot_unpin::has_unknown(&db).await.unwrap());
    while next.attempts < MAX_ATTEMPTS {
        settle(&db, &next, false, now).await.unwrap();
        assert!(claim(&db, 1, now).await.unwrap().is_empty());
        now += LEASE_SECONDS;
        next = claim(&db, 1, now).await.unwrap().pop().unwrap();
    }
    // A crash on the final attempt also releases the job to a terminal state.
    now += LEASE_SECONDS;
    let exhausted = claim(&db, 1, now).await.unwrap().pop().unwrap();
    assert_eq!(exhausted.state, "failed");
    assert!(claim(&db, 1, now).await.unwrap().is_empty());
    let tx = db.begin().await.unwrap();
    enqueue(&tx, &["a", "b"]).await.unwrap();
    tx.commit().await.unwrap();
    let retried = claim(&db, 2, now).await.unwrap();
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].attempts, 1);
    assert!(retried[0].generation > next.generation);
    settle(&db, &retried[0], true, now).await.unwrap();
    assert!(!crate::store::hot_unpin::has_unknown(&db).await.unwrap());
    let tx = db.begin().await.unwrap();
    enqueue(&tx, &["c"]).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(claim(&db, 2, now + LEASE_SECONDS).await.unwrap().is_empty());
}
