use std::time::Duration;

use ipfs_s3_gateway::store::{self, entities::lifecycle_action};
use sea_orm::{ConnectionTrait, DatabaseBackend, EntityTrait, Statement, TransactionTrait};

#[path = "support/baseline_postgres.rs"]
mod baseline_postgres;

#[tokio::test]
#[ignore = "requires IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_upload_part_shares_bucket_but_excludes_ownership_changes() {
    use store::multipart::upsert_part;

    baseline_postgres::with_schema(|db| async move {
        store::run_migrations(&db).await.unwrap();
        db.execute_unprepared(
            "INSERT INTO buckets (name) VALUES ('bucket');
             INSERT INTO multipart_uploads (upload_id, object_id, bucket, key)
             VALUES ('a', 'obj-a', 'bucket', 'a'), ('b', 'obj-b', 'bucket', 'b')",
        )
        .await
        .unwrap();
        // Block the upload's exclusive lock, but not the part's foreign-key check.
        let holder = db.begin().await.unwrap();
        holder
            .execute_unprepared("SELECT upload_id FROM multipart_uploads WHERE upload_id='a' FOR SHARE")
            .await
            .unwrap();
        let writer = db.clone();
        let first = tokio::spawn(async move { upsert_part(&writer, "a", 1, "cid-a", 1, "a").await });
        let blocked = Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))",
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while holder.query_one(blocked.clone()).await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the first part must wait for its upload row");

        tokio::time::timeout(Duration::from_secs(5), upsert_part(&db, "b", 1, "cid-b", 1, "b"))
            .await
            .expect("a different upload in the bucket must commit independently")
            .unwrap();
        let ownership = Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT name FROM buckets WHERE name='bucket' FOR NO KEY UPDATE SKIP LOCKED",
        );
        assert!(holder.query_one(ownership.clone()).await.unwrap().is_none());
        holder.rollback().await.unwrap();
        first.await.unwrap().unwrap();
        assert!(db.query_one(ownership).await.unwrap().is_some());
    })
    .await;
}

#[tokio::test]
#[ignore = "requires IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_lifecycle_ready_action_passes_blocked_scan_bucket_and_action() {
    use ipfs_s3_gateway::{config::LifecycleWorkerConfig, lifecycle::worker::start_worker};
    use tokio_util::sync::CancellationToken;

    baseline_postgres::with_schema(|db| async move {
        store::run_migrations(&db).await.unwrap();
        db.execute_unprepared("INSERT INTO buckets (name) VALUES ('scan'), ('a'), ('b'), ('c')")
            .await.unwrap();
        let config_json = r#"{"schema_version":1,"rules":[{
            "id":"expire", "status":"enabled", "selector":{"kind":"modern","filter":{"kind":"all"}},
            "expiration":{"kind":"days","days":1}
        }]}"#;
        store::lifecycle_config::put_configuration(&db, "scan", config_json)
            .await.unwrap();
        db.execute_unprepared(
            "INSERT INTO lifecycle_actions (id, idempotency_key, bucket, object_key, config_revision, \
             rule_id, action_kind, target_type, target_upload_id, target_upload_created_at, due_at, \
             state, next_attempt_at, created_at, updated_at) \
             SELECT name, name, name, 'key', 1, 'id:abort', 'abort_incomplete_multipart_upload', \
             'multipart_upload', 'missing', now(), now(), 'pending', \
             CASE WHEN name = 'c' THEN now() + interval '1 hour' ELSE now() END, now(), now() \
             FROM buckets WHERE name IN ('a','b','c')",
        ).await.unwrap();
        let locks = db.begin().await.unwrap();
        for sql in [
            "LOCK TABLE object_versions IN ACCESS EXCLUSIVE MODE",
            "SELECT name FROM buckets WHERE name = 'a' FOR NO KEY UPDATE",
            "SELECT id FROM lifecycle_actions WHERE id = 'b' FOR UPDATE",
        ] {
            locks.execute_unprepared(sql).await.unwrap();
        }

        let config = LifecycleWorkerConfig {
            worker_concurrency: 1,
            poll_interval_ms: 10,
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let _on_panic = cancel.clone().drop_guard();
        let worker = start_worker(store::Store::new(db.clone()), config.validate().unwrap(), cancel);
        let blocked = Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT 1 FROM pg_locks WHERE relation = 'object_versions'::regclass AND NOT granted",
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while db.query_one(blocked.clone()).await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("scan page must be blocked on the versions table");
        db.execute_unprepared("UPDATE lifecycle_actions SET next_attempt_at = now() WHERE id = 'c'")
            .await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ready = lifecycle_action::Entity::find_by_id("c").one(&db).await.unwrap().unwrap();
                if ready.state == "cancelled" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the ready stale action must reach its terminal state while all locks are held");
        for id in ["a", "b"] {
            let busy = lifecycle_action::Entity::find_by_id(id).one(&db).await.unwrap().unwrap();
            assert_eq!(busy.attempts, 0);
        }
        locks.rollback().await.unwrap();
        worker.shutdown(Duration::from_secs(2)).await;
    }).await;
}

#[tokio::test]
#[ignore = "requires IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_lifecycle_actions_enforce_target_shapes() {
    baseline_postgres::with_schema(|db| async move {
        store::run_migrations(&db).await.unwrap();
        db.execute_unprepared("INSERT INTO buckets (name) VALUES ('bucket')")
            .await
            .unwrap();
        db.execute_unprepared(
            "INSERT INTO lifecycle_actions \
             (id, idempotency_key, bucket, object_key, config_revision, rule_id, action_kind, \
              target_type, target_version_row_id, target_public_version_id, target_object_id, \
              target_sequence, target_upload_id, target_upload_created_at, due_at, state, \
              next_attempt_at, created_at, updated_at) VALUES \
             ('expire', 'expire-key', 'bucket', 'key', 1, 'id:expire', 'expire_current', \
              'version', 'version', 'public', 'object', 1, NULL, NULL, now(), 'pending', \
              now(), now(), now()), \
             ('abort', 'abort-key', 'bucket', 'upload', 1, 'id:abort', \
              'abort_incomplete_multipart_upload', 'multipart_upload', NULL, NULL, NULL, NULL, \
              'upload', now(), now(), 'pending', now(), now(), now())",
        )
        .await
        .unwrap();

        for (id, assignment, check) in [
            ("expire", "target_upload_id = 'hybrid'", "target_shape"),
            ("expire", "target_upload_created_at = now()", "target_shape"),
            ("expire", "target_version_row_id = NULL", "target_shape"),
            ("expire", "target_sequence = -1", "target_sequence"),
            (
                "expire",
                "action_kind = 'abort_incomplete_multipart_upload'",
                "kind_target",
            ),
            ("abort", "target_object_id = 'hybrid'", "target_shape"),
            ("abort", "target_sequence = 1", "target_shape"),
            ("abort", "target_upload_created_at = NULL", "target_shape"),
        ] {
            let error = db
                .execute_unprepared(&format!(
                    "UPDATE lifecycle_actions SET {assignment} WHERE id = '{id}'"
                ))
                .await
                .unwrap_err();
            let constraint = format!("ck_lifecycle_actions_{check}");
            assert!(error.to_string().contains(&constraint), "{error}");
        }
        assert!(
            db.execute_unprepared(
                "UPDATE lifecycle_actions SET target_type = NULL WHERE id = 'expire'"
            )
            .await
            .is_err()
        );

        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT pg_typeof(target_upload_created_at)::text AS upload_time_type \
                 FROM lifecycle_actions WHERE id = 'abort'",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.try_get::<String>("", "upload_time_type").unwrap(),
            "timestamp with time zone"
        );
    })
    .await;
}
