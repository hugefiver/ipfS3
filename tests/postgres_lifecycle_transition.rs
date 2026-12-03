use std::time::Duration;

use ipfs_s3_gateway::store;
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, TransactionTrait};

async fn connect(url: &str) -> DatabaseConnection {
    let mut options = ConnectOptions::new(url.to_owned());
    options.max_connections(1).min_connections(1);
    tokio::time::timeout(Duration::from_secs(10), Database::connect(options))
        .await
        .expect("PostgreSQL connection timed out")
        .unwrap()
}

fn postgres_url() -> String {
    std::env::var("IPFS_S3_TEST_POSTGRES_URL")
        .expect("NOT RUN: set IPFS_S3_TEST_POSTGRES_URL and invoke this ignored test explicitly")
}

async fn in_schema(db: &DatabaseConnection, schema: &str) {
    assert!(
        schema
            .strip_prefix("lifecycle_transition_")
            .is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
    );
    db.execute_unprepared(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    db.execute_unprepared(&format!("SET search_path TO {schema}"))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "NOT RUN by default: requires explicit IPFS_S3_TEST_POSTGRES_URL endpoint"]
async fn postgres_fresh_schema_uses_timestamptz_and_creates_transition_foundation() {
    let url = postgres_url();
    let db = connect(&url).await;
    let schema = format!("lifecycle_transition_{}", uuid::Uuid::new_v4().simple());
    in_schema(&db, &schema).await;
    store::run_migrations(&db).await.unwrap();
    for statement in [
        "INSERT INTO buckets (name) VALUES ('bucket')",
        "INSERT INTO objects (id, bucket, key, cid, size, etag, is_latest, created_at) \
         VALUES ('object', 'bucket', 'key', 'QmPgTransition', 7, 'QmPgTransition', TRUE, \
                 clock_timestamp())",
        "INSERT INTO object_versions \
         (id, bucket, key, version_id, kind, object_id, sequence, is_latest, \
          lifecycle_age_started_at, created_at, updated_at) VALUES \
         ('version', 'bucket', 'key', 'public', 'object', 'object', 1, TRUE, \
          clock_timestamp(), clock_timestamp(), clock_timestamp())",
        "INSERT INTO physical_residencies \
         (tier, cid, node_identity, verification_state, verification_receipt, verified_at, \
          created_at, updated_at) VALUES \
         ('hot', 'QmPgTransition', 'hot-node', 'verified', 'hot-receipt', clock_timestamp(), \
          clock_timestamp(), clock_timestamp())",
        "INSERT INTO version_residencies \
         (version_row_id, object_id, primary_tier, storage_class, cid, revision, \
          created_at, updated_at) VALUES \
         ('version', 'object', 'hot', 'STANDARD', 'QmPgTransition', 1, \
          clock_timestamp(), clock_timestamp())",
        "INSERT INTO lifecycle_actions \
         (id, idempotency_key, bucket, object_key, config_revision, rule_id, action_kind, \
          target_type, target_version_row_id, target_public_version_id, target_object_id, \
          target_sequence, due_at, state, next_attempt_at, created_at, updated_at) VALUES \
         ('transition', 'transition-key', 'bucket', 'key', 1, 'id:t', 'transition_noncurrent', \
          'version', 'version', 'public', 'object', 1, clock_timestamp(), 'pending', \
          clock_timestamp(), clock_timestamp(), clock_timestamp())",
        "INSERT INTO lifecycle_transitions \
         (id, action_id, action_kind, bucket, object_key, config_revision, rule_id, \
          target_version_row_id, target_public_version_id, target_object_id, target_sequence, \
          source_tier, destination_tier, source_cid, destination_cid, \
          source_residency_revision, expected_source_node_identity, \
          expected_destination_node_identity, ownership_generation, checkpoint, \
          created_at, updated_at) VALUES \
         ('saga', 'transition', 'transition_noncurrent', 'bucket', 'key', 1, 'id:t', \
          'version', 'public', 'object', 1, 'hot', 'cold', 'QmPgTransition', 'QmPgTransition', \
          1, 'hot-node', 'cold-node', 3, 'prepare', clock_timestamp(), clock_timestamp())",
    ] {
        db.execute_unprepared(statement).await.unwrap();
    }
    let error = db
        .execute_unprepared(
            "UPDATE lifecycle_actions SET target_object_id = NULL WHERE id = 'transition'",
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("ck_lifecycle_actions_kind_target")
    );
    assert!(
        db.execute_unprepared(
            "UPDATE lifecycle_transitions SET target_sequence = 2 WHERE id = 'saga'"
        )
        .await
        .is_err(),
        "PostgreSQL must reject mutation of the immutable target snapshot"
    );
    db.execute_unprepared(
        "UPDATE lifecycle_transitions SET checkpoint = 'copy', updated_at = clock_timestamp() \
         WHERE id = 'saga'",
    )
    .await
    .unwrap();
    let row = db
        .query_one(sea_orm::Statement::from_string(
            sea_orm::DatabaseBackend::Postgres,
            "SELECT data_type FROM information_schema.columns \
             WHERE table_schema = current_schema() AND table_name = 'lifecycle_transitions' \
               AND column_name = 'created_at'",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.try_get::<String>("", "data_type").unwrap(),
        "timestamp with time zone"
    );
    db.execute_unprepared("DELETE FROM object_versions WHERE id = 'version'")
        .await
        .unwrap();
    db.execute_unprepared("DELETE FROM objects WHERE id = 'object'")
        .await
        .unwrap();
    for statement in [
        "DELETE FROM lifecycle_transitions WHERE id = 'saga'",
        "DELETE FROM lifecycle_actions WHERE id = 'transition'",
        "DELETE FROM buckets WHERE name = 'bucket'",
    ] {
        assert!(
            db.execute_unprepared(statement).await.is_err(),
            "unsettled PostgreSQL saga deletion unexpectedly succeeded: {statement}"
        );
    }
    assert!(store::bucket::delete(&db, "bucket").await.is_err());
    db.execute_unprepared(
        "UPDATE lifecycle_actions SET state = 'cancelled', finished_at = clock_timestamp() \
         WHERE id = 'transition'",
    )
    .await
    .unwrap();
    db.execute_unprepared(
        "UPDATE lifecycle_transitions SET settlement_kind = 'cancelled', \
         completed_at = clock_timestamp(), updated_at = clock_timestamp() WHERE id = 'saga'",
    )
    .await
    .unwrap();
    let txn = db.begin().await.unwrap();
    assert!(
        store::lifecycle_transition::delete_settled_in_transaction(&txn, "saga")
            .await
            .unwrap()
    );
    txn.commit().await.unwrap();
    store::bucket::delete(&db, "bucket").await.unwrap();

    for statement in [
        "INSERT INTO buckets (name) VALUES ('published-bucket')",
        "INSERT INTO objects (id, bucket, key, cid, size, etag, is_latest, created_at) \
         VALUES ('published-object', 'published-bucket', 'key', 'QmPgTransition', 7, \
                 'QmPgTransition', TRUE, clock_timestamp())",
        "INSERT INTO object_versions \
         (id, bucket, key, version_id, kind, object_id, sequence, is_latest, \
          lifecycle_age_started_at, created_at, updated_at) VALUES \
         ('published-version', 'published-bucket', 'key', 'public', 'object', \
          'published-object', 1, TRUE, clock_timestamp(), clock_timestamp(), clock_timestamp())",
        "INSERT INTO version_residencies \
         (version_row_id, object_id, primary_tier, storage_class, cid, revision, \
          created_at, updated_at) VALUES \
         ('published-version', 'published-object', 'hot', 'STANDARD', 'QmPgTransition', 1, \
          clock_timestamp(), clock_timestamp())",
        "INSERT INTO lifecycle_actions \
         (id, idempotency_key, bucket, object_key, config_revision, rule_id, action_kind, \
          target_type, target_version_row_id, target_public_version_id, target_object_id, \
          target_sequence, due_at, state, next_attempt_at, created_at, updated_at) VALUES \
         ('published-action', 'published-key', 'published-bucket', 'key', 1, 'id:t', \
          'transition_current', 'version', 'published-version', 'public', 'published-object', 1, \
          clock_timestamp(), 'pending', clock_timestamp(), clock_timestamp(), clock_timestamp())",
        "INSERT INTO lifecycle_transitions \
         (id, action_id, action_kind, bucket, object_key, config_revision, rule_id, \
          target_version_row_id, target_public_version_id, target_object_id, target_sequence, \
          source_tier, destination_tier, source_cid, destination_cid, \
          source_residency_revision, expected_source_node_identity, \
          expected_destination_node_identity, ownership_generation, checkpoint, \
          verification_receipt, publication_receipt, created_at, updated_at) VALUES \
         ('published-saga', 'published-action', 'transition_current', 'published-bucket', 'key', \
          1, 'id:t', 'published-version', 'public', 'published-object', 1, 'hot', 'cold', \
          'QmPgTransition', 'QmPgTransition', 1, 'hot-node', 'cold-node', 4, 'publish', \
          'verify-receipt', 'publish-receipt', clock_timestamp(), clock_timestamp())",
        "DELETE FROM object_versions WHERE id = 'published-version'",
        "DELETE FROM objects WHERE id = 'published-object'",
    ] {
        db.execute_unprepared(statement).await.unwrap();
    }
    for statement in [
        "DELETE FROM lifecycle_transitions WHERE id = 'published-saga'",
        "DELETE FROM lifecycle_actions WHERE id = 'published-action'",
        "DELETE FROM buckets WHERE name = 'published-bucket'",
    ] {
        assert!(
            db.execute_unprepared(statement).await.is_err(),
            "published unsettled PostgreSQL saga deletion unexpectedly succeeded: {statement}"
        );
    }
    assert!(
        store::bucket::delete(&db, "published-bucket")
            .await
            .is_err()
    );
    db.execute_unprepared(
        "UPDATE lifecycle_actions SET state = 'succeeded', finished_at = clock_timestamp() \
         WHERE id = 'published-action'",
    )
    .await
    .unwrap();
    db.execute_unprepared(
        "UPDATE lifecycle_transitions SET checkpoint = 'cleanup', \
         settlement_kind = 'cleanup_complete', completed_at = clock_timestamp(), \
         updated_at = clock_timestamp() WHERE id = 'published-saga'",
    )
    .await
    .unwrap();
    let txn = db.begin().await.unwrap();
    assert!(
        store::lifecycle_transition::delete_settled_in_transaction(&txn, "published-saga")
            .await
            .unwrap()
    );
    txn.commit().await.unwrap();
    store::bucket::delete(&db, "published-bucket")
        .await
        .unwrap();
    db.execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
}
