use std::sync::Mutex;

use sea_orm::{DatabaseBackend, DbErr, ExecResult, QueryResult, Statement};

use super::*;
use crate::{
    residency::{PhysicalVerification, StorageClass, VersionResidencyIdentity},
    store::{
        lifecycle_scan::version_evaluation_facts, object_version::BucketVersioningState,
        residency::attach_hot_in_transaction,
    },
};

struct CountReads<'a> {
    db: &'a sea_orm::DatabaseConnection,
    reads: Mutex<Vec<Statement>>,
}

impl<'a> CountReads<'a> {
    fn new(db: &'a sea_orm::DatabaseConnection) -> Self {
        Self {
            db,
            reads: Mutex::new(Vec::new()),
        }
    }

    fn count(&self, table: &str) -> usize {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|statement| statement.sql.contains(&format!("FROM \"{table}\"")))
            .count()
    }
}

#[async_trait::async_trait]
impl ConnectionTrait for CountReads<'_> {
    fn get_database_backend(&self) -> DatabaseBackend {
        self.db.get_database_backend()
    }

    async fn execute(&self, statement: Statement) -> Result<ExecResult, DbErr> {
        self.db.execute(statement).await
    }

    async fn execute_unprepared(&self, sql: &str) -> Result<ExecResult, DbErr> {
        self.db.execute_unprepared(sql).await
    }

    async fn query_one(&self, statement: Statement) -> Result<Option<QueryResult>, DbErr> {
        self.reads.lock().unwrap().push(statement.clone());
        self.db.query_one(statement).await
    }

    async fn query_all(&self, statement: Statement) -> Result<Vec<QueryResult>, DbErr> {
        self.reads.lock().unwrap().push(statement.clone());
        self.db.query_all(statement).await
    }
}

async fn attach(db: &sea_orm::DatabaseConnection, id: &str, verified: bool) {
    let row = object_version::Entity::find_by_id(id)
        .one(db)
        .await
        .unwrap()
        .unwrap();
    let object = object::Entity::find_by_id(row.object_id.unwrap())
        .one(db)
        .await
        .unwrap()
        .unwrap();
    attach_hot_in_transaction(
        db,
        &VersionResidencyIdentity::new(id, object.id, object.cid),
        &if verified {
            PhysicalVerification::verified("hot-node", "receipt")
        } else {
            PhysicalVerification::Pending
        },
    )
    .await
    .unwrap();
}

async fn assert_matches_fresh(db: &sea_orm::DatabaseConnection, limit: u64) {
    let page = scan_candidate_page(db, "bucket", None, limit)
        .await
        .unwrap();
    for candidate in page.candidates {
        let LifecycleCandidate::Version(candidate) = candidate else {
            panic!("expected a version candidate");
        };
        let row = object_version::Entity::find_by_id(&candidate.target.version_row_id)
            .find_also_related(object::Entity)
            .one(db)
            .await
            .unwrap()
            .unwrap();
        let fresh = version_evaluation_facts(db, &row.0, row.1.as_ref())
            .await
            .unwrap();
        assert_eq!(
            (
                candidate.bucket_versioning_state,
                candidate.primary_storage_class,
                candidate.hot_residency_verified,
            ),
            fresh
        );
    }
}

#[tokio::test]
async fn page_facts_match_fresh_for_marker_legacy_hot_and_cold() {
    let db = setup().await;
    for (id, latest) in [
        ("legacy", true),
        ("pending", true),
        ("verified", false),
        ("cold", false),
        ("failed", false),
    ] {
        insert_candidate(&db, id, id, 1, latest, Some(id), Some(opaque_version())).await;
    }
    insert_candidate(&db, "marker", "marker", 1, true, None, None).await;
    attach(&db, "pending", false).await;
    attach(&db, "verified", true).await;
    attach(&db, "failed", false).await;
    db.execute_unprepared(
        "UPDATE physical_residencies SET verification_state = 'failed' WHERE cid = 'cid-failed'",
    )
    .await
    .unwrap();
    attach(&db, "cold", true).await;
    db.execute_unprepared(
        "INSERT INTO physical_residencies SELECT 'cold', cid, node_identity, verification_state, verification_receipt, verified_at, created_at, updated_at FROM physical_residencies WHERE cid = 'cid-cold'",
    )
    .await
    .unwrap();
    db.execute_unprepared(
        "UPDATE version_residencies SET primary_tier = 'cold', storage_class = 'STANDARD_IA' WHERE version_row_id = 'cold'; \
         UPDATE object_versions SET storage_tier = 'cold' WHERE id = 'cold'",
    )
    .await
    .unwrap();

    for state in [
        BucketVersioningState::Unversioned,
        BucketVersioningState::Enabled,
        BucketVersioningState::Suspended,
    ] {
        if state != BucketVersioningState::Unversioned {
            bucket::set_versioning_state(&db, "bucket", state)
                .await
                .unwrap();
        }
        assert_matches_fresh(&db, 10).await;
    }
    let page = scan_candidate_page(&db, "bucket", None, 10).await.unwrap();
    assert!(page.cycle_complete);
    let facts: Vec<_> = page
        .candidates
        .iter()
        .map(|candidate| {
            let LifecycleCandidate::Version(candidate) = candidate else {
                panic!()
            };
            (
                candidate.target.version_row_id.as_str(),
                candidate.primary_storage_class,
                candidate.hot_residency_verified,
            )
        })
        .collect();
    assert_eq!(
        facts,
        [
            ("legacy", Some(StorageClass::Standard), false),
            ("marker", None, false),
            ("pending", Some(StorageClass::Standard), false),
            ("cold", Some(StorageClass::StandardIa), false),
            ("failed", Some(StorageClass::Standard), false),
            ("verified", Some(StorageClass::Standard), true),
        ]
    );
}

#[tokio::test]
async fn fresh_evaluation_observes_changes_after_candidate_scan() {
    let db = setup().await;
    insert_candidate(&db, "version", "key", 1, true, Some("object"), None).await;
    attach(&db, "version", true).await;
    let page = scan_candidate_page(&db, "bucket", None, 1).await.unwrap();
    assert!(page.cycle_complete);
    let LifecycleCandidate::Version(candidate) = &page.candidates[0] else {
        panic!()
    };
    assert!(candidate.hot_residency_verified);
    db.execute_unprepared(
        "UPDATE physical_residencies SET verification_state = 'pending', node_identity = NULL, verification_receipt = NULL, verified_at = NULL",
    ).await.unwrap();
    bucket::set_versioning_state(&db, "bucket", BucketVersioningState::Enabled)
        .await
        .unwrap();
    let (row, object) = object_version::Entity::find_by_id("version")
        .find_also_related(object::Entity)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let fresh = version_evaluation_facts(&db, &row, object.as_ref())
        .await
        .unwrap();
    assert_eq!(
        fresh,
        (
            BucketVersioningState::Enabled,
            Some(StorageClass::Standard),
            false
        )
    );
    assert_matches_fresh(&db, 1).await;
}

#[tokio::test]
async fn scan_lookahead_defers_invalid_versions_until_they_enter_the_page() {
    for is_latest in [true, false] {
        let db = setup().await;
        insert_candidate(&db, "first", "a", 1, true, Some("first-object"), None).await;
        insert_candidate(
            &db,
            "invalid",
            "b",
            2,
            is_latest,
            Some("invalid-object"),
            Some("not-a-version-id".to_owned()),
        )
        .await;

        let page = scan_candidate_page(&db, "bucket", None, 1).await.unwrap();
        assert_eq!(page.candidates.len(), 1);
        assert!(!page.cycle_complete);
        let cursor = page.next_cursor.unwrap();
        assert_eq!(cursor_signature(&cursor), "Current:first");
        assert!(matches!(
            scan_candidate_page(&db, "bucket", Some(&cursor), 1).await,
            Err(AppError::Internal(_))
        ));
    }
}

#[tokio::test]
async fn page_reads_are_batched_and_shared_physical_locations_are_deduplicated() {
    let db = setup().await;
    for index in 0..401 {
        let id = format!("version-{index:04}");
        insert_candidate(&db, &id, &id, 1, true, Some(&id), None).await;
    }
    db.execute_unprepared("UPDATE objects SET cid = 'shared-cid'")
        .await
        .unwrap();
    for index in 0..401 {
        attach(&db, &format!("version-{index:04}"), true).await;
    }
    insert_candidate(
        &db,
        "history",
        "history",
        1,
        false,
        Some("history"),
        Some(opaque_version()),
    )
    .await;
    attach(&db, "history", false).await;
    for (limit, expected, version_reads) in [
        (1, 1, 2),
        (20, 20, 2),
        (401, 401, 2),
        (402, 402, 3),
        (403, 402, 2),
    ] {
        let counted = CountReads::new(&db);
        let page = scan_candidate_page(&counted, "bucket", None, limit)
            .await
            .unwrap();
        assert_eq!(page.candidates.len(), expected);
        assert_eq!(page.cycle_complete, limit >= 402);
        assert_eq!(counted.count("object_versions"), version_reads);
        assert_eq!(counted.count("buckets"), 1);
        assert!(counted.count("version_residencies") <= 4);
        assert!(counted.count("physical_residencies") <= 2);
        assert_eq!(counted.count("objects"), 0, "reuse joined object owners");
        let reads = counted.reads.lock().unwrap();
        for statement in reads.iter() {
            assert!(statement.values.as_ref().map_or(0, |values| values.0.len()) <= 400);
        }
        let version_bind_count: usize = reads
            .iter()
            .filter(|statement| statement.sql.contains("FROM \"version_residencies\""))
            .map(|statement| statement.values.as_ref().unwrap().0.len())
            .sum();
        assert_eq!(version_bind_count, expected);
        let physical_bind_count: usize = reads
            .iter()
            .filter(|statement| statement.sql.contains("FROM \"physical_residencies\""))
            .map(|statement| statement.values.as_ref().unwrap().0.len())
            .sum();
        assert_eq!(physical_bind_count, if limit >= 402 { 4 } else { 2 });
    }
}
