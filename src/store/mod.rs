pub mod bucket;
pub mod cors_config;
pub mod database_clock;
pub(crate) mod directory_roots;
pub mod entities;
pub mod hot_unpin;
pub mod import;
pub mod initialization;
pub mod lifecycle_action;
pub mod lifecycle_config;
pub mod lifecycle_scan;
pub mod lifecycle_transition;
pub mod migrations;
pub mod multipart;
pub mod object;
pub mod object_version;
pub mod pinning;
pub mod primary_pins;
pub mod residency;
pub mod zip;

use sea_orm::DatabaseConnection;

/// Busy timeout applied to every SQLite connection. Without it, a concurrent
/// writer fails immediately with `database is locked (code 5)` instead of
/// waiting for the current writer to finish.
pub const SQLITE_BUSY_TIMEOUT_MS: i32 = 5_000;
pub const POSTGRES_MIGRATION_LOCK_KEY_1: i32 = 1_229_997_651;
pub const POSTGRES_MIGRATION_LOCK_KEY_2: i32 = 1_395_879_239;

pub fn is_sqlite_url(database_url: &str) -> bool {
    database_url.starts_with("sqlite:")
}

/// Apply the SQLite busy timeout to `options`. No-op for non-SQLite URLs.
pub fn apply_sqlite_busy_timeout(options: &mut sea_orm::ConnectOptions) {
    if !is_sqlite_url(options.get_url()) {
        return;
    }
    let timeout = std::time::Duration::from_millis(SQLITE_BUSY_TIMEOUT_MS as u64);
    options.map_sqlx_sqlite_opts(move |sqlite_opts| sqlite_opts.busy_timeout(timeout));
}

/// Connect to the configured database, applying the SQLite busy timeout.
/// PostgreSQL connections share the URL's startup options and database/role
/// defaults. Those search-path settings must remain fixed for this pool's
/// lifetime; application operations never change them on individual checkouts.
pub async fn connect_database(database_url: &str) -> Result<DatabaseConnection, sea_orm::DbErr> {
    let mut options = sea_orm::ConnectOptions::new(database_url.to_owned());
    if database_url.starts_with("postgres://") || database_url.starts_with("postgresql://") {
        options.max_connections(16);
    }
    apply_sqlite_busy_timeout(&mut options);
    sea_orm::Database::connect(options).await
}

#[derive(Clone)]
pub struct Store {
    db: DatabaseConnection,
    participant: Option<std::sync::Arc<crate::maintenance::Participant>>,
    pub(crate) cors_absence: std::sync::Arc<crate::cors::absence::AbsenceCache>,
}

impl Store {
    pub fn new(db: DatabaseConnection) -> Self {
        Self {
            db,
            participant: None,
            cors_absence: Default::default(),
        }
    }

    pub async fn join_repo(
        &mut self,
    ) -> crate::error::AppResult<std::sync::Arc<crate::maintenance::Participant>> {
        let participant = crate::maintenance::Participant::join(self.db.clone()).await?;
        self.participant = Some(participant.clone());
        Ok(participant)
    }

    pub async fn repo_writer(&self) -> Option<tokio::sync::OwnedRwLockReadGuard<()>> {
        match &self.participant {
            Some(p) => Some(p.writer().await),
            None => None,
        }
    }

    pub(crate) fn try_repo_writer(
        &self,
    ) -> Result<Option<tokio::sync::OwnedRwLockReadGuard<()>>, tokio::sync::TryLockError> {
        self.participant
            .as_ref()
            .map(|p| p.try_writer())
            .transpose()
    }

    pub(crate) async fn open(db: DatabaseConnection) -> Result<Self, sea_orm::DbErr> {
        initialization::open(&db).await?;
        Ok(Self::new(db))
    }

    pub fn db(&self) -> &DatabaseConnection {
        &self.db
    }
}

pub async fn run_migrations(db: &sea_orm::DatabaseConnection) -> Result<(), sea_orm::DbErr> {
    initialization::open(db).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::ConnectionTrait;

    #[tokio::test]
    async fn file_backed_sqlite_connections_have_a_five_second_busy_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("busy-timeout.db");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            database_path.display().to_string().replace('\\', "/")
        );

        let db = connect_database(&database_url).await.unwrap();

        let row = db
            .query_one(sea_orm::Statement::from_string(
                sea_orm::DatabaseBackend::Sqlite,
                "PRAGMA busy_timeout",
            ))
            .await
            .unwrap()
            .expect("PRAGMA busy_timeout must return a row");
        let timeout_ms: i32 = row.try_get_by(0).unwrap();
        assert_eq!(
            timeout_ms, SQLITE_BUSY_TIMEOUT_MS,
            "file-backed SQLite connections must wait instead of failing with `database is locked`"
        );
    }

    #[test]
    fn busy_timeout_is_only_applied_to_sqlite_urls() {
        assert!(is_sqlite_url("sqlite:///data/ipfs-s3.db"));
        assert!(is_sqlite_url("sqlite::memory:"));
        assert!(!is_sqlite_url("postgres://user:pw@localhost/ipfs_s3"));
        assert!(!is_sqlite_url("postgresql://user:pw@localhost/ipfs_s3"));
    }

    #[tokio::test]
    async fn test_migration_runs() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        run_migrations(&db).await.unwrap();
        let rows = db
            .query_one(sea_orm::Statement::from_sql_and_values(
                sea_orm::DatabaseBackend::Sqlite,
                "SELECT GROUP_CONCAT(name, ',') FROM (\
                 SELECT name FROM sqlite_master WHERE type = 'table' AND name IN (\
                      'buckets', 'objects', 'multipart_uploads', 'multipart_parts', \
                       'object_tags', 'pin_refs', 'pin_resources', 'import_job_requests', \
                       'import_jobs', 'import_destinations', \
                       'import_prefix_claims', 'import_job_targets', 'import_job_results', \
                        'object_versions', 'bucket_lifecycle_configs', 'lifecycle_actions', \
                        'bucket_cors_configs', 'physical_residencies', 'version_residencies', \
                        'residency_references', 'residency_backfill', 'lifecycle_transitions'\
                 ) ORDER BY name)",
                [],
            ))
            .await
            .unwrap()
            .unwrap();
        let names: String = rows.try_get_by(0).unwrap();
        let table_names: std::collections::BTreeSet<_> = names.split(',').collect();
        let expected: std::collections::BTreeSet<_> = [
            "buckets",
            "objects",
            "multipart_uploads",
            "multipart_parts",
            "object_tags",
            "pin_refs",
            "pin_resources",
            "import_job_requests",
            "import_jobs",
            "import_destinations",
            "import_prefix_claims",
            "import_job_targets",
            "import_job_results",
            "object_versions",
            "bucket_lifecycle_configs",
            "lifecycle_actions",
            "bucket_cors_configs",
            "physical_residencies",
            "version_residencies",
            "residency_references",
            "residency_backfill",
            "lifecycle_transitions",
        ]
        .into_iter()
        .collect();
        assert_eq!(table_names, expected);
    }

    #[tokio::test]
    async fn test_multipart_upload_and_object_extension_columns_exist() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        run_migrations(&db).await.unwrap();

        let rows = db
            .query_all(sea_orm::Statement::from_sql_and_values(
                sea_orm::DatabaseBackend::Sqlite,
                "PRAGMA table_info(multipart_uploads)",
                [],
            ))
            .await
            .unwrap();

        let names: Vec<String> = rows
            .iter()
            .map(|row| row.try_get::<String>("", "name").unwrap())
            .collect();

        assert!(
            names.contains(&"decompress_zip_target".to_string()),
            "multipart_uploads must persist the decompression target prefix"
        );
        assert!(
            names.contains(&"decompress_zip_result".to_string()),
            "multipart_uploads must persist whether Complete returns DecompressZipResult XML"
        );
        assert!(
            names.contains(&"sse_c_key_fingerprint".to_string()),
            "multipart_uploads must persist the SSE-C key fingerprint"
        );
        assert!(
            names.contains(&"tags_json".to_string()),
            "multipart_uploads must persist object tags as JSON"
        );

        let object_rows = db
            .query_all(sea_orm::Statement::from_sql_and_values(
                sea_orm::DatabaseBackend::Sqlite,
                "PRAGMA table_info(objects)",
                [],
            ))
            .await
            .unwrap();
        let object_names: Vec<String> = object_rows
            .iter()
            .map(|row| row.try_get::<String>("", "name").unwrap())
            .collect();
        assert!(
            object_names.contains(&"sse_c_key_fingerprint".to_string()),
            "objects must persist the SSE-C key fingerprint"
        );
    }
}
