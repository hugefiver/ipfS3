use ipfs_s3_gateway::{config::Config, state::AppState, store};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement};

#[path = "support/baseline_postgres.rs"]
mod postgres;

fn configuration(url: &str) -> Config {
    let mut config: Config = toml::from_str("").unwrap();
    config.storage.database_url = url.to_owned();
    config.crypto.master_key = "7".repeat(64);
    config.kubo.rpc_url = "http://127.0.0.1:1".into();
    config
}

async fn concurrent_open(url: &str) {
    let config = configuration(url);
    let (first, second) = tokio::join!(AppState::new(&config), AppState::new(&config));
    let first = first.unwrap();
    let second = second.unwrap();
    store::bucket::create(first.store.db(), "shared-initialization", None)
        .await
        .unwrap();
    let db = second.store.db();
    let count = db
        .query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT COUNT(*) AS n FROM seaql_migrations",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count.try_get::<i64>("", "n").unwrap(), 1);
    assert!(
        store::bucket::exists(db, "shared-initialization")
            .await
            .unwrap()
    );
    second.store.db().clone().close().await.unwrap();
    first.store.db().clone().close().await.unwrap();
}

async fn partial_schema_refusal(url: &str) {
    let db = store::connect_database(url).await.unwrap();
    db.execute_unprepared("CREATE TABLE sqliteX(id TEXT PRIMARY KEY, marker TEXT NOT NULL); INSERT INTO sqliteX VALUES ('existing-object','preserve-existing-content')").await.unwrap();
    assert!(AppState::new(&configuration(url)).await.is_err());
    let sql = match db.get_database_backend() {
        DatabaseBackend::Sqlite => "SELECT name FROM sqlite_schema WHERE type='table'",
        DatabaseBackend::Postgres => {
            "SELECT table_name AS name FROM information_schema.tables WHERE table_schema=current_schema()"
        }
        _ => unreachable!(),
    };
    let tables = db
        .query_all(Statement::from_string(db.get_database_backend(), sql))
        .await
        .unwrap();
    assert_eq!(tables.len(), 1);
    let row = db
        .query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT marker FROM sqliteX WHERE id='existing-object'",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.try_get::<String>("", "marker").unwrap(),
        "preserve-existing-content"
    );
    db.close().await.unwrap();
}

fn sqlite_url(dir: &tempfile::TempDir) -> String {
    format!(
        "sqlite://{}?mode=rwc",
        dir.path()
            .join("db.sqlite")
            .to_string_lossy()
            .replace('\\', "/")
    )
}

async fn schema_url(db: &DatabaseConnection) -> url::Url {
    let row = db
        .query_one(Statement::from_string(
            DatabaseBackend::Postgres,
            "SELECT current_schema() AS name",
        ))
        .await
        .unwrap()
        .unwrap();
    let schema: String = row.try_get("", "name").unwrap();
    let mut url = url::Url::parse(&std::env::var("IPFS_S3_TEST_POSTGRES_URL").unwrap()).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    url
}

#[tokio::test]
async fn sqlite_concurrent_appstate_initializes_once() {
    let directory = tempfile::tempdir().unwrap();
    concurrent_open(&sqlite_url(&directory)).await;
}

#[tokio::test]
async fn sqlite_upgrade_command_checks_existing_layout_without_writes() {
    let directory = tempfile::tempdir().unwrap();
    let url = sqlite_url(&directory);
    let check = |url: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_ipfs-s3-gateway"))
            .current_dir(directory.path())
            .env_clear()
            .env("IPFS_S3_DATABASE_URL", url)
            .arg("--upgrade-database")
            .output()
            .unwrap()
            .status
            .success()
    };
    assert!(!check(&url));
    assert!(!directory.path().join("db.sqlite").exists());
    let db = store::connect_database(&url).await.unwrap();
    assert!(!check(&url));
    store::initialization::open(&db).await.unwrap();
    store::bucket::create(&db, "existing", None).await.unwrap();
    db.execute_unprepared("UPDATE seaql_migrations SET applied_at=7; INSERT INTO seaql_migrations VALUES ('m20261203_000001_repo_maintenance',3)").await.unwrap();
    assert!(check(&url.replace("mode=rwc", "mode=ro")));
    store::initialization::open(&db).await.unwrap();
    let dates = db
        .query_all(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT applied_at FROM seaql_migrations ORDER BY version",
        ))
        .await
        .unwrap();
    assert_eq!(
        dates
            .iter()
            .map(|row| row.try_get::<i64>("", "applied_at").unwrap())
            .collect::<Vec<_>>(),
        [3, 7]
    );
    db.execute_unprepared("DELETE FROM seaql_migrations WHERE applied_at=7")
        .await
        .unwrap();
    assert!(!check(&url));
    assert!(store::initialization::open(&db).await.is_err());
    assert!(store::bucket::exists(&db, "existing").await.unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_appstate_preserves_unknown_partial_schema() {
    let directory = tempfile::tempdir().unwrap();
    partial_schema_refusal(&sqlite_url(&directory)).await;
}

#[tokio::test]
#[ignore = "requires isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_concurrent_appstate_initializes_once() {
    postgres::with_schema(
        |db| async move { concurrent_open(schema_url(&db).await.as_str()).await },
    )
    .await;
}

#[tokio::test]
#[ignore = "requires isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_appstate_preserves_unknown_partial_schema() {
    postgres::with_schema(|db| async move {
        let url = schema_url(&db).await;
        for (create, drop) in [
            (
                "CREATE SEQUENCE existing_sequence",
                "DROP SEQUENCE existing_sequence",
            ),
            (
                "CREATE TYPE existing_enum AS ENUM ('ready')",
                "DROP TYPE existing_enum",
            ),
        ] {
            db.execute_unprepared(create).await.unwrap();
            assert!(AppState::new(&configuration(url.as_str())).await.is_err());
            db.execute_unprepared(drop).await.unwrap();
        }
        partial_schema_refusal(url.as_str()).await
    })
    .await;
}
