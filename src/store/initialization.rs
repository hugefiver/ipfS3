//! Startup creates an empty database or opens the current layout without writes.
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, RuntimeErr, Statement};

use sqlx::Executor;

use super::migrations;
pub(crate) mod postgres;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaState {
    Empty,
    Current,
    UpgradeRequired,
}

fn required() -> DbErr {
    DbErr::Migration(
        "database schema is not current; for a supported older layout, stop all database writers, take a restorable backup, then run --upgrade-database with the gateway from commit bd6d731 before starting this version".into(),
    )
}

const SQLITE_OBJECTS: &str = "SELECT type='table' AND name='seaql_migrations' AS ledger
    FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY ledger DESC LIMIT 1";

pub async fn classify<C: ConnectionTrait>(db: &C) -> Result<SchemaState, DbErr> {
    let backend = db.get_database_backend();
    let (objects, version) = match backend {
        DatabaseBackend::Sqlite => (SQLITE_OBJECTS, "SELECT version FROM main.seaql_migrations ORDER BY version DESC LIMIT 1"),
        DatabaseBackend::Postgres => (
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.relnamespace=n.oid
                            AND c.relname='seaql_migrations' AND c.relkind IN ('r','p')) AS ledger
             FROM pg_catalog.pg_namespace n WHERE n.nspname=pg_catalog.current_schema()
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                           WHERE d.refclassid='pg_catalog.pg_namespace'::regclass AND d.refobjid=n.oid)",
            "SELECT version FROM seaql_migrations ORDER BY version DESC LIMIT 1",
        ),
        _ => return Err(DbErr::Migration("unsupported database".into())),
    };
    let Some(row) = db
        .query_one(Statement::from_string(backend, objects))
        .await?
    else {
        return Ok(SchemaState::Empty);
    };
    if row.try_get::<bool>("", "ledger")?
        && let Some(row) = db
            .query_one(Statement::from_string(backend, version))
            .await?
        && row.try_get::<String>("", "version")? == migrations::VERSION
    {
        return Ok(SchemaState::Current);
    }
    Ok(SchemaState::UpgradeRequired)
}

pub async fn open(db: &DatabaseConnection) -> Result<(), DbErr> {
    match classify(db).await? {
        SchemaState::Current => Ok(()),
        SchemaState::UpgradeRequired => Err(required()),
        SchemaState::Empty if db.get_database_backend() == DatabaseBackend::Postgres => {
            postgres::open(db).await
        }
        SchemaState::Empty => {
            let mut tx = db
                .get_sqlite_connection_pool()
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| DbErr::Exec(RuntimeErr::SqlxError(e)))?;
            if sqlx::query(SQLITE_OBJECTS)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| DbErr::Query(RuntimeErr::SqlxError(e)))?
                .is_some()
            {
                // A concurrent writer populated the database. Only the read path may proceed.
                tx.rollback()
                    .await
                    .map_err(|e| DbErr::Exec(RuntimeErr::SqlxError(e)))?;
                return upgrade_existing(db).await;
            }
            for sql in migrations::schema(false) {
                (&mut *tx)
                    .execute(sql.as_str())
                    .await
                    .map_err(|e| DbErr::Exec(RuntimeErr::SqlxError(e)))?;
            }
            tx.commit()
                .await
                .map_err(|e| DbErr::Exec(RuntimeErr::SqlxError(e)))
        }
    }
}

/// The compatibility command only confirms an existing current schema.
pub async fn upgrade_existing(db: &DatabaseConnection) -> Result<(), DbErr> {
    match classify(db).await? {
        SchemaState::Current => Ok(()),
        SchemaState::UpgradeRequired => Err(required()),
        SchemaState::Empty => Err(DbErr::Migration(
            "database is empty; start the gateway to initialize it".into(),
        )),
    }
}
