use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};

use crate::error::{AppError, AppResult};

pub async fn database_now<C: ConnectionTrait>(db: &C) -> AppResult<DateTime<Utc>> {
    let backend = db.get_database_backend();
    let sql = database_now_sql(backend)
        .ok_or_else(|| AppError::Internal("lifecycle requires SQLite or PostgreSQL".to_owned()))?;
    let row = db
        .query_one(Statement::from_string(backend, sql))
        .await?
        .ok_or_else(|| AppError::Internal("database clock returned no row".to_owned()))?;
    row.try_get("", "now")
        .map_err(|_| AppError::Internal("database clock result is invalid".to_owned()))
}

fn database_now_sql(backend: DatabaseBackend) -> Option<&'static str> {
    match backend {
        DatabaseBackend::Postgres => Some("SELECT clock_timestamp() AS now"),
        DatabaseBackend::Sqlite => Some("SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now') AS now"),
        DatabaseBackend::MySql => None,
    }
}
