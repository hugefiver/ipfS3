use chrono::{DateTime, Utc};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, FromQueryResult, Statement,
    TransactionTrait,
};
use serde::Serialize;

use crate::error::{AppError, AppResult, WRITE_PRECONDITION_FAILED};

#[derive(Debug, Serialize, FromQueryResult)]
pub(crate) struct Outcome {
    pub operation: String,
    pub source: Option<String>,
    pub status: String,
    pub at: DateTime<Utc>,
}

async fn installed(db: &DatabaseConnection) -> AppResult<bool> {
    let backend = db.get_database_backend();
    let sql = if backend == DatabaseBackend::Postgres {
        "SELECT 1 WHERE to_regclass('recovery_outcomes') IS NOT NULL"
    } else {
        "SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='recovery_outcomes'"
    };
    Ok(db
        .query_one(Statement::from_string(backend, sql))
        .await?
        .is_some())
}

pub(crate) async fn last(
    db: &DatabaseConnection,
    version_row_id: &str,
) -> AppResult<Option<Outcome>> {
    if !installed(db).await? {
        return Ok(None);
    }
    Ok(Outcome::find_by_statement(Statement::from_sql_and_values(
        db.get_database_backend(),
        "SELECT operation,source,status,at FROM recovery_outcomes WHERE version_row_id=$1",
        [version_row_id.into()],
    ))
    .one(db)
    .await?)
}

pub(crate) async fn record(
    db: &DatabaseConnection,
    version_row_id: &str,
    operation: &str,
    source: Option<&str>,
    status: &str,
) -> AppResult<Outcome> {
    let backend = db.get_database_backend();
    if !installed(db).await? {
        let tx = db.begin().await?;
        let time_type = if backend == DatabaseBackend::Postgres {
            tx.execute_unprepared("SELECT pg_advisory_xact_lock(1229997651,1395879239)")
                .await?;
            "TIMESTAMPTZ"
        } else {
            "TIMESTAMP"
        };
        tx.execute_unprepared(&format!(
            "CREATE TABLE IF NOT EXISTS recovery_outcomes (
                version_row_id TEXT PRIMARY KEY NOT NULL REFERENCES object_versions(id) ON DELETE CASCADE,
                operation TEXT NOT NULL, source TEXT, status TEXT NOT NULL, at {time_type} NOT NULL
            )"
        )).await?;
        tx.commit().await?;
    }
    Outcome::find_by_statement(Statement::from_sql_and_values(
        backend,
        "INSERT INTO recovery_outcomes(version_row_id,operation,source,status,at)
         SELECT $1,$2,$3,$4,$5 FROM object_versions WHERE id=$1
         ON CONFLICT(version_row_id) DO UPDATE SET operation=excluded.operation,
            source=excluded.source,status=excluded.status,at=excluded.at
         RETURNING operation,source,status,at",
        [
            version_row_id.into(),
            operation.into(),
            source.into(),
            status.into(),
            Utc::now().into(),
        ],
    ))
    .one(db)
    .await?
    .ok_or_else(|| AppError::InvalidArgument(WRITE_PRECONDITION_FAILED.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{bucket, run_migrations};

    #[tokio::test]
    async fn latest_outcome_follows_the_immutable_version() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        run_migrations(&db).await.unwrap();
        bucket::create(&db, "bucket", None).await.unwrap();
        db.execute_unprepared(
            "INSERT INTO objects(id,bucket,key,cid,size,etag) VALUES ('obj','bucket','key','cid',1,'cid');
             INSERT INTO object_versions(id,bucket,key,kind,object_id,sequence,is_latest,
                lifecycle_age_started_at,created_at,updated_at)
             VALUES ('v','bucket','key','object','obj',1,TRUE,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)"
        ).await.unwrap();

        assert!(last(&db, "v").await.unwrap().is_none());
        assert!(!installed(&db).await.unwrap());
        record(&db, "v", "repair", Some("cold"), "success")
            .await
            .unwrap();
        assert_eq!(
            last(&db, "v").await.unwrap().unwrap().source.as_deref(),
            Some("cold")
        );
        let result = record(&db, "v", "promote", None, "failed").await.unwrap();
        let stored = last(&db, "v").await.unwrap().unwrap();
        assert_eq!(stored.operation, "promote");
        assert_eq!(stored.status, "failed");
        assert!(stored.source.is_none());
        assert_eq!(stored.at, result.at);

        db.execute_unprepared("DELETE FROM object_versions WHERE id='v'")
            .await
            .unwrap();
        assert!(last(&db, "v").await.unwrap().is_none());
        assert!(matches!(
            record(&db, "v", "repair", None, "failed").await,
            Err(AppError::InvalidArgument(_))
        ));
    }
}
