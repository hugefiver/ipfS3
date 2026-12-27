use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseTransaction, Statement, Value};

use crate::{error::AppResult, store::hot_unpin};

mod batch;
mod candidates;
mod claims;
mod dispatch;
mod dispatch_sql;
mod failover;
mod placement;
mod refs;
#[cfg(test)]
mod tests;

pub(crate) use candidates::{Candidate, MAX_CANDIDATES, candidate_page};
pub(crate) use claims::settle_dispatch;
pub use claims::{Action, Claim, Outcome, settle};
pub use dispatch::claim;
pub(crate) use dispatch::{BatchClaims, claim_batch};
pub use refs::{attach, attach_many, expire, manual, release_owner, replace_manual};

const OCCUPIED: &str = "status IN ('accepted','pending','unknown') OR handle IS NOT NULL";

fn stmt(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    let backend = db.get_database_backend();
    let sql = match backend {
        DatabaseBackend::Sqlite => sql.replace('$', "?"),
        _ => sql.to_owned(),
    };
    Statement::from_sql_and_values(backend, sql, values)
}

async fn sqlite_writer(tx: &DatabaseTransaction) -> AppResult<()> {
    // Acquire the write transaction before taking a SQLite read snapshot.
    if tx.get_database_backend() == DatabaseBackend::Sqlite {
        tx.execute_unprepared("UPDATE pin_resources SET next_at = 0 WHERE 0")
            .await?;
    }
    Ok(())
}

async fn lock_resource(tx: &DatabaseTransaction, provider: &str, cid: &str) -> AppResult<()> {
    if tx.get_database_backend() == DatabaseBackend::Postgres {
        tx.query_one(stmt(
            tx,
            "SELECT cid FROM pin_resources WHERE provider=$1 AND cid=$2 FOR UPDATE",
            vec![provider.into(), cid.into()],
        ))
        .await?;
    }
    Ok(())
}

const LIVE_REFS: &str =
    "EXISTS (SELECT 1 FROM pin_refs r WHERE r.provider=$1 AND r.cid=$2 AND r.expires_at>$3)";

async fn reconcile(
    tx: &DatabaseTransaction,
    provider: &str,
    cid: &str,
    now: DateTime<Utc>,
) -> AppResult<bool> {
    let key = vec![provider.into(), cid.into(), now.timestamp_micros().into()];
    let removable = format!(
        "p.provider=$1 AND p.cid=$2 AND p.claim_token IS NULL AND p.handle IS NULL AND p.status IN ('waiting','failed','pending') AND NOT {LIVE_REFS}"
    );
    hot_unpin::release_from(
        tx,
        &format!(
            "SELECT o.bucket,COALESCE(p.source_cid,p.cid) AS cid FROM pin_resources p
         JOIN pin_refs r USING (provider,cid) JOIN objects o ON o.id=r.owner_object_id
         WHERE {removable}"
        ),
        key.clone(),
    )
    .await?;
    tx.execute(stmt(
        tx,
        &format!("DELETE FROM pin_resources AS p WHERE {removable}"),
        key.clone(),
    ))
    .await?;
    let delete = tx.execute(stmt(tx, &format!("UPDATE pin_resources SET status=CASE WHEN status='accepted' THEN 'pending' ELSE 'failed' END,action='delete',attempt=0,next_at=$3 WHERE provider=$1 AND cid=$2 AND (status='accepted' OR (status='failed' AND action='submit' AND handle IS NOT NULL)) AND NOT {LIVE_REFS}"),key.clone())).await?;
    restore_live_demand(tx, key).await?;
    Ok(delete.rows_affected() != 0)
}

async fn restore_live_demand(tx: &DatabaseTransaction, key: Vec<Value>) -> AppResult<()> {
    // A delete already attempted may have succeeded despite a lost response.
    tx.execute(stmt(tx, &format!("UPDATE pin_resources SET
        status=CASE WHEN status='cleaned' THEN 'waiting' ELSE 'accepted' END,
        action=CASE WHEN status='cleaned' THEN 'submit' ELSE NULL END,
        next_at=CASE WHEN status='cleaned' THEN $3 ELSE 0 END
        WHERE provider=$1 AND cid=$2 AND (status='cleaned' OR (status='pending' AND action='delete' AND attempt=0 AND claim_token IS NULL)) AND {LIVE_REFS}"),key)).await?;
    Ok(())
}
