use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, DatabaseTransaction, Statement,
};

use crate::error::AppResult;

const MAX_ATTEMPTS: i32 = 8;
// The Kubo control request has a five-minute deadline.
const LEASE_SECONDS: i64 = 330;

pub(crate) async fn enqueue(txn: &DatabaseTransaction, cids: &[&str]) -> AppResult<()> {
    let backend = txn.get_database_backend();
    let (source, value) = match cids {
        [] => return Ok(()),
        [cid] => ("VALUES ($1)", (*cid).to_owned()),
        many => {
            let source = if backend == DatabaseBackend::Postgres {
                "SELECT DISTINCT value FROM jsonb_array_elements_text($1::text::jsonb) ORDER BY value"
            } else {
                "SELECT DISTINCT value FROM json_each($1) WHERE TRUE ORDER BY value"
            };
            (
                source,
                serde_json::to_string(many).expect("CID strings serialize"),
            )
        }
    };
    txn.execute(Statement::from_sql_and_values(
        backend,
        format!("INSERT INTO primary_pins(cid) {source} ON CONFLICT (cid) DO UPDATE
         SET state='pending', attempts=0, available_at=0 WHERE primary_pins.state IN ('released','failed')"),
        [value.into()],
    ))
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;

/// Fence older worker claims after a synchronous recursive pin confirmation.
pub(super) async fn confirm(tx: &DatabaseTransaction, cid: &str) -> AppResult<()> {
    tx.execute(Statement::from_sql_and_values(
        tx.get_database_backend(),
        "UPDATE primary_pins SET state='pinned', attempts=0, available_at=0, generation=generation+1
         WHERE cid=$1 AND state<>'pinned'",
        [cid.into()],
    ))
    .await?;
    Ok(())
}

#[derive(sea_orm::FromQueryResult)]
pub(crate) struct Claim {
    pub cid: String,
    generation: i64,
    attempts: i32,
    pub state: String,
}

pub(crate) async fn claim(db: &DatabaseConnection, limit: i64, now: i64) -> AppResult<Vec<Claim>> {
    use sea_orm::FromQueryResult;
    let backend = db.get_database_backend();
    let lock = if backend == DatabaseBackend::Postgres {
        "FOR UPDATE SKIP LOCKED"
    } else {
        ""
    };
    let sql = format!(
        "UPDATE primary_pins SET
        state=CASE WHEN attempts >= $1 THEN 'failed' ELSE 'claimed' END,
        attempts=CASE WHEN attempts >= $1 THEN attempts ELSE attempts+1 END,
        generation=generation+1, available_at=$2
        WHERE cid IN (SELECT cid FROM primary_pins WHERE state IN ('pending','claimed')
                      AND available_at <= $3 ORDER BY available_at,cid LIMIT $4 {lock})
        RETURNING cid, generation, attempts, state"
    );
    let rows = db
        .query_all(Statement::from_sql_and_values(
            backend,
            sql,
            [
                MAX_ATTEMPTS.into(),
                (now + LEASE_SECONDS).into(),
                now.into(),
                limit.into(),
            ],
        ))
        .await?;
    rows.iter()
        .map(|row| Ok(Claim::from_query_result(row, "")?))
        .collect()
}

pub(crate) async fn settle(
    db: &DatabaseConnection,
    claim: &Claim,
    pinned: bool,
    now: i64,
) -> AppResult<()> {
    let (state, due) = if pinned {
        ("pinned", 0)
    } else if claim.attempts >= MAX_ATTEMPTS {
        ("failed", 0)
    } else {
        ("pending", now + (1 << (claim.attempts - 1)))
    };
    use sea_orm::TransactionTrait;
    let statement = Statement::from_sql_and_values(
        db.get_database_backend(),
        "UPDATE primary_pins SET state=$1, available_at=$2 WHERE cid=$3 AND generation=$4 AND state='claimed'",
        [
            state.into(),
            due.into(),
            claim.cid.as_str().into(),
            claim.generation.into(),
        ],
    );
    if pinned {
        let tx = db.begin().await?;
        if tx.execute(statement).await?.rows_affected() == 1 {
            super::hot_unpin::confirm_repin(&tx, &claim.cid).await?;
        }
        tx.commit().await?;
    } else {
        db.execute(statement).await?;
    }
    Ok(())
}
