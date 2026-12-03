use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DatabaseTransaction};

use super::stmt;
use crate::{
    error::{AppError, AppResult},
    pinning::config::ProviderLimitMap,
    store::hot_unpin,
};

pub(super) async fn advance(
    tx: &DatabaseTransaction,
    provider: &str,
    cid: &str,
    limits: Option<&ProviderLimitMap>,
    now: DateTime<Utc>,
) -> AppResult<()> {
    let groups = tx
        .query_all(stmt(
            tx,
            "SELECT DISTINCT remaining_providers,logical_size,COALESCE(source_cid,cid) AS source_cid
             FROM pin_refs JOIN pin_resources USING (provider,cid)
             WHERE provider=$1 AND cid=$2 AND expires_at>$3 AND remaining_providers!='[]'",
            vec![provider.into(), cid.into(), now.timestamp_micros().into()],
        ))
        .await?;
    let mut acquired_sources = BTreeSet::new();
    for row in groups {
        let previous: String = row.try_get("", "remaining_providers")?;
        let candidates: Vec<String> = serde_json::from_str(&previous)
            .map_err(|_| AppError::Database("invalid remaining pin providers".into()))?;
        let mut destination = provider;
        let mut remaining = "[]".to_owned();
        let original_source: String = row.try_get("", "source_cid")?;
        let mut next_source = None;
        let size: i64 = row.try_get("", "logical_size")?;
        for (index, next) in candidates.iter().enumerate() {
            if let Some(limits) = limits
                && !limits.get(next).is_some_and(|route| {
                    route.enabled && route.max_pins > 0 && size <= route.max_bytes
                })
            {
                continue;
            }
            tx.execute(stmt(tx,&format!("INSERT INTO pin_resources(provider,cid,source_cid,logical_size,status,action,next_at)
                 SELECT $3,cid,COALESCE(source_cid,cid),logical_size,'waiting','submit',$4 FROM pin_resources WHERE provider=$1 AND cid=$2 {}",super::batch::ATTACH_RESOURCE),
                 vec![provider.into(),cid.into(),next.clone().into(),now.timestamp_micros().into()])).await?;
            let resource = tx
                .query_one(stmt(
                    tx,
                    "SELECT status,COALESCE(source_cid,cid) AS source_cid FROM pin_resources WHERE provider=$1 AND cid=$2",
                    vec![next.clone().into(), cid.into()],
                ))
                .await?
                .expect("candidate resource locked during settlement");
            if resource.try_get::<String>("", "status")? != "failed" {
                destination = next;
                let source: String = resource.try_get("", "source_cid")?;
                if source != original_source {
                    next_source = Some(source);
                }
                remaining = serde_json::to_string(&candidates[index + 1..])
                    .expect("provider names serialize as strings");
                break;
            }
        }
        let moved = tx.execute(stmt(tx,
            "UPDATE pin_refs SET provider=$5,remaining_providers=$6 WHERE provider=$1 AND cid=$2 AND expires_at>$3 AND remaining_providers=$4",
            vec![provider.into(),cid.into(),now.timestamp_micros().into(),previous.into(),destination.into(),remaining.into()],
        )).await?;
        if moved.rows_affected() != 0 {
            acquired_sources.extend(next_source);
        }
    }
    hot_unpin::reacquire(
        tx,
        &acquired_sources
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
    )
    .await
}
