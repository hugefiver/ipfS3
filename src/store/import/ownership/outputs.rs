use super::*;
use crate::store::hot_unpin;

const CHUNK: usize = 800;

pub(super) struct Conflicts {
    jobs: BTreeSet<String>,
    anchors: Vec<String>,
}

/// Collect all owners before taking job locks so ordering spans SQL chunks.
pub(super) async fn conflicts(
    tx: &impl ConnectionTrait,
    bucket: &str,
    source: Option<&str>,
    keys: &BTreeSet<String>,
) -> AppResult<Conflicts> {
    if source.is_some_and(|key| keys.contains(key)) {
        return Err(AppError::StaleContentMutation);
    }
    let mut jobs = BTreeSet::new();
    for chunk in keys.iter().collect::<Vec<_>>().chunks(CHUNK) {
        jobs.extend(
            import_destination::Entity::find()
                .select_only()
                .column(import_destination::Column::OwnerJobId)
                .filter(import_destination::Column::Bucket.eq(bucket))
                .filter(import_destination::Column::Key.is_in(chunk.iter().copied()))
                .filter(import_destination::Column::OwnerJobId.is_not_null())
                .into_tuple::<String>()
                .all(tx)
                .await?,
        );
    }
    // The first key at or after a literal prefix is the only candidate we need.
    let overlaps = |prefix: &String| {
        keys.range::<String, _>(prefix..)
            .next()
            .is_some_and(|key| key.starts_with(prefix))
    };
    let claims = Statement::from_sql_and_values(
        tx.get_database_backend(),
        "SELECT c.job_id,c.prefix FROM import_prefix_claims c JOIN import_jobs j ON j.id=c.job_id
         WHERE c.bucket=$1 AND j.state IN ('queued','running')",
        [bucket.into()],
    );
    for row in tx.query_all(claims).await? {
        if overlaps(&row.try_get("", "prefix")?) {
            jobs.insert(row.try_get("", "job_id")?);
        }
    }
    if let Some(source) = source
        && !jobs.is_empty()
    {
        check_jobs_do_not_revoke_source(tx, bucket, source, &jobs).await?;
    }
    let mut anchors = Vec::new();
    for (key, prefix) in import_destination::Entity::find()
        .select_only()
        .columns([
            import_destination::Column::Key,
            import_destination::Column::MutationPrefix,
        ])
        .filter(import_destination::Column::Bucket.eq(bucket))
        .filter(import_destination::Column::MutationId.is_not_null())
        .filter(import_destination::Column::MutationPrefix.is_not_null())
        .into_tuple::<(String, String)>()
        .all(tx)
        .await?
    {
        let exact = keys.contains(&key);
        if !exact && !overlaps(&prefix) {
            continue;
        }
        if source.is_some_and(|s| s == key || s.starts_with(&prefix)) {
            return Err(AppError::StaleContentMutation);
        }
        if !exact {
            anchors.push(key);
        }
    }
    Ok(Conflicts { jobs, anchors })
}

/// The caller holds the bucket fence through publication. Only the generation
/// advance survives commit; no intermediate output token needs a lease.
pub(crate) async fn admit_zip_outputs_in_transaction(
    tx: &sea_orm::DatabaseTransaction,
    bucket: &str,
    source: Option<&str>,
    keys: &BTreeSet<String>,
    now: DateTime<Utc>,
) -> AppResult<()> {
    let Conflicts { jobs, anchors } = conflicts(tx, bucket, source, keys).await?;
    for job in jobs {
        supersede_job_with_destination_invalidation(tx, &job, None, now).await?;
    }
    let backend = tx.get_database_backend();
    let set = if backend == DatabaseBackend::Postgres {
        "SELECT value FROM jsonb_array_elements_text($2::text::jsonb)"
    } else {
        "SELECT value FROM json_each($2)"
    };
    let output = hot_unpin::zip_output_bucket(backend);
    let affected = keys.iter().chain(&anchors).collect::<Vec<_>>();
    for chunk in affected.chunks(CHUNK) {
        let values = vec![
            bucket.into(),
            serde_json::to_string(chunk).expect("keys serialize").into(),
        ];
        hot_unpin::release_from(tx, &format!(
            "SELECT {output} AS bucket,m.cid FROM standard_mutation_leases l JOIN zip_batches b
             ON b.id=l.mutation_id AND b.bucket=l.bucket AND b.archive_key=l.key
             JOIN zip_manifest_entries m ON m.batch_id=b.id
             WHERE l.bucket=$1 AND l.key IN ({set}) AND b.execution_id IS NULL AND b.source='direct' AND b.state='open'"), values.clone()).await?;
        tx.execute(Statement::from_sql_and_values(
            backend,
            format!("DELETE FROM standard_mutation_leases WHERE bucket=$1 AND key IN ({set})"),
            values,
        ))
        .await?;
    }
    for chunk in anchors.chunks(CHUNK) {
        import_destination::Entity::update_many()
            .col_expr(
                import_destination::Column::MutationId,
                Expr::value(Option::<String>::None),
            )
            .col_expr(
                import_destination::Column::MutationPrefix,
                Expr::value(Option::<String>::None),
            )
            .col_expr(import_destination::Column::UpdatedAt, Expr::value(now))
            .filter(import_destination::Column::Bucket.eq(bucket))
            .filter(import_destination::Column::Key.is_in(chunk))
            .exec(tx)
            .await?;
    }
    for chunk in affected[..keys.len()].chunks(CHUNK) {
        let changed = tx
            .execute(Statement::from_sql_and_values(
                backend,
                format!(
                    "WITH outputs AS (SELECT $1 AS bucket,value AS key FROM ({set}) AS keys)
                     INSERT INTO import_destinations(bucket,key,generation,updated_at)
                     SELECT bucket,key,1,$3 FROM outputs WHERE TRUE
                     ON CONFLICT(bucket,key) DO UPDATE SET generation=import_destinations.generation+1,
                     updated_at=excluded.updated_at,owner_job_id=NULL,mutation_id=NULL,mutation_prefix=NULL
                     WHERE import_destinations.generation < 9223372036854775807"
                ),
                [
                    bucket.into(),
                    serde_json::to_string(chunk).expect("keys serialize").into(),
                    now.into(),
                ],
            ))
            .await?;
        if changed.rows_affected() != chunk.len() as u64 {
            return Err(AppError::Internal(
                "import destination generation exhausted".into(),
            ));
        }
    }
    Ok(())
}
