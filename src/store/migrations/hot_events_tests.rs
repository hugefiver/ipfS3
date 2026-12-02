use sea_orm::{ConnectionTrait, Database, DatabaseConnection, Statement, TransactionTrait};

#[path = "../../../tests/support/baseline_postgres.rs"]
mod postgres;

async fn exec(db: &impl ConnectionTrait, sql: &str) {
    db.execute_unprepared(sql).await.unwrap();
}

async fn assert_candidates(db: &impl ConnectionTrait, expected: &[&str]) {
    let rows = db
        .query_all(Statement::from_string(
            db.get_database_backend(),
            "SELECT bucket,cid FROM hot_unpin_candidates ORDER BY bucket,cid",
        ))
        .await
        .unwrap();
    let mut actual: Vec<_> = rows
        .into_iter()
        .map(|r| {
            assert_eq!(r.try_get::<String>("", "bucket").unwrap(), "on");
            r.try_get::<String>("", "cid").unwrap()
        })
        .collect();
    actual.sort_unstable();
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

async fn object_and_multipart(db: &DatabaseConnection) {
    exec(db, "INSERT INTO objects(id,bucket,key,cid,size,etag) VALUES
        ('object','on','key','version',0,'etag'), ('disabled','off','key','disabled',0,'etag');
        INSERT INTO object_versions(id,bucket,key,kind,object_id,sequence,is_latest,lifecycle_age_started_at,created_at,updated_at)
          VALUES('version','on','key','object','object',1,TRUE,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('upload','new','on','archive'), ('off-upload','off-new','off','archive');
        INSERT INTO multipart_parts(upload_id,part_number,cid,size,etag) VALUES
        ('upload',1,'replaced',0,'etag'), ('upload',2,'removed',0,'etag'), ('upload',3,'cascade',0,'etag'),
        ('upload',4,'cascade',0,'etag'), ('off-upload',1,'disabled-part',0,'etag')").await;
    exec(
        db,
        "UPDATE objects SET is_latest=FALSE WHERE id='object';
        UPDATE multipart_parts SET size=1 WHERE upload_id='upload' AND part_number=1",
    )
    .await;
    assert_candidates(db, &[]).await;

    let tx = db.begin().await.unwrap();
    exec(
        &tx,
        "DELETE FROM multipart_uploads WHERE upload_id='upload'",
    )
    .await;
    assert_candidates(&tx, &["cascade", "removed", "replaced"]).await;
    tx.rollback().await.unwrap();
    assert_candidates(db, &[]).await;

    exec(
        db,
        "DELETE FROM object_versions WHERE id='version';
        UPDATE multipart_parts SET cid='replacement' WHERE upload_id='upload' AND part_number=1;
        DELETE FROM multipart_parts WHERE upload_id='upload' AND part_number=2;
        DELETE FROM objects WHERE id='disabled'",
    )
    .await;
    assert_candidates(db, &["version", "replaced", "removed"]).await;
    exec(
        db,
        "DELETE FROM objects WHERE id='object'; DELETE FROM multipart_uploads",
    )
    .await;
    assert_candidates(
        db,
        &["version", "replaced", "removed", "replacement", "cascade"],
    )
    .await;
}

async fn zip_and_import(db: &DatabaseConnection) {
    exec(db, "INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at) VALUES
        ('direct','owner','direct','direct','fingerprint','on','archive','direct','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
        ('abort','owner','direct','abort','fingerprint','on','abort','abort','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
        ('job','owner','import','job','fingerprint','on','import','job','{\"legacy_input_metadata\":{\"cid\":\"staged\"}}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
        ('mpu','owner','mpu','mpu','fingerprint','on','mpu','mpu','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at) VALUES
          ('direct','entry','out/entry','v1-entry',2,CURRENT_TIMESTAMP),
          ('abort','entry','out/abort','v1-abort',2,CURRENT_TIMESTAMP),
          ('job','entry','out/import','v1-import',2,CURRENT_TIMESTAMP),
          ('mpu','entry','out/mpu','v1-mpu',2,CURRENT_TIMESTAMP);
        INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('mpu','object','on','mpu');
        INSERT INTO zip_mpu_replays(batch_id,request_fingerprint,request_contract,prepared_archive_cid)
          VALUES('mpu','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','{}','mpu-archive');
        INSERT INTO import_destinations(bucket,key,generation,updated_at) VALUES ('on','abort',1,CURRENT_TIMESTAMP);
        INSERT INTO standard_mutation_leases(bucket,key,mutation_id,generation,lease_until) VALUES ('on','abort','abort',1,'2100-01-01T00:00:00Z');
        INSERT INTO zip_v2_executions(id,owner,source,token,request_fingerprint,request_contract,bucket,source_key,captured_options,input_sha256,input_art_cid,input_art_size,state,created_at,updated_at)
          VALUES('v2','owner','direct','v2','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','{}','on','v2','{}',
            'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','v2-input',9,'admitted',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO zip_v2_manifest(batch_id,path,object_key,cid,size,created_at) VALUES ('v2','entry','out/v2','v2-entry',2,CURRENT_TIMESTAMP);
        INSERT INTO import_jobs(id,bucket,key,source_type,request_fingerprint,state,phase,attempts,next_attempt_at,providers_observed,pin_nodes_processed,pin_bytes_processed,downloaded_bytes,ipfs_add_bytes,entries_processed,entries_succeeded,entries_failed,decompressed_bytes,created_at,updated_at)
          VALUES('job','on','import','cid','fingerprint','queued','queued',0,CURRENT_TIMESTAMP,0,0,0,0,0,0,0,0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO import_job_requests(job_id,source_value,metadata_json,tags_json) VALUES ('job','import-source','{}','[]')").await;
    exec(
        db,
        "UPDATE import_jobs SET state='running' WHERE id='job';
        UPDATE zip_v2_executions SET updated_at=CURRENT_TIMESTAMP WHERE id='v2'",
    )
    .await;
    assert_candidates(db, &[]).await;
    exec(db, "UPDATE zip_batches SET state='published',terminal_result='{\"archive_cid\":\"v1-archive\"}' WHERE id='direct';
        UPDATE standard_mutation_leases SET mutation_id='successor' WHERE mutation_id='abort';
        UPDATE zip_v2_executions SET state='fenced',terminal_result='fenced' WHERE id='v2';
        UPDATE import_jobs SET state='failed' WHERE id='job';
        DELETE FROM multipart_uploads WHERE upload_id='mpu'").await;
    assert_candidates(
        db,
        &[
            "v1-entry",
            "v1-archive",
            "v1-abort",
            "v1-import",
            "staged",
            "v2-entry",
            "v2-input",
            "mpu-archive",
            "v1-mpu",
        ],
    )
    .await;
}

async fn tiers_pins_and_roots(db: &DatabaseConnection) {
    exec(db, "INSERT INTO objects(id,bucket,key,cid,size,etag) VALUES ('owner-object','on','key','tiered',0,'etag');
        INSERT INTO object_versions(id,bucket,key,kind,object_id,sequence,is_latest,lifecycle_age_started_at,created_at,updated_at)
          VALUES('retained','on','key','object','owner-object',1,TRUE,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO physical_residencies(tier,cid,verification_state,created_at,updated_at) VALUES
          ('hot','tiered','pending',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP), ('cold','tiered','pending',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO version_residencies(version_row_id,object_id,primary_tier,storage_class,cid,revision,created_at,updated_at)
          VALUES('retained','owner-object','hot','STANDARD','tiered',1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO residency_references(owner_kind,owner_id,reason,version_row_id,object_id,tier,cid,created_at) VALUES
          ('transition','hot-hold','transition_cleanup_hold','retained','owner-object','hot','tiered',CURRENT_TIMESTAMP),
          ('transition','cold-hold','transition_staging','retained','owner-object','cold','tiered',CURRENT_TIMESTAMP);
        INSERT INTO pin_resources(provider,cid,source_cid,logical_size,status) VALUES
          ('remote','canonical','original-pin-target',0,'accepted'), ('remote','other-canonical','cascade-pin-target',0,'pending');
        INSERT INTO pin_refs(owner_object_id,provider,cid,source,policy_id,content_mode,expires_at) VALUES
          ('owner-object','remote','canonical','manual','policy','decompressed',0),
          ('owner-object','remote','other-canonical','manual','policy','decompressed',0);
        INSERT INTO directory_roots(bucket,prefix,version,cid) VALUES ('on','prefix','version','directory-before');
        INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at)
          VALUES('roots','owner','direct','roots','fingerprint','on','roots','roots','{}',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO zip_root_builds(batch_id,revision,epoch,worker,lease_until,status,created_at,updated_at)
          VALUES('roots',1,1,'worker',CURRENT_TIMESTAMP,'verified',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
        INSERT INTO zip_root_references(batch_id,revision,epoch,node_identity,tier,cid,created_at,updated_at) VALUES
          ('roots',1,1,'node','hot','root-release',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
          ('roots',1,1,'node','hot','root-replace',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
          ('roots',1,1,'node','cold','cold-root',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)").await;
    exec(db, "UPDATE pin_refs SET expires_at=100;
        DELETE FROM residency_references WHERE tier='cold';
        UPDATE directory_roots SET cid=cid;
        UPDATE zip_root_references SET logical_released_at='2026-01-01T00:00:00Z' WHERE tier='cold'").await;
    assert_candidates(db, &[]).await;
    exec(
        db,
        "UPDATE version_residencies SET primary_tier='cold',storage_class='STANDARD_IA'",
    )
    .await;
    assert_candidates(db, &["tiered"]).await;
    // A still-held candidate was deferred; an actual release should make it due again.
    exec(db, "UPDATE hot_unpin_candidates SET available_at=2000000000 WHERE cid='tiered'; DELETE FROM residency_references WHERE owner_id='hot-hold';
        DELETE FROM pin_refs WHERE cid='canonical'; DELETE FROM pin_resources WHERE cid='other-canonical';
        UPDATE directory_roots SET cid='directory-after'; DELETE FROM directory_roots;
        UPDATE zip_root_references SET logical_released_at='2026-01-01T00:00:00Z' WHERE cid='root-release';
        UPDATE zip_root_references SET cid='root-new' WHERE cid='root-replace';
        DELETE FROM zip_root_references").await;
    let due = db
        .query_one(Statement::from_string(
            db.get_database_backend(),
            "SELECT available_at FROM hot_unpin_candidates WHERE cid='tiered'",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(due.try_get::<i64>("", "available_at").unwrap(), 0);
    assert_candidates(
        db,
        &[
            "tiered",
            "original-pin-target",
            "cascade-pin-target",
            "directory-before",
            "directory-after",
            "root-release",
            "root-replace",
            "root-new",
        ],
    )
    .await;
}

async fn exercise(db: DatabaseConnection) {
    crate::store::run_migrations(&db).await.unwrap();
    exec(
        &db,
        "INSERT INTO buckets(name) VALUES ('on'), ('off');
        INSERT INTO hot_unpin_buckets(bucket) VALUES ('on')",
    )
    .await;
    object_and_multipart(&db).await;
    exec(&db, "DELETE FROM hot_unpin_candidates").await;
    zip_and_import(&db).await;
    exec(&db, "DELETE FROM hot_unpin_candidates").await;
    tiers_pins_and_roots(&db).await;
}

#[tokio::test]
async fn sqlite_gateway_releases_enqueue_candidates() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    exec(&db, "PRAGMA foreign_keys=ON").await;
    exercise(db).await;
}

#[tokio::test]
#[ignore = "requires an isolated IPFS_S3_TEST_POSTGRES_URL"]
async fn postgres_gateway_releases_enqueue_candidates() {
    postgres::with_schema(exercise).await;
}
