use sea_orm::{ConnectionTrait, Database, DatabaseConnection};

use super::held;

async fn database() -> DatabaseConnection {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    crate::store::run_migrations(&db).await.unwrap();
    db.execute_unprepared("INSERT INTO buckets(name) VALUES ('first'),('second')")
        .await
        .unwrap();
    db
}

async fn assert_held(db: &DatabaseConnection, retained: &[&str], released: &[&str]) {
    let spellings = retained
        .iter()
        .chain(released)
        .map(|s| (*s).to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        held(db, &spellings).await.unwrap(),
        retained.iter().map(|s| (*s).to_owned()).collect(),
    );
}

#[tokio::test]
async fn active_object_versions_transition_and_backup_hold_globally() {
    let db = database().await;
    db.execute_unprepared(
        "INSERT INTO objects(id,bucket,key,cid,size,etag,is_latest) VALUES
            ('legacy','first','legacy','legacy-cid',1,'etag',TRUE),
            ('cold','first','cold','cold-cid',1,'etag',TRUE),
            ('shared-cold','first','shared','shared-cid',1,'etag',TRUE),
            ('shared-old','second','shared','shared-cid',1,'etag',FALSE),
            ('unverified','second','unverified','unverified-cid',1,'etag',TRUE);
         INSERT INTO object_versions(id,bucket,key,version_id,kind,object_id,sequence,is_latest,
            lifecycle_age_started_at,created_at,updated_at)
         SELECT id,bucket,key,id,'object',id,1,is_latest,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP
         FROM objects WHERE id<>'legacy';
         UPDATE object_versions SET storage_tier='cold' WHERE id IN ('cold','shared-cold','unverified');
         INSERT INTO objects(id,bucket,key,cid,size,etag,is_latest) VALUES
             ('deleted','first','deleted','deleted-cid',1,'etag',FALSE);
         INSERT INTO physical_residencies(tier,cid,verification_state,node_identity,verification_receipt,
            verified_at,created_at,updated_at) VALUES
            ('cold','cold-cid','verified','cold','receipt',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
            ('cold','shared-cid','verified','cold','receipt',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
            ('cold','unverified-cid','pending',NULL,NULL,NULL,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
            ('hot','cold-cid','pending',NULL,NULL,NULL,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
         INSERT INTO version_residencies(version_row_id,object_id,primary_tier,storage_class,cid,revision,created_at,updated_at)
         SELECT id,id,'cold','STANDARD_IA',cid,1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP FROM objects
         WHERE id IN ('cold','shared-cold','unverified');
         INSERT INTO lifecycle_actions(id,idempotency_key,bucket,object_key,config_revision,rule_id,action_kind,
            target_type,target_version_row_id,target_public_version_id,target_object_id,target_sequence,
            due_at,state,attempts,next_attempt_at,claim_epoch,lease_until,claimed_by,created_at,updated_at)
         VALUES ('action','action-key','first','cold',1,'rule','transition_current','version','cold','cold','cold',1,
            CURRENT_TIMESTAMP,'claimed',1,CURRENT_TIMESTAMP,1,'2999-01-01T00:00:00Z','worker',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
         INSERT INTO lifecycle_transitions(id,action_id,action_kind,bucket,object_key,config_revision,rule_id,
            target_version_row_id,target_public_version_id,target_object_id,target_sequence,source_tier,destination_tier,
            source_cid,destination_cid,source_residency_revision,expected_source_node_identity,
            expected_destination_node_identity,ownership_generation,checkpoint,created_at,updated_at)
         VALUES ('saga','action','transition_current','first','cold',1,'rule','cold','cold','cold',1,
            'hot','cold','cold-cid','cold-cid',1,'hot','cold',1,'prepare',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
         INSERT INTO pin_resources(provider,cid,source_cid,logical_size,status) VALUES
            ('remote','backup-cid','backup-original-cid',1,'waiting'),
            ('remote','expired-cid','expired-original-cid',1,'accepted'),
            ('remote','orphan-cid','orphan-original-cid',1,'waiting');
         INSERT INTO pin_refs(owner_object_id,provider,cid,source,policy_id,content_mode,expires_at) VALUES
            ('cold','remote','backup-cid','manual','policy','object',9223372036854775807),
            ('cold','remote','expired-cid','manual','policy','object',0);",
    )
    .await
    .unwrap();

    let unreleased = ["legacy-cid", "shared-cid", "unverified-cid"];
    assert_held(
        &db,
        &[
            unreleased[0],
            unreleased[1],
            unreleased[2],
            "cold-cid",
            "backup-cid",
            "backup-original-cid",
        ],
        &[
            "deleted-cid",
            "expired-cid",
            "expired-original-cid",
            "orphan-cid",
            "orphan-original-cid",
        ],
    )
    .await;
    db.execute_unprepared(
        "UPDATE lifecycle_transitions SET settlement_kind='cancelled',completed_at=CURRENT_TIMESTAMP;
         INSERT INTO residency_references(owner_kind,owner_id,reason,version_row_id,object_id,tier,cid,created_at)
         VALUES ('transition','cleanup','transition_cleanup_hold','cold','cold','hot','cold-cid',CURRENT_TIMESTAMP)",
    )
    .await
    .unwrap();
    assert_held(&db, &["cold-cid"], &[]).await;
    db.execute_unprepared("DELETE FROM residency_references WHERE owner_id='cleanup'")
        .await
        .unwrap();
    assert_held(&db, &["cold-cid"], &[]).await;
    db.execute_unprepared("DELETE FROM pin_refs WHERE cid='backup-cid'")
        .await
        .unwrap();
    assert_held(
        &db,
        &unreleased,
        &["cold-cid", "backup-cid", "backup-original-cid"],
    )
    .await;
}

#[tokio::test]
async fn a_page_returns_only_matching_spellings() {
    let db = database().await;
    db.execute_unprepared(
        "INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('upload','object','second','key');
         INSERT INTO multipart_parts(upload_id,part_number,cid,size,etag) VALUES ('upload',1,'part-cid',1,'etag');
         INSERT INTO primary_pins(cid,state) VALUES ('pinning','claimed'),('pending','pending'),('ack','pinned');",
    )
    .await
    .unwrap();
    let mut page: Vec<_> = (0..1200).map(|i| format!("unreferenced-{i}")).collect();
    page.extend(["part-cid", "part-cid", "pending", "pinning", "ack"].map(str::to_owned));
    assert_eq!(
        held(&db, &page).await.unwrap(),
        ["part-cid", "pending", "pinning"].map(str::to_owned).into()
    );
    assert!(held(&db, &[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn legacy_zip_holds_only_live_input_manifest_and_prepared_mpu_archive() {
    let db = database().await;
    db.execute_unprepared(
        r#"INSERT INTO import_jobs(id,bucket,key,source_type,request_fingerprint,state,phase,attempts,
             next_attempt_at,providers_observed,pin_nodes_processed,pin_bytes_processed,downloaded_bytes,
             ipfs_add_bytes,entries_processed,entries_succeeded,entries_failed,decompressed_bytes,created_at,updated_at,
             source_value,metadata_json,tags_json,decompress_prefix)
          SELECT id,'second',id,kind,'fp',state,'queued',0,CURRENT_TIMESTAMP,0,0,0,0,0,0,0,0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
             value,'{}','[]',prefix
          FROM (SELECT 'zip-import' AS id,'url' AS kind,'running' AS state,'url-value' AS value,'unpacked/' AS prefix UNION ALL
                SELECT 'cid-import','cid','queued','cid-job',NULL UNION ALL SELECT 'terminal-import','cid','failed','terminal-source',NULL);
          INSERT INTO multipart_uploads(upload_id,object_id,bucket,key) VALUES ('zip-mpu','unused','second','zip-mpu');
          INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,
              captured_options,manifest_prepared,created_at,updated_at)
          SELECT id,'owner',source,id,'fp','second',id,id,'{}',TRUE,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP
          FROM (SELECT 'zip-import' AS id,'import' AS source UNION ALL
                SELECT 'zip-mpu','mpu' UNION ALL SELECT 'dead-mpu','mpu' UNION ALL
                SELECT 'direct-live','direct' UNION ALL SELECT 'direct-stale','direct');
          UPDATE zip_batches SET legacy_input_proof_json='{"schema_version":1,"cid":"bound-input"}' WHERE id='zip-import';
          INSERT INTO import_destinations(bucket,key,generation,mutation_id,updated_at)
          VALUES ('second','direct-live',1,'direct-live',CURRENT_TIMESTAMP),('second','direct-stale',1,'direct-stale',CURRENT_TIMESTAMP);
          INSERT INTO standard_mutation_leases(bucket,key,mutation_id,generation,lease_until)
          VALUES ('second','direct-live','direct-live',1,'2999-01-01T00:00:00Z'),
                 ('second','direct-stale','direct-stale',1,'2000-01-01T00:00:00Z');
          INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at)
          SELECT id,'leaf','unpacked/leaf',id || '-leaf',1,CURRENT_TIMESTAMP FROM zip_batches;
          INSERT INTO zip_mpu_replays(batch_id,request_fingerprint,request_contract,prepared_archive_cid)
          VALUES ('zip-mpu',hex(zeroblob(32)),'[]','prepared-archive'),
                 ('dead-mpu',hex(zeroblob(32)),'[]','dead-archive');"#,
    )
    .await
    .unwrap();
    assert_held(
        &db,
        &[
            "bound-input",
            "cid-job",
            "zip-import-leaf",
            "prepared-archive",
            "zip-mpu-leaf",
            "direct-live-leaf",
        ],
        &[
            "url-value",
            "terminal-source",
            "dead-mpu-leaf",
            "dead-archive",
            "direct-stale-leaf",
            "zip-import",
            "zip-mpu",
        ],
    )
    .await;
    db.execute_unprepared(
        "UPDATE import_jobs SET state='failed' WHERE id='zip-import';
         DELETE FROM multipart_uploads WHERE upload_id='zip-mpu';",
    )
    .await
    .unwrap();
    assert_held(
        &db,
        &[],
        &[
            "bound-input",
            "zip-import-leaf",
            "prepared-archive",
            "zip-mpu-leaf",
        ],
    )
    .await;
}

#[tokio::test]
async fn v2_holds_bound_work_and_only_unbound_cid_sources() {
    let db = database().await;
    db.execute_unprepared(
        r#"INSERT INTO zip_batches(id,owner,source,token,request_fingerprint,request_contract,bucket,archive_key,
             captured_options,input_sha256,input_art_cid,input_art_size,v2_state,v2_terminal_result,created_at,updated_at,
             execution_id,v2_created_at,v2_updated_at,epoch,root_attached,fingerprint,input_identity)
          SELECT id,'owner',source,id,hex(zeroblob(32)),'[]','second',id,'{}',
             CASE WHEN cid IS NOT NULL THEN hex(zeroblob(32)) END,cid,
             CASE WHEN cid IS NOT NULL THEN 1 END,state,terminal,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
             id,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,0,FALSE,'pending','pending'
          FROM (SELECT 'cid' AS id,'import' AS source,'pending' AS state,NULL AS cid,NULL AS terminal UNION ALL
                SELECT 'url','import','pending',NULL,NULL UNION ALL
                SELECT 'rejected','import','pending',NULL,NULL UNION ALL
                SELECT 'bound','import','pending','bound-v2',NULL UNION ALL
                SELECT 'direct','direct','admitted','direct-input',NULL UNION ALL
                SELECT 'done','direct','completed','completed-input','{}' UNION ALL
                SELECT 'fenced','direct','fenced','fenced-input','{}');
          INSERT INTO zip_v2_import_requests(batch_id,owner,bucket,source_key,client_token,prefix,source_descriptor,request_contract,job_state)
          VALUES ('cid','owner','second','cid','cid','unpacked/','["cid","cid-descriptor"]','[]','pending'),
                 ('url','owner','second','url','url','unpacked/','["url","not-a-cid-descriptor"]','[]','pending'),
                 ('rejected','owner','second','rejected','rejected','unpacked/','["cid","failed-descriptor"]','[]','failed'),
                 ('bound','owner','second','bound','bound','unpacked/','["cid","replaced-descriptor"]','[]','pending');
          INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,created_at,execution_id,v2_created_at)
          SELECT id,'leaf','unpacked/leaf',id || '-leaf',1,CURRENT_TIMESTAMP,id,CURRENT_TIMESTAMP FROM zip_v2_executions
          WHERE state IN ('admitted','completed','fenced');"#,
    )
    .await
    .unwrap();
    assert_held(
        &db,
        &["cid-descriptor", "bound-v2", "direct-input", "direct-leaf"],
        &[
            "not-a-cid-descriptor",
            "failed-descriptor",
            "replaced-descriptor",
            "completed-input",
            "done-leaf",
            "fenced-input",
            "fenced-leaf",
        ],
    )
    .await;
}

#[tokio::test]
async fn root_snapshots_hold_until_release_or_recovery_is_terminal() {
    let db = database().await;
    db.execute_unprepared(
        r#"INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,
             captured_options,state,manifest_prepared,terminal_result,root_status,root_error_code,created_at,updated_at)
          SELECT id,'owner','direct',id,'fp','second',id,id,options,'published',TRUE,'{}','failed',reason,
              CURRENT_TIMESTAMP,CURRENT_TIMESTAMP
          FROM (SELECT 'retry' AS id,'network' AS reason,'{"root_enabled":true}' AS options UNION ALL
                SELECT 'unrecoverable','needs_attention','{"root_enabled":true}' UNION ALL
                SELECT 'disabled','network','{"root_enabled":false}');
          INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,version_row_id,created_at)
          SELECT id,'leaf','unpacked/leaf',id || '-leaf',1,id,CURRENT_TIMESTAMP FROM zip_batches;
          INSERT INTO zip_root_builds(batch_id,revision,epoch,worker,lease_until,status,created_at,updated_at)
          VALUES ('retry',1,1,'worker',CURRENT_TIMESTAMP,'intent',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
          INSERT INTO zip_root_references(batch_id,revision,epoch,node_identity,tier,cid,logical_released_at,created_at,updated_at)
          VALUES ('retry',1,1,'hot','hot','retained-root',NULL,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
                 ('retry',1,1,'hot','hot','released-root',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP),
                 ('retry',1,1,'cold','cold','cold-root',NULL,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
          INSERT INTO directory_roots(bucket,prefix,version,cid) VALUES
            ('second','unpacked/','old','old-directory'),('second','unpacked/','new','new-directory');"#,
    )
    .await
    .unwrap();
    assert_held(
        &db,
        &[
            "retry-leaf",
            "retained-root",
            "old-directory",
            "new-directory",
        ],
        &[
            "unrecoverable-leaf",
            "disabled-leaf",
            "released-root",
            "cold-root",
        ],
    )
    .await;
}
