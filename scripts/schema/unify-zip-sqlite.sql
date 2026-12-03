.bail on
-- Stop writers and take a restorable backup. Open the existing database with mode=rw.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TEMP TABLE zip_guard (
    source_version INTEGER CHECK (source_version),
    supported_dependencies INTEGER CHECK (supported_dependencies),
    supported_table_columns INTEGER CHECK (supported_table_columns),
    consistent_execution_identity INTEGER CHECK (consistent_execution_identity),
    consistent_manifest INTEGER CHECK (consistent_manifest),
    valid_foreign_keys INTEGER CHECK (valid_foreign_keys)
);
INSERT OR ROLLBACK INTO zip_guard(source_version)
SELECT max(version) IS 'm20261204_000003_inline_config' FROM main.seaql_migrations;

INSERT OR ROLLBACK INTO zip_guard(supported_dependencies)
SELECT NOT EXISTS (
    SELECT 1 FROM main.sqlite_schema WHERE sql IS NOT NULL AND (
        (type IN ('index','trigger') AND tbl_name COLLATE NOCASE IN
            ('zip_v2_executions','zip_v2_manifest','zip_v2_targets','zip_v2_import_requests','zip_v2_mpu_intakes')
         AND name NOT IN ('uq_zip_v2_intent','idx_zip_v2_recovery','hot_v2_artifact','hot_unpin_zip_v2_finish',
                          'hot_reprotect_zip_v2_executions_i','hot_reprotect_zip_v2_executions_u',
                          'uq_zip_v2_manifest_output','hot_v2_manifest','hot_reprotect_zip_v2_manifest_i',
                          'uq_zip_v2_import_token','idx_zip_v2_import_pending','hot_v2_import_source','hot_reprotect_zip_v2_import_requests_i',
                          'zip_v2_import_legacy_conflict'))
        OR (type='trigger' AND tbl_name COLLATE NOCASE IN ('zip_batches','zip_manifest_entries')
            AND name NOT IN ('hot_reprotect_zip_manifest_entries_i','hot_unpin_zip_publish','hot_unpin_zip_staging_replace',
                             'hot_unpin_zip_batch_root_delete','hot_unpin_zip_batch_root_change'))
        OR (type IN ('trigger','view')
            AND name NOT IN ('hot_unpin_zip_v2_finish','hot_reprotect_zip_v2_executions_i','hot_reprotect_zip_v2_executions_u',
                             'hot_reprotect_zip_v2_manifest_i','hot_reprotect_zip_v2_import_requests_i',
                             'zip_v2_import_legacy_conflict','zip_v2_legacy_import_conflict','zip_v2_legacy_import_update_conflict')
            AND (instr(lower(sql),'zip_v2_executions') OR instr(lower(sql),'zip_v2_manifest') OR instr(lower(sql),'zip_v2_targets')
                 OR instr(lower(sql),'zip_v2_import_requests') OR instr(lower(sql),'zip_v2_mpu_intakes'))))
    UNION ALL
    SELECT 1 FROM main.sqlite_schema s, pragma_foreign_key_list(s.name,'main') fk
    WHERE s.type='table' AND fk."table" COLLATE NOCASE IN
        ('zip_v2_executions','zip_v2_manifest','zip_v2_targets','zip_v2_import_requests','zip_v2_mpu_intakes')
      AND NOT ((s.name='zip_v2_manifest' AND fk."table"='zip_v2_executions' AND fk."from"='batch_id' AND fk."to"='id')
            OR (s.name='zip_v2_targets' AND fk."table"='zip_v2_manifest'
                AND (fk."from",fk."to") IN (('batch_id','batch_id'),('object_key','object_key')))
            OR (s.name='zip_v2_import_requests' AND fk."table"='zip_v2_executions' AND fk."from"='batch_id' AND fk."to"='id')
            OR (s.name='zip_v2_mpu_intakes' AND fk."table"='zip_v2_executions' AND fk."from"='execution_id' AND fk."to"='id'))
    UNION ALL
    SELECT 1 FROM main.sqlite_schema s, pragma_foreign_key_list(s.name,'main') fk
    WHERE s.type='table' AND fk."table" COLLATE NOCASE='zip_batches'
    GROUP BY s.name,fk.id HAVING count(*)=3 AND sum(fk."to" COLLATE NOCASE IN ('owner','source','token'))=3
);

INSERT OR ROLLBACK INTO zip_guard(supported_table_columns)
WITH source_tables(name,columns,auto_indexes) AS (
    VALUES
    ('zip_v2_executions','["id","owner","source","token","request_fingerprint","request_contract","bucket","source_key","captured_options","input_sha256","input_art_cid","input_art_size","state","epoch","worker","lease_until","terminal_result","created_at","updated_at"]',1),
    ('zip_v2_manifest','["batch_id","path","object_key","cid","size","error_code","created_at"]',1),
    ('zip_v2_targets','["batch_id","object_key","mutation_id","expected_generation","epoch"]',1),
    ('zip_v2_import_requests','["batch_id","owner","bucket","source_key","client_token","prefix","source_descriptor","expected_sha256","request_contract","job_state","receipt_metadata"]',1),
    ('zip_v2_mpu_intakes','["original_upload_id","active_upload_id","execution_id","owner","token","bucket","archive_key","target_prefix","request_fingerprint","captured_options","captured_config","created_at","part_contract","response_xml","response_headers"]',4)
)
SELECT NOT EXISTS (
    SELECT 1 FROM source_tables s JOIN pragma_table_list p ON p.schema='main' AND p.name=s.name
    WHERE p.ncol<>json_array_length(s.columns) OR p.wr<>0 OR p.strict<>0
       OR EXISTS (SELECT 1 FROM pragma_table_xinfo(s.name,'main') c
                  WHERE c.hidden<>0 OR c.name NOT IN (SELECT value FROM json_each(s.columns)))
       OR (SELECT count(*) FROM pragma_index_list(s.name,'main') WHERE origin IN ('pk','u'))<>s.auto_indexes
);

INSERT OR ROLLBACK INTO zip_guard(supported_dependencies)
WITH expected_fk(child,parent,src,dst,seq,on_update,on_delete,match_type) AS (
    VALUES
    ('zip_v2_manifest','zip_v2_executions','batch_id','id',0,'NO ACTION','RESTRICT','NONE'),
    ('zip_v2_targets','zip_v2_manifest','batch_id','batch_id',0,'NO ACTION','RESTRICT','NONE'),
    ('zip_v2_targets','zip_v2_manifest','object_key','object_key',1,'NO ACTION','RESTRICT','NONE'),
    ('zip_v2_import_requests','zip_v2_executions','batch_id','id',0,'NO ACTION','RESTRICT','NONE'),
    ('zip_v2_mpu_intakes','zip_v2_executions','execution_id','id',0,'NO ACTION','RESTRICT','NONE'),
    ('zip_v2_mpu_intakes','multipart_uploads','active_upload_id','upload_id',0,'NO ACTION','SET NULL','NONE')
), source_fk AS (
    SELECT s.name,fk."table",fk."from",fk."to",fk.seq,fk.on_update,fk.on_delete,fk.match
    FROM main.sqlite_schema s, pragma_foreign_key_list(s.name,'main') fk
    WHERE s.type='table' AND s.name IN ('zip_v2_executions','zip_v2_manifest','zip_v2_targets','zip_v2_import_requests','zip_v2_mpu_intakes')
)
SELECT (SELECT count(*) FROM source_fk)=(SELECT count(*) FROM expected_fk)
   AND NOT EXISTS (SELECT * FROM expected_fk EXCEPT SELECT * FROM source_fk);

INSERT OR ROLLBACK INTO zip_guard(consistent_execution_identity)
SELECT NOT EXISTS (SELECT 1 FROM main.zip_batches b JOIN main.zip_v2_executions x ON x.id=b.id
                   WHERE b.fingerprint<>'pending'
                      OR (b.input_identity<>'pending' AND b.input_identity NOT GLOB 'zip-v2-source-gen:*')
                      OR (b.owner,b.source,b.token,b.bucket,b.archive_key,b.captured_options)
                         IS NOT (x.owner,x.source,x.token,x.bucket,x.source_key,x.captured_options));
INSERT OR ROLLBACK INTO zip_guard(consistent_manifest)
SELECT NOT EXISTS (
    SELECT 1 FROM main.zip_v2_manifest x JOIN main.zip_batches b ON b.id=x.batch_id
    LEFT JOIN main.zip_manifest_entries m ON m.batch_id=x.batch_id AND m.path=x.path
    WHERE m.batch_id IS NULL OR (m.object_key,m.cid,m.size,m.error_code) IS NOT (x.object_key,x.cid,x.size,x.error_code)
    UNION ALL
    SELECT 1 FROM main.zip_manifest_entries m JOIN main.zip_v2_executions x ON x.id=m.batch_id
    LEFT JOIN main.zip_v2_manifest v ON v.batch_id=m.batch_id AND v.path=m.path WHERE v.batch_id IS NULL
);

ALTER TABLE main.zip_batches ADD COLUMN execution_id TEXT CONSTRAINT ck_zip_batch_execution_id CHECK (execution_id=id);
ALTER TABLE main.zip_batches ADD COLUMN v2_state TEXT;
ALTER TABLE main.zip_batches ADD COLUMN v2_terminal_result TEXT;
ALTER TABLE main.zip_batches ADD COLUMN v2_created_at TIMESTAMP;
ALTER TABLE main.zip_batches ADD COLUMN v2_updated_at TIMESTAMP;
ALTER TABLE main.zip_batches ADD COLUMN request_fingerprint TEXT;
ALTER TABLE main.zip_batches ADD COLUMN request_contract TEXT;
ALTER TABLE main.zip_batches ADD COLUMN input_sha256 TEXT;
ALTER TABLE main.zip_batches ADD COLUMN input_art_cid TEXT;
ALTER TABLE main.zip_batches ADD COLUMN input_art_size BIGINT;
ALTER TABLE main.zip_batches ADD COLUMN epoch BIGINT;
ALTER TABLE main.zip_batches ADD COLUMN worker TEXT;
ALTER TABLE main.zip_batches ADD COLUMN lease_until TIMESTAMP;
ALTER TABLE main.zip_batches ADD COLUMN root_attached BOOLEAN NOT NULL DEFAULT TRUE
    CONSTRAINT ck_zip_batch_root_attached CHECK (root_attached OR execution_id IS NOT NULL)
    CONSTRAINT ck_zip_batch_v2_presence CHECK (
        (execution_id IS NULL AND v2_state IS NULL AND v2_terminal_result IS NULL
         AND v2_created_at IS NULL AND v2_updated_at IS NULL AND request_fingerprint IS NULL AND request_contract IS NULL
         AND input_sha256 IS NULL AND input_art_cid IS NULL AND input_art_size IS NULL
         AND epoch IS NULL AND worker IS NULL AND lease_until IS NULL)
        OR (execution_id IS NOT NULL AND v2_state IS NOT NULL AND v2_created_at IS NOT NULL AND v2_updated_at IS NOT NULL
            AND request_fingerprint IS NOT NULL AND request_contract IS NOT NULL AND epoch IS NOT NULL))
    CONSTRAINT ck_zip_v2_identity CHECK (execution_id IS NULL OR
        (length(request_fingerprint)=64 AND request_fingerprint NOT GLOB '*[^0-9a-f]*' AND length(request_contract)>0))
    CONSTRAINT ck_zip_v2_input CHECK (
        (input_sha256 IS NULL AND input_art_cid IS NULL AND input_art_size IS NULL)
        OR (input_sha256 IS NOT NULL AND length(input_sha256)=64 AND input_sha256 NOT GLOB '*[^0-9a-f]*'
            AND input_art_cid IS NOT NULL AND length(input_art_cid)>0 AND input_art_size IS NOT NULL AND input_art_size>=0))
    CONSTRAINT ck_zip_v2_state CHECK (execution_id IS NULL OR
        (v2_state IN ('pending','admitted','completed','fenced') AND (v2_state IN ('pending','fenced') OR input_sha256 IS NOT NULL)
         AND ((v2_state IN ('pending','admitted') AND v2_terminal_result IS NULL)
              OR (v2_state IN ('completed','fenced') AND v2_terminal_result IS NOT NULL AND length(v2_terminal_result)>0))))
    CONSTRAINT ck_zip_v2_lease CHECK (execution_id IS NULL OR
        (epoch>=0 AND ((epoch=0 AND worker IS NULL AND lease_until IS NULL)
                      OR (epoch>0 AND worker IS NOT NULL AND length(worker)>0 AND lease_until IS NOT NULL))));
CREATE UNIQUE INDEX main.zip_batches_execution_id_key ON zip_batches(execution_id);
ALTER TABLE main.zip_manifest_entries ADD COLUMN execution_id TEXT REFERENCES zip_batches(execution_id) ON DELETE RESTRICT;
ALTER TABLE main.zip_manifest_entries ADD COLUMN v2_created_at TIMESTAMP
    CONSTRAINT ck_zip_manifest_execution CHECK ((execution_id IS NOT NULL AND execution_id=batch_id AND v2_created_at IS NOT NULL)
                                               OR (execution_id IS NULL AND v2_created_at IS NULL));
-- The v2 table still owns the old index name until the child FKs are rebuilt.
CREATE UNIQUE INDEX main.zip_manifest_entries_execution_id_object_key_key ON zip_manifest_entries(execution_id,object_key);

DROP INDEX main.uq_zip_batch_intent;
CREATE UNIQUE INDEX main.uq_zip_batch_intent ON zip_batches(owner,source,token) WHERE root_attached;

INSERT INTO main.zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at,
                             execution_id,v2_state,v2_terminal_result,v2_created_at,v2_updated_at,request_fingerprint,request_contract,
                             input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until,root_attached)
SELECT id,owner,source,token,'pending',bucket,source_key,'pending',captured_options,created_at,updated_at,
       id,state,terminal_result,created_at,updated_at,request_fingerprint,request_contract,
       input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until,FALSE
FROM main.zip_v2_executions x WHERE NOT EXISTS (SELECT 1 FROM main.zip_batches b WHERE b.id=x.id);
UPDATE main.zip_batches AS b SET (execution_id,v2_state,v2_terminal_result,v2_created_at,v2_updated_at,request_fingerprint,request_contract,
                                 input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until)=
    (x.id,x.state,x.terminal_result,x.created_at,x.updated_at,x.request_fingerprint,x.request_contract,
     x.input_sha256,x.input_art_cid,x.input_art_size,x.epoch,x.worker,x.lease_until)
FROM main.zip_v2_executions x WHERE b.id=x.id AND b.root_attached;

UPDATE main.zip_manifest_entries AS m SET (execution_id,v2_created_at)=(x.batch_id,x.created_at)
FROM main.zip_v2_manifest x WHERE m.batch_id=x.batch_id AND m.path=x.path;
-- These are old references, so copying them must not re-arm a released pin.
DROP TRIGGER main.hot_reprotect_zip_manifest_entries_i;
INSERT INTO main.zip_manifest_entries(batch_id,path,object_key,cid,size,error_code,created_at,execution_id,v2_created_at)
SELECT batch_id,path,object_key,cid,size,error_code,created_at,batch_id,created_at
FROM main.zip_v2_manifest x WHERE NOT EXISTS (SELECT 1 FROM main.zip_manifest_entries m WHERE m.batch_id=x.batch_id AND m.path=x.path);
CREATE TRIGGER main.hot_reprotect_zip_manifest_entries_i AFTER INSERT ON zip_manifest_entries BEGIN
    UPDATE primary_pins SET state='pending',attempts=0,available_at=0,generation=generation+1
    WHERE state IN ('released','failed') AND cid=NEW.cid;
END;

CREATE TABLE main.unify_zip_v2_targets (
    batch_id TEXT NOT NULL, object_key TEXT NOT NULL, mutation_id TEXT NOT NULL, expected_generation BIGINT NOT NULL, epoch BIGINT NOT NULL,
    PRIMARY KEY(batch_id,object_key),
    CONSTRAINT ck_zip_v2_target_guard CHECK(length(object_key)>0 AND length(mutation_id)>0 AND expected_generation>=0 AND epoch>0),
    CONSTRAINT fk_zip_v2_target_manifest FOREIGN KEY(batch_id,object_key) REFERENCES zip_manifest_entries(execution_id,object_key) ON DELETE RESTRICT
);
CREATE TABLE main.unify_zip_v2_import_requests (
    batch_id TEXT PRIMARY KEY NOT NULL REFERENCES zip_batches(execution_id) ON DELETE RESTRICT,
    owner TEXT NOT NULL, bucket TEXT NOT NULL, source_key TEXT NOT NULL, client_token TEXT NOT NULL, prefix TEXT NOT NULL,
    source_descriptor TEXT NOT NULL, expected_sha256 TEXT, request_contract TEXT NOT NULL, job_state TEXT NOT NULL DEFAULT 'pending', receipt_metadata TEXT,
    CHECK(length(owner)>0 AND length(bucket)>0 AND length(source_key)>0 AND length(client_token)>0 AND length(prefix)>0
          AND length(source_descriptor)>0 AND length(request_contract)>0),
    CHECK(expected_sha256 IS NULL OR (length(expected_sha256)=64 AND expected_sha256 NOT GLOB '*[^0-9a-f]*')),
    CHECK(job_state IN ('pending','failed','ready')),
    CHECK((job_state='pending' AND receipt_metadata IS NULL) OR job_state<>'pending')
);
CREATE TABLE main.unify_zip_v2_mpu_intakes (
    original_upload_id TEXT PRIMARY KEY NOT NULL, active_upload_id TEXT UNIQUE REFERENCES multipart_uploads(upload_id) ON DELETE SET NULL,
    execution_id TEXT NOT NULL UNIQUE REFERENCES zip_batches(execution_id) ON DELETE RESTRICT,
    owner TEXT NOT NULL, token TEXT NOT NULL, bucket TEXT NOT NULL, archive_key TEXT NOT NULL, target_prefix TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL, captured_options TEXT NOT NULL, captured_config TEXT NOT NULL, created_at TIMESTAMP NOT NULL,
    part_contract TEXT, response_xml TEXT, response_headers TEXT,
    CONSTRAINT ck_zip_v2_mpu_identity CHECK(length(original_upload_id)>0 AND length(execution_id)>0 AND length(owner)>0
        AND length(token)>0 AND length(bucket)>0 AND length(archive_key)>0 AND length(target_prefix)>0
        AND length(request_fingerprint)=64 AND length(captured_options)>0 AND length(captured_config)>0),
    CONSTRAINT ck_zip_v2_mpu_active CHECK(active_upload_id IS NULL OR active_upload_id=original_upload_id),
    CONSTRAINT uq_zip_v2_mpu_owner_token UNIQUE(owner,token),
    CONSTRAINT ck_zip_v2_mpu_receipt CHECK((part_contract IS NULL AND response_xml IS NULL AND response_headers IS NULL)
        OR (part_contract IS NOT NULL AND length(part_contract)>0 AND ((response_xml IS NULL AND response_headers IS NULL)
            OR (response_xml IS NOT NULL AND length(response_xml)>0 AND response_headers IS NOT NULL AND length(response_headers)>0))))
);

INSERT INTO main.unify_zip_v2_targets(rowid,batch_id,object_key,mutation_id,expected_generation,epoch)
SELECT rowid,batch_id,object_key,mutation_id,expected_generation,epoch FROM main.zip_v2_targets;
INSERT INTO main.unify_zip_v2_import_requests(rowid,batch_id,owner,bucket,source_key,client_token,prefix,source_descriptor,
                                             expected_sha256,request_contract,job_state,receipt_metadata)
SELECT rowid,batch_id,owner,bucket,source_key,client_token,prefix,source_descriptor,
       expected_sha256,request_contract,job_state,receipt_metadata FROM main.zip_v2_import_requests;
INSERT INTO main.unify_zip_v2_mpu_intakes(rowid,original_upload_id,active_upload_id,execution_id,owner,token,bucket,archive_key,target_prefix,
                                          request_fingerprint,captured_options,captured_config,created_at,part_contract,response_xml,response_headers)
SELECT rowid,original_upload_id,active_upload_id,execution_id,owner,token,bucket,archive_key,target_prefix,request_fingerprint,
       captured_options,captured_config,created_at,part_contract,response_xml,response_headers FROM main.zip_v2_mpu_intakes;
DROP TABLE main.zip_v2_targets;
DROP TABLE main.zip_v2_import_requests;
DROP TABLE main.zip_v2_mpu_intakes;
DROP TABLE main.zip_v2_manifest;
DROP TABLE main.zip_v2_executions;
-- The untouched import-job triggers refer to the original table name during the swap.
PRAGMA legacy_alter_table = ON;
ALTER TABLE main.unify_zip_v2_targets RENAME TO zip_v2_targets;
ALTER TABLE main.unify_zip_v2_import_requests RENAME TO zip_v2_import_requests;
ALTER TABLE main.unify_zip_v2_mpu_intakes RENAME TO zip_v2_mpu_intakes;
PRAGMA legacy_alter_table = OFF;
CREATE TRIGGER main.zip_v2_import_legacy_conflict BEFORE INSERT ON zip_v2_import_requests
WHEN EXISTS (SELECT 1 FROM import_jobs WHERE bucket=NEW.bucket AND key=NEW.source_key AND client_token=NEW.client_token) BEGIN
    SELECT RAISE(ABORT,'zip_v2_import_token_conflict');
END;
CREATE UNIQUE INDEX main.uq_zip_v2_import_token ON zip_v2_import_requests(owner,client_token);
CREATE INDEX main.idx_zip_v2_import_pending ON zip_v2_import_requests(job_state,batch_id);
CREATE INDEX main.hot_v2_import_source ON zip_v2_import_requests(source_descriptor);
CREATE TRIGGER main.hot_reprotect_zip_v2_import_requests_i AFTER INSERT ON zip_v2_import_requests BEGIN
    UPDATE primary_pins SET state='pending',attempts=0,available_at=0,generation=generation+1
    WHERE state IN ('released','failed') AND cid IN (
        SELECT CASE WHEN json_valid(NEW.source_descriptor) THEN
            CASE WHEN json_extract(NEW.source_descriptor,'$[0]')='cid' THEN json_extract(NEW.source_descriptor,'$[1]') END END);
END;

CREATE UNIQUE INDEX main.uq_zip_v2_intent ON zip_batches(owner,source,token) WHERE execution_id IS NOT NULL;
CREATE INDEX main.idx_zip_v2_recovery ON zip_batches(v2_state,lease_until,execution_id);
CREATE INDEX main.hot_v2_artifact ON zip_batches(input_art_cid);
CREATE TRIGGER main.hot_unpin_zip_v2_finish AFTER UPDATE OF v2_state ON zip_batches
WHEN OLD.v2_state IN ('pending','admitted') AND NEW.v2_state IN ('completed','fenced') BEGIN
    INSERT INTO hot_unpin_candidates(bucket,cid)
    SELECT DISTINCT b.bucket,lost.cid FROM hot_unpin_buckets b JOIN (
        SELECT OLD.bucket AS bucket,OLD.input_art_cid AS cid
        UNION ALL SELECT OLD.bucket,e.cid FROM zip_manifest_entries e
        WHERE e.execution_id=OLD.execution_id AND (NEW.v2_state='fenced' OR e.version_row_id IS NULL)
    ) lost ON lost.bucket=b.bucket
    WHERE lost.cid<>'' ORDER BY b.bucket,lost.cid ON CONFLICT(bucket,cid) DO UPDATE
    SET available_at=0 WHERE hot_unpin_candidates.available_at<>0 AND NOT EXISTS
        (SELECT 1 FROM hot_unpin_receipts r WHERE r.cid=excluded.cid);
END;
CREATE TRIGGER main.hot_reprotect_zip_batches_i AFTER INSERT ON zip_batches BEGIN
    UPDATE primary_pins SET state='pending',attempts=0,available_at=0,generation=generation+1
    WHERE state IN ('released','failed') AND cid=NEW.input_art_cid;
END;
CREATE TRIGGER main.hot_reprotect_zip_batches_u AFTER UPDATE OF input_art_cid ON zip_batches BEGIN
    UPDATE primary_pins SET state='pending',attempts=0,available_at=0,generation=generation+1
    WHERE state IN ('released','failed') AND cid=NEW.input_art_cid;
END;

CREATE VIEW main.zip_v2_executions AS WITH v2 AS (
    SELECT execution_id AS id,owner,source,token,request_fingerprint,request_contract,bucket,archive_key AS source_key,
           captured_options,input_sha256,input_art_cid,input_art_size,v2_state AS state,epoch,worker,lease_until,
           v2_terminal_result AS terminal_result,v2_created_at AS created_at,v2_updated_at AS updated_at
    FROM zip_batches WHERE execution_id IS NOT NULL
) SELECT * FROM v2;
CREATE VIEW main.zip_v2_manifest AS WITH v2 AS (
    SELECT batch_id,path,object_key,cid,size,error_code,v2_created_at AS created_at
    FROM zip_manifest_entries WHERE execution_id IS NOT NULL
) SELECT * FROM v2;

INSERT OR ROLLBACK INTO zip_guard(valid_foreign_keys)
SELECT NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check('zip_manifest_entries','main')
                   UNION ALL SELECT 1 FROM pragma_foreign_key_check('zip_v2_targets','main')
                   UNION ALL SELECT 1 FROM pragma_foreign_key_check('zip_v2_import_requests','main')
                   UNION ALL SELECT 1 FROM pragma_foreign_key_check('zip_v2_mpu_intakes','main'));
DROP TABLE temp.zip_guard;
INSERT INTO main.seaql_migrations(version,applied_at) VALUES ('m20261204_000004_zip_store',unixepoch());
COMMIT;
