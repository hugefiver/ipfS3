-- Stop writers and take a restorable backup. Run with psql -X -f against the active schema.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;
LOCK TABLE seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF (SELECT max(version) FROM seaql_migrations) IS DISTINCT FROM 'm20261204_000003_inline_config' THEN
        RAISE EXCEPTION 'Expected latest migration m20261204_000003_inline_config';
    END IF;
END $$;
LOCK TABLE zip_batches, zip_manifest_entries, zip_v2_executions, zip_v2_manifest,
    zip_v2_targets, zip_v2_import_requests, zip_v2_mpu_intakes IN ACCESS EXCLUSIVE MODE;

-- RESTRICT detects external dependencies. Check attached objects that DROP would discard implicitly.
DO $$
DECLARE
    t regclass; cols text[]; required text[]; checks text[]; indexes text[]; triggers text[]; extra text;
BEGIN
    FOR t, cols, required, checks, indexes, triggers IN VALUES
        ('zip_v2_executions'::regclass,
         ARRAY['id','owner','source','token','request_fingerprint','request_contract','bucket','source_key','captured_options',
               'input_sha256','input_art_cid','input_art_size','state','epoch','worker','lease_until','terminal_result','created_at','updated_at'],
         ARRAY['id','owner','source','token','request_fingerprint','request_contract','bucket','source_key','captured_options','state','epoch','created_at','updated_at'],
         ARRAY['ck_zip_v2_identity','ck_zip_v2_input','ck_zip_v2_state','ck_zip_v2_lease'],
         ARRAY['uq_zip_v2_intent','idx_zip_v2_recovery','hot_v2_artifact'], ARRAY['hot_unpin_zip_v2_finish','hot_reprotect_zip_v2_executions']),
        ('zip_v2_manifest'::regclass, ARRAY['batch_id','path','object_key','cid','size','error_code','created_at'],
         ARRAY['batch_id','path','created_at'], ARRAY['ck_zip_v2_manifest_path','ck_zip_v2_manifest_shape'],
         ARRAY['uq_zip_v2_manifest_output','hot_v2_manifest'], ARRAY['hot_reprotect_zip_v2_manifest'])
    LOOP
        IF EXISTS (SELECT FROM pg_attribute WHERE attrelid=t AND attnum>0 AND NOT attisdropped AND NOT attname=ANY(cols))
        OR EXISTS (SELECT FROM pg_class WHERE oid=t AND (relkind<>'r' OR relrowsecurity OR relforcerowsecurity OR relacl IS NOT NULL))
        OR EXISTS (SELECT FROM pg_attribute WHERE attrelid=t AND attacl IS NOT NULL)
        OR EXISTS (SELECT FROM pg_inherits WHERE inhrelid=t)
        OR EXISTS (SELECT FROM pg_description WHERE classoid='pg_class'::regclass AND objoid=t)
        THEN RAISE EXCEPTION 'Unmigrated schema extension on %', t; END IF;

        SELECT pg_describe_object(d.classid,d.objid,d.objsubid) INTO extra
        FROM pg_depend d
        WHERE d.refclassid='pg_class'::regclass AND d.refobjid=t AND d.deptype='a'
          AND NOT EXISTS (SELECT FROM pg_constraint c WHERE d.classid='pg_constraint'::regclass AND d.objid=c.oid AND c.conrelid=t AND (
              (c.contype='c' AND c.conname=ANY(checks)) OR
              (c.contype='p' AND c.conkey=ARRAY(SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname IN ('id','batch_id','path') ORDER BY attnum)) OR
              (c.contype='n' AND c.conkey[1] IN (SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname=ANY(required))) OR
              (c.contype='f' AND t='zip_v2_manifest'::regclass AND c.confrelid='zip_v2_executions'::regclass
               AND c.conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname='batch_id')]
               AND c.confkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=c.confrelid AND attname='id')]
               AND c.confdeltype='r' AND c.confupdtype='a' AND c.confmatchtype='s' AND NOT c.condeferrable)))
          AND NOT EXISTS (SELECT FROM pg_attrdef a JOIN pg_attribute x ON x.attrelid=a.adrelid AND x.attnum=a.adnum
              WHERE d.classid='pg_attrdef'::regclass AND d.objid=a.oid AND t='zip_v2_executions'::regclass
                AND a.adrelid=t AND x.attname IN ('state','epoch'))
          AND NOT EXISTS (SELECT FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
              WHERE d.classid='pg_class'::regclass AND d.objid=i.indexrelid AND i.indrelid=t AND c.relname=ANY(indexes))
          AND NOT EXISTS (SELECT FROM pg_trigger g WHERE d.classid='pg_trigger'::regclass AND d.objid=g.oid
              AND g.tgrelid=t AND g.tgname=ANY(triggers) AND g.tgenabled='O');
        IF FOUND THEN RAISE EXCEPTION 'Unmigrated dependency on %: %', t, extra; END IF;
    END LOOP;

    SELECT tgname INTO extra FROM pg_trigger
    WHERE tgrelid IN ('zip_batches'::regclass,'zip_manifest_entries'::regclass) AND NOT tgisinternal
      AND NOT ((tgrelid='zip_batches'::regclass AND tgname IN ('hot_unpin_zip_publish','hot_unpin_zip_staging_replace',
                    'hot_unpin_zip_batch_root_delete','hot_unpin_zip_batch_root_change'))
            OR (tgrelid='zip_manifest_entries'::regclass AND tgname='hot_reprotect_zip_manifest_entries' AND tgenabled='O'));
    IF FOUND THEN RAISE EXCEPTION 'Unmigrated ZIP write trigger: %', extra; END IF;
    IF EXISTS (SELECT FROM pg_rewrite WHERE ev_class IN ('zip_batches'::regclass,'zip_manifest_entries'::regclass)) THEN
        RAISE EXCEPTION 'Unmigrated ZIP rewrite rule';
    END IF;

    IF EXISTS (SELECT FROM zip_batches b JOIN zip_v2_executions x ON x.id=b.id
               WHERE b.fingerprint<>'pending'
                  OR (b.input_identity<>'pending' AND NOT starts_with(b.input_identity,'zip-v2-source-gen:'))
                  OR (b.owner,b.source,b.token,b.bucket,b.archive_key,b.captured_options)
                     IS DISTINCT FROM (x.owner,x.source,x.token,x.bucket,x.source_key,x.captured_options)) THEN
        RAISE EXCEPTION 'ZIP batch is not the matching v2 root';
    END IF;
    IF EXISTS (SELECT FROM zip_v2_manifest x JOIN zip_batches b ON b.id=x.batch_id
               LEFT JOIN zip_manifest_entries m ON m.batch_id=x.batch_id AND m.path=x.path
               WHERE m.batch_id IS NULL OR (m.object_key,m.cid,m.size,m.error_code) IS DISTINCT FROM (x.object_key,x.cid,x.size,x.error_code))
    OR EXISTS (SELECT FROM zip_manifest_entries m JOIN zip_v2_executions x ON x.id=m.batch_id
               LEFT JOIN zip_v2_manifest v ON v.batch_id=m.batch_id AND v.path=m.path WHERE v.batch_id IS NULL) THEN
        RAISE EXCEPTION 'ZIP canonical and v2 manifest entries differ';
    END IF;
END $$;

ALTER TABLE zip_batches
    ADD COLUMN execution_id TEXT UNIQUE,
    ADD COLUMN v2_state TEXT, ADD COLUMN v2_terminal_result TEXT,
    ADD COLUMN v2_created_at TIMESTAMPTZ, ADD COLUMN v2_updated_at TIMESTAMPTZ,
    ADD COLUMN request_fingerprint TEXT, ADD COLUMN request_contract TEXT,
    ADD COLUMN input_sha256 TEXT, ADD COLUMN input_art_cid TEXT, ADD COLUMN input_art_size BIGINT,
    ADD COLUMN epoch BIGINT, ADD COLUMN worker TEXT, ADD COLUMN lease_until TIMESTAMPTZ,
    ADD COLUMN root_attached BOOLEAN NOT NULL DEFAULT TRUE,
    ADD CONSTRAINT ck_zip_batch_execution_id CHECK (execution_id=id),
    ADD CONSTRAINT ck_zip_batch_root_attached CHECK (root_attached OR execution_id IS NOT NULL),
    ADD CONSTRAINT ck_zip_batch_v2_presence CHECK (
        (execution_id IS NULL AND v2_state IS NULL AND v2_terminal_result IS NULL
         AND v2_created_at IS NULL AND v2_updated_at IS NULL AND request_fingerprint IS NULL AND request_contract IS NULL
         AND input_sha256 IS NULL AND input_art_cid IS NULL AND input_art_size IS NULL
         AND epoch IS NULL AND worker IS NULL AND lease_until IS NULL)
        OR (execution_id IS NOT NULL AND v2_state IS NOT NULL AND v2_created_at IS NOT NULL AND v2_updated_at IS NOT NULL
            AND request_fingerprint IS NOT NULL AND request_contract IS NOT NULL AND epoch IS NOT NULL)),
    ADD CONSTRAINT ck_zip_v2_identity CHECK (execution_id IS NULL OR
        (length(request_fingerprint)=64 AND request_fingerprint ~ '^[0-9a-f]{64}$' AND length(request_contract)>0)),
    ADD CONSTRAINT ck_zip_v2_input CHECK (
        (input_sha256 IS NULL AND input_art_cid IS NULL AND input_art_size IS NULL)
        OR (input_sha256 IS NOT NULL AND length(input_sha256)=64 AND input_sha256 ~ '^[0-9a-f]{64}$'
            AND input_art_cid IS NOT NULL AND length(input_art_cid)>0 AND input_art_size IS NOT NULL AND input_art_size>=0)),
    ADD CONSTRAINT ck_zip_v2_state CHECK (execution_id IS NULL OR
        (v2_state IN ('pending','admitted','completed','fenced') AND (v2_state IN ('pending','fenced') OR input_sha256 IS NOT NULL)
         AND ((v2_state IN ('pending','admitted') AND v2_terminal_result IS NULL)
              OR (v2_state IN ('completed','fenced') AND v2_terminal_result IS NOT NULL AND length(v2_terminal_result)>0)))),
    ADD CONSTRAINT ck_zip_v2_lease CHECK (execution_id IS NULL OR
        (epoch>=0 AND ((epoch=0 AND worker IS NULL AND lease_until IS NULL)
                      OR (epoch>0 AND worker IS NOT NULL AND length(worker)>0 AND lease_until IS NOT NULL))));
ALTER TABLE zip_manifest_entries
    ADD COLUMN execution_id TEXT REFERENCES zip_batches(execution_id) ON DELETE RESTRICT,
    ADD COLUMN v2_created_at TIMESTAMPTZ,
    ADD CONSTRAINT ck_zip_manifest_execution CHECK ((execution_id IS NOT NULL AND execution_id=batch_id AND v2_created_at IS NOT NULL)
                                                   OR (execution_id IS NULL AND v2_created_at IS NULL)),
    ADD UNIQUE (execution_id,object_key);

DROP INDEX uq_zip_batch_intent RESTRICT;
CREATE UNIQUE INDEX uq_zip_batch_intent ON zip_batches(owner,source,token) WHERE root_attached;

INSERT INTO zip_batches(id,owner,source,token,fingerprint,bucket,archive_key,input_identity,captured_options,created_at,updated_at,
                        execution_id,v2_state,v2_terminal_result,v2_created_at,v2_updated_at,request_fingerprint,request_contract,
                        input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until,root_attached)
SELECT id,owner,source,token,'pending',bucket,source_key,'pending',captured_options,created_at,updated_at,
       id,state,terminal_result,created_at,updated_at,request_fingerprint,request_contract,
       input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until,FALSE
FROM zip_v2_executions x WHERE NOT EXISTS (SELECT FROM zip_batches b WHERE b.id=x.id);
UPDATE zip_batches b SET (execution_id,v2_state,v2_terminal_result,v2_created_at,v2_updated_at,request_fingerprint,request_contract,
                         input_sha256,input_art_cid,input_art_size,epoch,worker,lease_until)=
    (x.id,x.state,x.terminal_result,x.created_at,x.updated_at,x.request_fingerprint,x.request_contract,
     x.input_sha256,x.input_art_cid,x.input_art_size,x.epoch,x.worker,x.lease_until)
FROM zip_v2_executions x WHERE b.id=x.id AND b.root_attached;

UPDATE zip_manifest_entries m SET (execution_id,v2_created_at)=(x.batch_id,x.created_at)
FROM zip_v2_manifest x WHERE m.batch_id=x.batch_id AND m.path=x.path;
-- These are existing references, not newly retained data.
ALTER TABLE zip_manifest_entries DISABLE TRIGGER hot_reprotect_zip_manifest_entries;
INSERT INTO zip_manifest_entries(batch_id,path,object_key,cid,size,error_code,created_at,execution_id,v2_created_at)
SELECT batch_id,path,object_key,cid,size,error_code,created_at,batch_id,created_at
FROM zip_v2_manifest x WHERE NOT EXISTS (SELECT FROM zip_manifest_entries m WHERE m.batch_id=x.batch_id AND m.path=x.path);
ALTER TABLE zip_manifest_entries ENABLE TRIGGER hot_reprotect_zip_manifest_entries;

DO $$
DECLARE
    child regclass; parent regclass; child_cols text[]; old_cols text[]; new_parent regclass; new_cols text[]; fk text;
BEGIN
    FOR child,parent,child_cols,old_cols,new_parent,new_cols IN VALUES
        ('zip_v2_targets'::regclass,'zip_v2_manifest'::regclass,ARRAY['batch_id','object_key'],ARRAY['batch_id','object_key'],
         'zip_manifest_entries'::regclass,ARRAY['execution_id','object_key']),
        ('zip_v2_import_requests'::regclass,'zip_v2_executions'::regclass,ARRAY['batch_id'],ARRAY['id'],
         'zip_batches'::regclass,ARRAY['execution_id']),
        ('zip_v2_mpu_intakes'::regclass,'zip_v2_executions'::regclass,ARRAY['execution_id'],ARRAY['id'],
         'zip_batches'::regclass,ARRAY['execution_id'])
    LOOP
        SELECT c.conname INTO STRICT fk FROM pg_constraint c
        WHERE c.conrelid=child AND c.confrelid=parent AND c.contype='f'
          AND c.confdeltype='r' AND c.confupdtype='a' AND c.confmatchtype='s' AND NOT c.condeferrable AND c.convalidated
          AND c.conkey=ARRAY(SELECT a.attnum FROM unnest(child_cols) WITH ORDINALITY k(name,pos)
                              JOIN pg_attribute a ON a.attrelid=child AND a.attname=k.name ORDER BY k.pos)
          AND c.confkey=ARRAY(SELECT a.attnum FROM unnest(old_cols) WITH ORDINALITY k(name,pos)
                               JOIN pg_attribute a ON a.attrelid=parent AND a.attname=k.name ORDER BY k.pos);
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I RESTRICT', child, fk);
        EXECUTE format('ALTER TABLE %s ADD CONSTRAINT %I FOREIGN KEY (%s) REFERENCES %s(%s) ON DELETE RESTRICT',
                       child,fk,array_to_string(child_cols,','),new_parent,array_to_string(new_cols,','));
    END LOOP;
END $$;

DROP TABLE zip_v2_manifest, zip_v2_executions RESTRICT;
ALTER TABLE zip_manifest_entries RENAME CONSTRAINT zip_manifest_entries_execution_id_object_key_key TO uq_zip_v2_manifest_output;
DROP FUNCTION hot_reprotect_zip_v2_manifest() RESTRICT;
ALTER FUNCTION hot_reprotect_zip_v2_executions() RENAME TO hot_reprotect_zip_batches;
CREATE UNIQUE INDEX uq_zip_v2_intent ON zip_batches(owner,source,token) WHERE execution_id IS NOT NULL;
CREATE INDEX idx_zip_v2_recovery ON zip_batches(v2_state,lease_until,execution_id);
CREATE INDEX hot_v2_artifact ON zip_batches(input_art_cid);

CREATE OR REPLACE FUNCTION hot_unpin_zip_v2_finish() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO hot_unpin_candidates(bucket,cid)
    SELECT DISTINCT b.bucket,lost.cid FROM hot_unpin_buckets b JOIN (
        SELECT OLD.bucket AS bucket,OLD.input_art_cid AS cid
        UNION ALL SELECT OLD.bucket,e.cid FROM zip_manifest_entries e
        WHERE e.execution_id=OLD.execution_id AND (NEW.v2_state='fenced' OR e.version_row_id IS NULL)
    ) lost ON lost.bucket=b.bucket
    WHERE lost.cid<>'' ORDER BY b.bucket,lost.cid ON CONFLICT(bucket,cid) DO UPDATE
    SET available_at=0 WHERE hot_unpin_candidates.available_at<>0 AND NOT EXISTS
        (SELECT FROM hot_unpin_receipts r WHERE r.cid=excluded.cid);
    RETURN NEW;
END $$;
CREATE TRIGGER hot_unpin_zip_v2_finish AFTER UPDATE OF v2_state ON zip_batches
    FOR EACH ROW WHEN (OLD.v2_state IN ('pending','admitted') AND NEW.v2_state IN ('completed','fenced'))
    EXECUTE FUNCTION hot_unpin_zip_v2_finish();
CREATE TRIGGER hot_reprotect_zip_batches AFTER INSERT OR UPDATE OF input_art_cid ON zip_batches
    FOR EACH ROW EXECUTE FUNCTION hot_reprotect_zip_batches();

CREATE VIEW zip_v2_executions AS WITH v2 AS (
    SELECT execution_id AS id,owner,source,token,request_fingerprint,request_contract,bucket,archive_key AS source_key,
           captured_options,input_sha256,input_art_cid,input_art_size,v2_state AS state,epoch,worker,lease_until,
           v2_terminal_result AS terminal_result,v2_created_at AS created_at,v2_updated_at AS updated_at
    FROM zip_batches WHERE execution_id IS NOT NULL
) SELECT * FROM v2;
CREATE VIEW zip_v2_manifest AS WITH v2 AS (
    SELECT batch_id,path,object_key,cid,size,error_code,v2_created_at AS created_at
    FROM zip_manifest_entries WHERE execution_id IS NOT NULL
) SELECT * FROM v2;

INSERT INTO seaql_migrations(version,applied_at)
VALUES ('m20261204_000004_zip_store',extract(epoch FROM current_timestamp)::bigint);
COMMIT;
