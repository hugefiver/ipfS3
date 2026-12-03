-- Stop writers, take a restorable backup and run with psql -X -f.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;
LOCK TABLE :"target_schema".seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF (SELECT max(version) FROM seaql_migrations) IS DISTINCT FROM 'm20261204_000002_bucket_publication' THEN
        RAISE EXCEPTION 'Expected latest migration m20261204_000002_bucket_publication';
    END IF;
END $$;
LOCK TABLE :"target_schema".bucket_cors_configs, :"target_schema".bucket_lifecycle_configs, :"target_schema".import_job_requests,
           :"target_schema".buckets, :"target_schema".import_jobs IN ACCESS EXCLUSIVE MODE;
DROP TRIGGER hot_reprotect_import_job_requests ON :"target_schema".import_job_requests;
DROP INDEX :"target_schema".hot_import_source RESTRICT;

-- RESTRICT protects external views and FKs. PostgreSQL would implicitly drop other
-- objects attached to these tables, including custom columns, indexes and subscriptions.
DO $$
DECLARE
    t regclass; cols text[]; k text; parent regclass; parent_key text; extra text;
BEGIN
    FOR t,cols,k,parent,parent_key IN VALUES
        ('bucket_cors_configs'::regclass,ARRAY['bucket','canonical_json','created_at','updated_at'],'bucket','buckets'::regclass,'name'),
        ('bucket_lifecycle_configs'::regclass,ARRAY['bucket','canonical_json','revision','scan_cursor','scan_lease_epoch','scan_lease_until','created_at','updated_at','last_scanned_at'],'bucket','buckets'::regclass,'name'),
        ('import_job_requests'::regclass,ARRAY['job_id','source_value','object_content_type','metadata_json','tags_json','pin_decision_json','zip_intent_json','decompress_prefix','root_capture_json'],'job_id','import_jobs'::regclass,'id')
    LOOP
        IF EXISTS (SELECT FROM pg_attribute WHERE attrelid=t AND attnum>0 AND NOT attisdropped AND NOT attname=ANY(cols)) THEN
            RAISE EXCEPTION 'Unmigrated column on %',t;
        END IF;
        SELECT pg_describe_object(d.classid,d.objid,d.objsubid) INTO extra FROM pg_depend d
        WHERE d.refclassid='pg_class'::regclass AND d.refobjid=t AND d.deptype='a'
          AND NOT EXISTS (SELECT FROM pg_constraint c WHERE d.classid='pg_constraint'::regclass AND d.objid=c.oid AND c.conrelid=t AND (
            (c.contype='p' AND c.conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname=k)]) OR
            (c.contype='f' AND c.conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname=k)] AND c.confrelid=parent AND c.confkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=parent AND attname=parent_key)] AND c.confdeltype='c') OR
            (c.contype='c' AND t='bucket_lifecycle_configs'::regclass AND c.conname IN ('ck_bucket_lifecycle_configs_canonical_json','ck_bucket_lifecycle_configs_revision','ck_bucket_lifecycle_configs_scan_lease_epoch')) OR
            (c.contype='n' AND c.conkey[1] IN (SELECT attnum FROM pg_attribute WHERE attrelid=t AND attname=ANY(cols)))))
          AND NOT EXISTS (SELECT FROM pg_attrdef a JOIN pg_attribute x ON x.attrelid=a.adrelid AND x.attnum=a.adnum
            WHERE d.classid='pg_attrdef'::regclass AND d.objid=a.oid AND t='bucket_lifecycle_configs'::regclass AND a.adrelid=t AND x.attname='scan_lease_epoch');
        IF FOUND THEN RAISE EXCEPTION 'Unmigrated dependency on %: %',t,extra; END IF;
    END LOOP;
    -- String-bodied SQL and PL/pgSQL functions need not have catalog dependencies.
    SELECT p.oid::regprocedure::text INTO extra FROM pg_proc p JOIN pg_language l ON l.oid=p.prolang
    WHERE p.pronamespace=current_schema()::regnamespace AND l.lanname IN ('sql','plpgsql')
      AND p.prosrc ~* '\m(bucket_cors_configs|bucket_lifecycle_configs|import_job_requests)\M';
    IF FOUND THEN RAISE EXCEPTION 'Function references a retired configuration table: %',extra; END IF;
    IF EXISTS (SELECT id FROM import_jobs EXCEPT SELECT job_id FROM import_job_requests) THEN
        RAISE EXCEPTION 'Import job is missing its frozen request';
    END IF;
END $$;

ALTER TABLE :"target_schema".buckets
    ADD COLUMN cors_json TEXT,
    ADD COLUMN cors_created_at TIMESTAMPTZ,
    ADD COLUMN cors_updated_at TIMESTAMPTZ CHECK ((cors_json IS NULL)=(cors_created_at IS NULL) AND (cors_json IS NULL)=(cors_updated_at IS NULL)),
    ADD COLUMN lifecycle_json TEXT CHECK (lifecycle_json IS NULL OR pg_input_is_valid(lifecycle_json,'jsonb')),
    ADD COLUMN lifecycle_revision BIGINT CHECK (lifecycle_revision>0),
    ADD COLUMN lifecycle_scan_cursor TEXT,
    ADD COLUMN lifecycle_scan_lease_epoch BIGINT NOT NULL DEFAULT 0 CHECK (lifecycle_scan_lease_epoch>=0),
    ADD COLUMN lifecycle_scan_lease_until TIMESTAMPTZ,
    ADD COLUMN lifecycle_created_at TIMESTAMPTZ,
    ADD COLUMN lifecycle_updated_at TIMESTAMPTZ,
    ADD COLUMN lifecycle_last_scanned_at TIMESTAMPTZ CHECK (
        (lifecycle_revision IS NULL)=(lifecycle_created_at IS NULL) AND (lifecycle_revision IS NULL)=(lifecycle_updated_at IS NULL) AND
        (lifecycle_revision IS NOT NULL OR (lifecycle_json IS NULL AND lifecycle_scan_cursor IS NULL AND lifecycle_scan_lease_epoch=0 AND lifecycle_scan_lease_until IS NULL AND lifecycle_last_scanned_at IS NULL)));
ALTER TABLE :"target_schema".import_jobs
    ADD COLUMN source_value TEXT NOT NULL DEFAULT '', ADD COLUMN object_content_type TEXT,
    ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '', ADD COLUMN tags_json TEXT NOT NULL DEFAULT '',
    ADD COLUMN pin_decision_json TEXT, ADD COLUMN zip_intent_json TEXT, ADD COLUMN decompress_prefix TEXT, ADD COLUMN root_capture_json TEXT;

-- A local UPDATE trigger must not rewrite the original timestamps during the copy.
CREATE TEMP TABLE inline_bucket_times ON COMMIT DROP AS
SELECT name,created_at FROM buckets WHERE name IN (SELECT bucket FROM bucket_cors_configs UNION ALL SELECT bucket FROM bucket_lifecycle_configs);
CREATE TEMP TABLE inline_job_times ON COMMIT DROP AS
SELECT id,created_at,updated_at,completed_at,next_attempt_at,locked_until FROM import_jobs;

UPDATE buckets b SET (cors_json,cors_created_at,cors_updated_at)=(c.canonical_json,c.created_at,c.updated_at)
FROM bucket_cors_configs c WHERE b.name=c.bucket;
UPDATE buckets b SET (lifecycle_json,lifecycle_revision,lifecycle_scan_cursor,lifecycle_scan_lease_epoch,lifecycle_scan_lease_until,lifecycle_created_at,lifecycle_updated_at,lifecycle_last_scanned_at)=
(c.canonical_json,c.revision,c.scan_cursor,c.scan_lease_epoch,c.scan_lease_until,c.created_at,c.updated_at,c.last_scanned_at)
FROM bucket_lifecycle_configs c WHERE b.name=c.bucket;
UPDATE import_jobs j SET (source_value,object_content_type,metadata_json,tags_json,pin_decision_json,zip_intent_json,decompress_prefix,root_capture_json)=
(r.source_value,r.object_content_type,r.metadata_json,r.tags_json,r.pin_decision_json,r.zip_intent_json,r.decompress_prefix,r.root_capture_json)
FROM import_job_requests r WHERE j.id=r.job_id;
DO $$ BEGIN
    IF EXISTS (
        SELECT FROM bucket_cors_configs c LEFT JOIN buckets b ON b.name=c.bucket WHERE b.name IS NULL OR
        (b.cors_json,b.cors_created_at,b.cors_updated_at) IS DISTINCT FROM (c.canonical_json,c.created_at,c.updated_at)
    ) OR EXISTS (
        SELECT FROM bucket_lifecycle_configs c LEFT JOIN buckets b ON b.name=c.bucket WHERE b.name IS NULL OR
        (b.lifecycle_json,b.lifecycle_revision,b.lifecycle_scan_cursor,b.lifecycle_scan_lease_epoch,b.lifecycle_scan_lease_until,b.lifecycle_created_at,b.lifecycle_updated_at,b.lifecycle_last_scanned_at)
        IS DISTINCT FROM (c.canonical_json,c.revision,c.scan_cursor,c.scan_lease_epoch,c.scan_lease_until,c.created_at,c.updated_at,c.last_scanned_at)
    ) OR EXISTS (
        SELECT FROM import_job_requests r LEFT JOIN import_jobs j ON j.id=r.job_id WHERE j.id IS NULL OR
        (j.source_value,j.object_content_type,j.metadata_json,j.tags_json,j.pin_decision_json,j.zip_intent_json,j.decompress_prefix,j.root_capture_json)
        IS DISTINCT FROM (r.source_value,r.object_content_type,r.metadata_json,r.tags_json,r.pin_decision_json,r.zip_intent_json,r.decompress_prefix,r.root_capture_json)
    ) OR EXISTS (
        SELECT FROM pg_temp.inline_bucket_times t LEFT JOIN buckets b ON b.name=t.name WHERE b.created_at IS DISTINCT FROM t.created_at
    ) OR EXISTS (
        SELECT FROM pg_temp.inline_job_times t LEFT JOIN import_jobs j ON j.id=t.id WHERE
        (j.created_at,j.updated_at,j.completed_at,j.next_attempt_at,j.locked_until) IS DISTINCT FROM (t.created_at,t.updated_at,t.completed_at,t.next_attempt_at,t.locked_until)
    ) THEN RAISE EXCEPTION 'Incomplete inline configuration copy'; END IF;
END $$;
DROP TABLE :"target_schema".bucket_cors_configs, :"target_schema".bucket_lifecycle_configs, :"target_schema".import_job_requests RESTRICT;
CREATE INDEX hot_import_source ON :"target_schema".import_jobs(source_value);
ALTER FUNCTION :"target_schema".hot_reprotect_import_job_requests() RENAME TO hot_reprotect_import_jobs;
CREATE TRIGGER hot_reprotect_import_jobs AFTER INSERT OR UPDATE OF source_value ON :"target_schema".import_jobs
    FOR EACH ROW EXECUTE FUNCTION :"target_schema".hot_reprotect_import_jobs();
DROP INDEX :"target_schema".uq_object_versions_sequence;
CREATE UNIQUE INDEX uq_object_versions_sequence ON :"target_schema".object_versions(bucket,key ASC,sequence DESC);
DROP INDEX :"target_schema".idx_object_versions_bucket_order;

INSERT INTO :"target_schema".seaql_migrations(version,applied_at) VALUES ('m20261204_000003_inline_config',extract(epoch FROM current_timestamp)::bigint);
COMMIT;
