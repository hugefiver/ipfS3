.bail on
-- Stop writers, take a restorable backup and open the existing database with mode=rw.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TEMP TABLE inline_guard (
    source_version INTEGER CHECK(source_version),
    supported_dependencies INTEGER CHECK(supported_dependencies),
    complete_requests INTEGER CHECK(complete_requests),
    intact_copy INTEGER CHECK(intact_copy)
);
INSERT OR ROLLBACK INTO inline_guard(source_version)
SELECT max(version) IS 'm20261204_000002_bucket_publication' FROM main.seaql_migrations;

-- Do not discard site-specific columns, indexes, subscriptions, incoming FKs or views.
INSERT OR ROLLBACK INTO inline_guard(supported_dependencies)
SELECT NOT EXISTS (
    SELECT 1 FROM main.sqlite_schema
    WHERE tbl_name COLLATE NOCASE IN ('bucket_cors_configs','bucket_lifecycle_configs','import_job_requests')
      AND type IN ('index','trigger')
      AND name NOT IN ('sqlite_autoindex_bucket_cors_configs_1','sqlite_autoindex_bucket_lifecycle_configs_1','sqlite_autoindex_import_job_requests_1',
                       'hot_import_source','hot_reprotect_import_job_requests_i','hot_reprotect_import_job_requests_u')
    UNION ALL
    SELECT 1 FROM main.sqlite_schema WHERE type IN ('view','trigger')
      AND name NOT IN ('hot_reprotect_import_job_requests_i','hot_reprotect_import_job_requests_u')
      AND (instr(lower(sql),'bucket_cors_configs') OR instr(lower(sql),'bucket_lifecycle_configs') OR instr(lower(sql),'import_job_requests'))
    UNION ALL
    SELECT 1 FROM main.sqlite_schema s, pragma_foreign_key_list(s.name,'main') fk
    WHERE s.type='table' AND fk."table" COLLATE NOCASE IN ('bucket_cors_configs','bucket_lifecycle_configs','import_job_requests')
    UNION ALL
    SELECT 1 FROM pragma_table_xinfo('bucket_cors_configs','main') WHERE name NOT IN ('bucket','canonical_json','created_at','updated_at')
    UNION ALL
    SELECT 1 FROM pragma_table_xinfo('bucket_lifecycle_configs','main') WHERE name NOT IN ('bucket','canonical_json','revision','scan_cursor','scan_lease_epoch','scan_lease_until','created_at','updated_at','last_scanned_at')
    UNION ALL
    SELECT 1 FROM pragma_table_xinfo('import_job_requests','main') WHERE name NOT IN ('job_id','source_value','object_content_type','metadata_json','tags_json','pin_decision_json','zip_intent_json','decompress_prefix','root_capture_json')
);
INSERT OR ROLLBACK INTO inline_guard(complete_requests)
SELECT NOT EXISTS (SELECT id FROM main.import_jobs EXCEPT SELECT job_id FROM main.import_job_requests);

ALTER TABLE main.buckets ADD COLUMN cors_json TEXT;
ALTER TABLE main.buckets ADD COLUMN cors_created_at TIMESTAMP;
ALTER TABLE main.buckets ADD COLUMN cors_updated_at TIMESTAMP CHECK ((cors_json IS NULL)=(cors_created_at IS NULL) AND (cors_json IS NULL)=(cors_updated_at IS NULL));
ALTER TABLE main.buckets ADD COLUMN lifecycle_json TEXT CHECK (lifecycle_json IS NULL OR json_valid(lifecycle_json));
ALTER TABLE main.buckets ADD COLUMN lifecycle_revision BIGINT CHECK (lifecycle_revision>0);
ALTER TABLE main.buckets ADD COLUMN lifecycle_scan_cursor TEXT;
ALTER TABLE main.buckets ADD COLUMN lifecycle_scan_lease_epoch BIGINT NOT NULL DEFAULT 0 CHECK (lifecycle_scan_lease_epoch>=0);
ALTER TABLE main.buckets ADD COLUMN lifecycle_scan_lease_until TIMESTAMP;
ALTER TABLE main.buckets ADD COLUMN lifecycle_created_at TIMESTAMP;
ALTER TABLE main.buckets ADD COLUMN lifecycle_updated_at TIMESTAMP;
ALTER TABLE main.buckets ADD COLUMN lifecycle_last_scanned_at TIMESTAMP CHECK (
    (lifecycle_revision IS NULL)=(lifecycle_created_at IS NULL) AND (lifecycle_revision IS NULL)=(lifecycle_updated_at IS NULL) AND
    (lifecycle_revision IS NOT NULL OR (lifecycle_json IS NULL AND lifecycle_scan_cursor IS NULL AND lifecycle_scan_lease_epoch=0 AND lifecycle_scan_lease_until IS NULL AND lifecycle_last_scanned_at IS NULL)));
ALTER TABLE main.import_jobs ADD COLUMN source_value TEXT NOT NULL DEFAULT '';
ALTER TABLE main.import_jobs ADD COLUMN object_content_type TEXT;
ALTER TABLE main.import_jobs ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '';
ALTER TABLE main.import_jobs ADD COLUMN tags_json TEXT NOT NULL DEFAULT '';
ALTER TABLE main.import_jobs ADD COLUMN pin_decision_json TEXT;
ALTER TABLE main.import_jobs ADD COLUMN zip_intent_json TEXT;
ALTER TABLE main.import_jobs ADD COLUMN decompress_prefix TEXT;
ALTER TABLE main.import_jobs ADD COLUMN root_capture_json TEXT;

-- A local UPDATE trigger must not rewrite the original timestamps during the copy.
CREATE TEMP TABLE inline_bucket_times AS
SELECT name,created_at FROM main.buckets WHERE name IN (SELECT bucket FROM main.bucket_cors_configs UNION ALL SELECT bucket FROM main.bucket_lifecycle_configs);
CREATE TEMP TABLE inline_job_times AS
SELECT id,created_at,updated_at,completed_at,next_attempt_at,locked_until FROM main.import_jobs;

UPDATE main.buckets AS b SET (cors_json,cors_created_at,cors_updated_at)=(c.canonical_json,c.created_at,c.updated_at)
FROM main.bucket_cors_configs c WHERE b.name=c.bucket;
UPDATE main.buckets AS b SET (lifecycle_json,lifecycle_revision,lifecycle_scan_cursor,lifecycle_scan_lease_epoch,lifecycle_scan_lease_until,lifecycle_created_at,lifecycle_updated_at,lifecycle_last_scanned_at)=
(c.canonical_json,c.revision,c.scan_cursor,c.scan_lease_epoch,c.scan_lease_until,c.created_at,c.updated_at,c.last_scanned_at)
FROM main.bucket_lifecycle_configs c WHERE b.name=c.bucket;
UPDATE main.import_jobs AS j SET (source_value,object_content_type,metadata_json,tags_json,pin_decision_json,zip_intent_json,decompress_prefix,root_capture_json)=
(r.source_value,r.object_content_type,r.metadata_json,r.tags_json,r.pin_decision_json,r.zip_intent_json,r.decompress_prefix,r.root_capture_json)
FROM main.import_job_requests r WHERE j.id=r.job_id;

INSERT OR ROLLBACK INTO inline_guard(intact_copy)
SELECT NOT EXISTS (
    SELECT 1 FROM main.bucket_cors_configs c LEFT JOIN main.buckets b ON b.name=c.bucket WHERE b.name IS NULL OR
    (b.cors_json,b.cors_created_at,b.cors_updated_at) IS NOT (c.canonical_json,c.created_at,c.updated_at)
) AND NOT EXISTS (
    SELECT 1 FROM main.bucket_lifecycle_configs c LEFT JOIN main.buckets b ON b.name=c.bucket WHERE b.name IS NULL OR
    (b.lifecycle_json,b.lifecycle_revision,b.lifecycle_scan_cursor,b.lifecycle_scan_lease_epoch,b.lifecycle_scan_lease_until,b.lifecycle_created_at,b.lifecycle_updated_at,b.lifecycle_last_scanned_at)
    IS NOT (c.canonical_json,c.revision,c.scan_cursor,c.scan_lease_epoch,c.scan_lease_until,c.created_at,c.updated_at,c.last_scanned_at)
) AND NOT EXISTS (
    SELECT 1 FROM main.import_job_requests r LEFT JOIN main.import_jobs j ON j.id=r.job_id WHERE j.id IS NULL OR
    (j.source_value,j.object_content_type,j.metadata_json,j.tags_json,j.pin_decision_json,j.zip_intent_json,j.decompress_prefix,j.root_capture_json)
    IS NOT (r.source_value,r.object_content_type,r.metadata_json,r.tags_json,r.pin_decision_json,r.zip_intent_json,r.decompress_prefix,r.root_capture_json)
) AND NOT EXISTS (
    SELECT 1 FROM temp.inline_bucket_times t LEFT JOIN main.buckets b ON b.name=t.name WHERE b.created_at IS NOT t.created_at
) AND NOT EXISTS (
    SELECT 1 FROM temp.inline_job_times t LEFT JOIN main.import_jobs j ON j.id=t.id WHERE
    (j.created_at,j.updated_at,j.completed_at,j.next_attempt_at,j.locked_until) IS NOT (t.created_at,t.updated_at,t.completed_at,t.next_attempt_at,t.locked_until)
);
DROP TABLE temp.inline_job_times;
DROP TABLE temp.inline_bucket_times;
DROP TRIGGER main.hot_reprotect_import_job_requests_i;
DROP TRIGGER main.hot_reprotect_import_job_requests_u;
DROP INDEX main.hot_import_source;
DROP TABLE main.bucket_cors_configs;
DROP TABLE main.bucket_lifecycle_configs;
DROP TABLE main.import_job_requests;
CREATE INDEX main.hot_import_source ON import_jobs(source_value);
CREATE TRIGGER main.hot_reprotect_import_jobs_i AFTER INSERT ON import_jobs BEGIN
    UPDATE primary_pins SET state='pending', attempts=0, available_at=0, generation=generation+1 WHERE state IN ('released','failed') AND cid IN (SELECT NEW.source_value);
END;
CREATE TRIGGER main.hot_reprotect_import_jobs_u AFTER UPDATE OF source_value ON import_jobs BEGIN
    UPDATE primary_pins SET state='pending', attempts=0, available_at=0, generation=generation+1 WHERE state IN ('released','failed') AND cid IN (SELECT NEW.source_value);
END;
DROP TABLE temp.inline_guard;
DROP INDEX main.uq_object_versions_sequence;
CREATE UNIQUE INDEX main.uq_object_versions_sequence ON object_versions(bucket,key ASC,sequence DESC);
DROP INDEX main.idx_object_versions_bucket_order;

INSERT INTO main.seaql_migrations(version,applied_at) VALUES ('m20261204_000003_inline_config',unixepoch());
COMMIT;
