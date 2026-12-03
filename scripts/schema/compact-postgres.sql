-- Stop writers and take a restorable backup first. Run with psql -X -v ON_ERROR_STOP=1 -f.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;

LOCK TABLE :"target_schema".seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT version FROM seaql_migrations ORDER BY version DESC LIMIT 1)
        IS DISTINCT FROM 'm20261203_000001_repo_maintenance' THEN
        RAISE EXCEPTION 'Expected latest migration m20261203_000001_repo_maintenance in schema %', current_schema();
    END IF;
END $$;

-- Receipt validation and copy must see the same source, including its dependencies.
LOCK TABLE :"target_schema".zip_v2_mpu_completions, :"target_schema".zip_v2_mpu_intakes IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    source_table CONSTANT regclass := 'zip_v2_mpu_completions'::regclass;
    intake_table CONSTANT regclass := 'zip_v2_mpu_intakes'::regclass;
    upload_key CONSTANT smallint[] := ARRAY(SELECT attnum FROM pg_attribute
        WHERE attrelid = source_table AND attname = 'upload_id');
    intake_fk CONSTANT oid := (SELECT oid FROM pg_constraint
        WHERE contype = 'f' AND conrelid = source_table AND conkey = upload_key
          AND confrelid = intake_table AND confkey = ARRAY(SELECT attnum FROM pg_attribute
              WHERE attrelid = intake_table AND attname = 'original_upload_id'));
    extra text;
BEGIN
    SELECT attname INTO extra FROM pg_attribute
    WHERE attrelid = source_table AND attnum > 0 AND NOT attisdropped
      AND attname NOT IN ('upload_id','owner','token','execution_id','bucket','archive_key',
                          'part_contract','response_xml','response_headers');
    IF FOUND THEN
        RAISE EXCEPTION 'Unmigrated column on zip_v2_mpu_completions: %', extra;
    END IF;

    -- RESTRICT protects external references, but PostgreSQL drops automatic dependents
    -- (including user indexes, triggers, policies and rules) along with their table.
    SELECT pg_describe_object(d.classid, d.objid, d.objsubid) INTO extra
    FROM pg_depend d
    WHERE d.refclassid = 'pg_class'::regclass AND d.refobjid = source_table AND d.deptype = 'a'
      AND NOT EXISTS (
          SELECT FROM pg_constraint c
          WHERE d.classid = 'pg_constraint'::regclass AND c.oid = d.objid AND c.conrelid = source_table
            AND ((c.contype = 'p' AND c.conkey = upload_key)
              OR c.oid = intake_fk
              OR (c.contype = 'c' AND c.conname = 'ck_zip_v2_mpu_receipt')
              -- PostgreSQL 18+ also catalogs the original NOT NULL constraints.
              OR (c.contype = 'n' AND c.conkey[1] IN (SELECT attnum FROM pg_attribute
                  WHERE attrelid = source_table AND attname IN ('upload_id','owner','token',
                      'execution_id','bucket','archive_key','part_contract')))));
    IF FOUND THEN
        RAISE EXCEPTION 'Unmigrated dependent of zip_v2_mpu_completions: %', extra;
    END IF;

    SELECT c.upload_id INTO extra FROM zip_v2_mpu_completions c
    LEFT JOIN zip_v2_mpu_intakes i ON i.original_upload_id = c.upload_id
    WHERE i.original_upload_id IS NULL
       OR (i.owner, i.token, i.execution_id, i.bucket, i.archive_key)
          IS DISTINCT FROM (c.owner, c.token, c.execution_id, c.bucket, c.archive_key);
    IF FOUND THEN
        RAISE EXCEPTION 'Missing or mismatched intake for completion %', extra;
    END IF;

    SELECT upload_id INTO extra FROM zip_v2_mpu_completions
    WHERE part_contract IS NULL OR part_contract = ''
       OR (response_xml IS NULL) <> (response_headers IS NULL)
       OR response_xml = '' OR response_headers = '';
    IF FOUND THEN
        RAISE EXCEPTION 'Invalid contract or incomplete receipt for completion %', extra;
    END IF;
END $$;

ALTER TABLE ONLY :"target_schema".zip_v2_mpu_intakes
    ADD COLUMN part_contract text, ADD COLUMN response_xml text, ADD COLUMN response_headers text,
    ADD CONSTRAINT ck_zip_v2_mpu_receipt CHECK (
        (part_contract IS NULL AND response_xml IS NULL AND response_headers IS NULL)
        OR (part_contract IS NOT NULL AND length(part_contract) > 0 AND (
            (response_xml IS NULL AND response_headers IS NULL)
            OR (response_xml IS NOT NULL AND length(response_xml) > 0
                AND response_headers IS NOT NULL AND length(response_headers) > 0))));

UPDATE ONLY :"target_schema".zip_v2_mpu_intakes i
SET part_contract = c.part_contract, response_xml = c.response_xml, response_headers = c.response_headers
FROM :"target_schema".zip_v2_mpu_completions c WHERE i.original_upload_id = c.upload_id;
DO $$
DECLARE
    missing_receipt text;
BEGIN
    SELECT c.upload_id INTO missing_receipt FROM zip_v2_mpu_completions c
    LEFT JOIN zip_v2_mpu_intakes i ON i.original_upload_id = c.upload_id
    WHERE (i.part_contract, i.response_xml, i.response_headers)
          IS DISTINCT FROM (c.part_contract, c.response_xml, c.response_headers);
    IF FOUND THEN
        RAISE EXCEPTION 'Receipt was not copied intact for completion %', missing_receipt;
    END IF;
END $$;
DROP TABLE :"target_schema".zip_v2_mpu_completions RESTRICT;

-- Match both ends of the single-column FK; the manifest FK also includes batch_id.
SELECT c.conname AS direct_fk FROM pg_constraint c
JOIN pg_attribute src ON src.attrelid = c.conrelid AND c.conkey = ARRAY[src.attnum]
JOIN pg_attribute dst ON dst.attrelid = c.confrelid AND c.confkey = ARRAY[dst.attnum]
WHERE c.contype = 'f' AND src.attname = 'batch_id' AND dst.attname = 'id'
  AND c.conrelid = format('%I.zip_v2_targets', :'target_schema')::regclass
  AND c.confrelid = format('%I.zip_v2_executions', :'target_schema')::regclass \gset
ALTER TABLE :"target_schema".zip_v2_targets DROP CONSTRAINT :"direct_fk" RESTRICT;

DROP INDEX :"target_schema".idx_import_job_results_job_sequence,
           :"target_schema".idx_object_versions_key_order, :"target_schema".idx_object_versions_exact RESTRICT;

DROP TRIGGER hot_unpin_hold_change ON :"target_schema".residency_references;
DROP TRIGGER hot_unpin_pin_change ON :"target_schema".pin_refs;
DROP FUNCTION :"target_schema".hot_unpin_hold_change(), :"target_schema".hot_unpin_pin_change() RESTRICT;

CREATE OR REPLACE TRIGGER hot_reprotect_residency_references AFTER INSERT ON :"target_schema".residency_references
    FOR EACH ROW EXECUTE FUNCTION :"target_schema".hot_reprotect_residency_references();
CREATE OR REPLACE TRIGGER hot_reprotect_zip_manifest_entries AFTER INSERT ON :"target_schema".zip_manifest_entries
    FOR EACH ROW EXECUTE FUNCTION :"target_schema".hot_reprotect_zip_manifest_entries();
CREATE OR REPLACE TRIGGER hot_reprotect_zip_v2_manifest AFTER INSERT ON :"target_schema".zip_v2_manifest
    FOR EACH ROW EXECUTE FUNCTION :"target_schema".hot_reprotect_zip_v2_manifest();
CREATE OR REPLACE TRIGGER hot_reprotect_zip_v2_import_requests AFTER INSERT ON :"target_schema".zip_v2_import_requests
    FOR EACH ROW EXECUTE FUNCTION :"target_schema".hot_reprotect_zip_v2_import_requests();

INSERT INTO :"target_schema".seaql_migrations(version, applied_at)
VALUES ('m20261204_000001_compact_store', extract(epoch FROM current_timestamp)::bigint);
COMMIT;
