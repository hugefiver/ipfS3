-- Stop all writers and take a restorable backup. Run with psql -X -f.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;
LOCK TABLE :"target_schema".seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$
DECLARE
    item record;
BEGIN
    IF (SELECT max(version) FROM seaql_migrations) IS DISTINCT FROM 'm20261204_000005_version_tier' THEN
        RAISE EXCEPTION 'Expected latest migration m20261204_000005_version_tier';
    END IF;
    FOR item IN SELECT table_name, trigger_name FROM (VALUES
        ('objects', ARRAY['hot_unpin_object_delete','hot_unpin_object_change','hot_reprotect_objects']),
        ('object_versions', ARRAY['hot_unpin_version_delete','hot_unpin_version_change','hot_reprotect_object_versions']),
        ('multipart_parts', ARRAY['hot_unpin_part_delete','hot_unpin_part_replace','hot_reprotect_multipart_parts']),
        ('multipart_uploads', ARRAY['hot_unpin_upload_delete']),
        ('standard_mutation_leases', ARRAY['hot_unpin_lease_delete','hot_unpin_lease_takeover']),
        ('zip_batches', ARRAY['hot_unpin_zip_publish','hot_unpin_zip_staging_replace','hot_unpin_zip_v2_finish',
                              'hot_unpin_zip_batch_root_delete','hot_unpin_zip_batch_root_change','hot_reprotect_zip_batches']),
        ('import_jobs', ARRAY['hot_unpin_import_finish','hot_unpin_import_delete','hot_reprotect_import_jobs']),
        ('version_residencies', ARRAY['hot_unpin_residency_move']),
        ('residency_references', ARRAY['hot_unpin_hold_delete','hot_reprotect_residency_references']),
        ('pin_refs', ARRAY['hot_unpin_pin_release','hot_reprotect_pin_refs']),
        ('pin_resources', ARRAY['hot_unpin_pin_resource_delete']),
        ('directory_roots', ARRAY['hot_unpin_directory_root_delete','hot_unpin_directory_root_change']),
        ('zip_root_references', ARRAY['hot_unpin_root_ref_delete','hot_unpin_root_ref_release','hot_reprotect_zip_root_references']),
        ('zip_manifest_entries', ARRAY['hot_reprotect_zip_manifest_entries']),
        ('zip_mpu_replays', ARRAY['hot_reprotect_zip_mpu_replays']),
        ('zip_v2_import_requests', ARRAY['hot_reprotect_zip_v2_import_requests']),
        ('primary_pins', ARRAY['hot_reprotected'])
    ) AS groups(table_name,names) CROSS JOIN LATERAL unnest(names) AS list(trigger_name)
    LOOP
        EXECUTE format('DROP TRIGGER %I ON %I.%I', item.trigger_name, current_schema(), item.table_name);
        EXECUTE format('DROP FUNCTION %I.%I()', current_schema(), item.trigger_name);
    END LOOP;
END $$;

DROP INDEX hot_v2_artifact, hot_import_source, hot_manifest, hot_mpu_archive;
CREATE INDEX zip_active_input_cid ON zip_batches(input_art_cid) WHERE v2_state IN ('pending','admitted') AND input_art_cid IS NOT NULL;
CREATE INDEX import_active_source_cid ON import_jobs(source_value) WHERE source_type='cid' AND state IN ('queued','running');
CREATE INDEX zip_manifest_cid ON zip_manifest_entries(cid) WHERE cid IS NOT NULL;
CREATE INDEX zip_mpu_pending_archive ON zip_mpu_replays(prepared_archive_cid) WHERE archive_cid IS NULL AND prepared_archive_cid IS NOT NULL;

INSERT INTO :"target_schema".seaql_migrations(version,applied_at)
VALUES ('m20261204_000006_hot_events', extract(epoch FROM current_timestamp)::bigint);
COMMIT;
