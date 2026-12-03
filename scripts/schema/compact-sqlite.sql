.bail on
-- Stop writers and back up the database first. Open the existing file with mode=rw.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;

CREATE TEMP TABLE compact_guard (
    expected_source_version INTEGER CHECK (expected_source_version),
    no_dependent_objects INTEGER CHECK (no_dependent_objects),
    no_incoming_fks INTEGER CHECK (no_incoming_fks),
    valid_completions INTEGER CHECK (valid_completions),
    receipts_copied INTEGER CHECK (receipts_copied)
);
INSERT OR ROLLBACK INTO compact_guard(expected_source_version)
SELECT max(version) IS 'm20261203_000001_repo_maintenance' FROM main.seaql_migrations;

-- DROP TABLE removes attached indexes/triggers and can cascade into other tables.
INSERT OR ROLLBACK INTO compact_guard(no_dependent_objects)
SELECT NOT EXISTS (
    SELECT 1 FROM main.sqlite_schema
    WHERE tbl_name COLLATE NOCASE IN ('zip_v2_targets', 'zip_v2_mpu_completions')
      AND type IN ('index', 'trigger')
      AND name NOT IN ('sqlite_autoindex_zip_v2_targets_1', 'sqlite_autoindex_zip_v2_mpu_completions_1')
    UNION ALL
    SELECT 1 FROM pragma_table_xinfo('zip_v2_targets', 'main')
    WHERE name NOT IN ('batch_id', 'object_key', 'mutation_id', 'expected_generation', 'epoch')
    UNION ALL
    SELECT 1 FROM pragma_table_xinfo('zip_v2_mpu_completions', 'main')
    WHERE name NOT IN ('upload_id', 'owner', 'token', 'execution_id', 'bucket', 'archive_key',
                       'part_contract', 'response_xml', 'response_headers')
);
INSERT OR ROLLBACK INTO compact_guard(no_incoming_fks)
SELECT NOT EXISTS (
    SELECT 1 FROM main.sqlite_schema AS s, pragma_foreign_key_list(s.name, 'main') AS fk
    WHERE s.type = 'table' AND fk."table" COLLATE NOCASE IN ('zip_v2_targets', 'zip_v2_mpu_completions')
);

INSERT OR ROLLBACK INTO compact_guard(valid_completions)
SELECT NOT EXISTS (
    SELECT 1 FROM main.zip_v2_mpu_completions AS c
    LEFT JOIN main.zip_v2_mpu_intakes AS i ON i.original_upload_id = c.upload_id
    WHERE i.original_upload_id IS NULL
       OR (i.owner, i.token, i.execution_id, i.bucket, i.archive_key)
          IS NOT (c.owner, c.token, c.execution_id, c.bucket, c.archive_key)
       OR coalesce(length(c.part_contract), 0) = 0
       OR (c.response_xml IS NULL) <> (c.response_headers IS NULL)
       OR length(c.response_xml) = 0 OR length(c.response_headers) = 0
);

ALTER TABLE main.zip_v2_mpu_intakes ADD COLUMN part_contract TEXT;
ALTER TABLE main.zip_v2_mpu_intakes ADD COLUMN response_xml TEXT;
ALTER TABLE main.zip_v2_mpu_intakes ADD COLUMN response_headers TEXT
    CONSTRAINT ck_zip_v2_mpu_receipt CHECK (
        (part_contract IS NULL OR length(part_contract) > 0) AND (
            (response_xml IS NULL AND response_headers IS NULL) OR
            (part_contract IS NOT NULL AND coalesce(length(response_xml), 0) > 0
                                       AND coalesce(length(response_headers), 0) > 0)
        )
    );
UPDATE main.zip_v2_mpu_intakes AS i
SET (part_contract, response_xml, response_headers) = (c.part_contract, c.response_xml, c.response_headers)
FROM main.zip_v2_mpu_completions AS c WHERE i.original_upload_id = c.upload_id;

INSERT OR ROLLBACK INTO compact_guard(receipts_copied)
SELECT NOT EXISTS (
    SELECT upload_id, part_contract, response_xml, response_headers FROM main.zip_v2_mpu_completions
    EXCEPT
    SELECT original_upload_id, part_contract, response_xml, response_headers FROM main.zip_v2_mpu_intakes
);
DROP TABLE main.zip_v2_mpu_completions;

CREATE TABLE main.compact_zip_v2_targets (
    batch_id TEXT NOT NULL, object_key TEXT NOT NULL, mutation_id TEXT NOT NULL,
    expected_generation BIGINT NOT NULL, epoch BIGINT NOT NULL,
    PRIMARY KEY (batch_id, object_key),
    CONSTRAINT ck_zip_v2_target_guard CHECK (
        length(object_key) > 0 AND length(mutation_id) > 0 AND expected_generation >= 0 AND epoch > 0
    ),
    CONSTRAINT fk_zip_v2_target_manifest FOREIGN KEY (batch_id, object_key)
        REFERENCES zip_v2_manifest(batch_id, object_key) ON DELETE RESTRICT
);
INSERT INTO main.compact_zip_v2_targets(rowid, batch_id, object_key, mutation_id, expected_generation, epoch)
SELECT rowid, batch_id, object_key, mutation_id, expected_generation, epoch FROM main.zip_v2_targets;
DROP TABLE main.zip_v2_targets;
ALTER TABLE main.compact_zip_v2_targets RENAME TO zip_v2_targets;

DROP INDEX main.idx_import_job_results_job_sequence;
DROP INDEX main.idx_object_versions_key_order;
DROP INDEX main.idx_object_versions_exact;
DROP TRIGGER main.hot_unpin_hold_change;
DROP TRIGGER main.hot_unpin_pin_change;
DROP TRIGGER main.hot_reprotect_residency_references_u;
DROP TRIGGER main.hot_reprotect_zip_manifest_entries_u;
DROP TRIGGER main.hot_reprotect_zip_v2_manifest_u;
DROP TRIGGER main.hot_reprotect_zip_v2_import_requests_u;

DROP TABLE temp.compact_guard;
INSERT INTO main.seaql_migrations(version, applied_at)
VALUES ('m20261204_000001_compact_store', unixepoch());
COMMIT;
