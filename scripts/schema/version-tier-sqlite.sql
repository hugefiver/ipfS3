.bail on
-- Stop all writers, take a restorable backup and open the existing database with mode=rw.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TEMP TABLE tier_guard (
    expected_zip_store INTEGER CHECK(expected_zip_store),
    known_object_version_triggers INTEGER CHECK(known_object_version_triggers),
    consistent_current_projection INTEGER CHECK(consistent_current_projection),
    supported_version_residency INTEGER CHECK(supported_version_residency)
);
INSERT OR ROLLBACK INTO tier_guard(expected_zip_store)
SELECT max(version) IS 'm20261204_000004_zip_store' FROM main.seaql_migrations;

-- SQLite does not expose trigger event columns separately from the trigger SQL.
INSERT OR ROLLBACK INTO tier_guard(known_object_version_triggers)
SELECT NOT EXISTS (
    SELECT 1 FROM main.sqlite_schema WHERE type='trigger' AND (
        (tbl_name='objects' COLLATE NOCASE AND name NOT IN
            ('hot_unpin_object_delete','hot_unpin_object_change','hot_reprotect_objects_i','hot_reprotect_objects_u')) OR
        (tbl_name='object_versions' COLLATE NOCASE AND name NOT IN
            ('hot_unpin_version_delete','hot_unpin_version_change','hot_reprotect_object_versions_i','hot_reprotect_object_versions_u'))
    )
);
INSERT OR ROLLBACK INTO tier_guard(consistent_current_projection)
SELECT NOT EXISTS (
    SELECT 1 FROM main.object_versions v LEFT JOIN main.objects o ON o.id=v.object_id
    WHERE v.kind='object' AND (o.id IS NULL OR (v.bucket,v.key,v.is_latest) IS NOT (o.bucket,o.key,o.is_latest))
) AND NOT EXISTS (
    SELECT 1 FROM main.objects o WHERE o.is_latest
      AND EXISTS (SELECT 1 FROM main.object_versions v WHERE v.bucket=o.bucket AND v.key=o.key)
      AND NOT EXISTS (SELECT 1 FROM main.object_versions v WHERE v.bucket=o.bucket AND v.key=o.key
                      AND v.is_latest AND v.kind='object' AND v.object_id=o.id)
);
INSERT OR ROLLBACK INTO tier_guard(supported_version_residency)
SELECT NOT EXISTS (
    SELECT 1 FROM main.object_versions v WHERE v.kind='object' AND NOT EXISTS (
        SELECT 1 FROM main.version_residencies r JOIN main.objects o ON o.id=r.object_id AND o.cid=r.cid
        JOIN main.physical_residencies p ON (p.tier,p.cid)=(r.primary_tier,r.cid)
        JOIN main.residency_references h ON h.owner_kind='version' AND h.reason='retained_version'
            AND h.owner_id=v.id AND h.version_row_id=v.id AND h.object_id=o.id
            AND (h.tier,h.cid)=(r.primary_tier,r.cid)
        WHERE r.version_row_id=v.id AND r.object_id=v.object_id AND r.revision>0
          AND ((r.primary_tier='hot' AND r.storage_class='STANDARD') OR
               (r.primary_tier='cold' AND r.storage_class='STANDARD_IA'
                AND p.verification_state='verified' AND length(p.node_identity)>0
                AND length(p.verification_receipt)>0 AND p.verified_at IS NOT NULL))
    )
);
DROP TABLE temp.tier_guard;

ALTER TABLE main.object_versions ADD COLUMN storage_tier TEXT NOT NULL DEFAULT 'hot' CHECK (storage_tier IN ('hot','cold'));
UPDATE main.object_versions AS v SET storage_tier='cold' FROM main.version_residencies AS r
WHERE r.version_row_id=v.id AND r.primary_tier='cold';
-- A key with no version history still uses its original legacy visibility flag.
UPDATE main.objects AS o SET is_latest=FALSE WHERE o.is_latest AND EXISTS (
    SELECT 1 FROM main.object_versions v WHERE v.bucket=o.bucket AND v.key=o.key AND v.object_id=o.id
);

INSERT INTO main.seaql_migrations(version,applied_at) VALUES ('m20261204_000005_version_tier',unixepoch());
COMMIT;
