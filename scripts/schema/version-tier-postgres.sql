-- Stop all writers and take a restorable backup. Run with psql -X -f.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;
LOCK TABLE :"target_schema".seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF (SELECT max(version) FROM seaql_migrations) IS DISTINCT FROM 'm20261204_000004_zip_store' THEN
        RAISE EXCEPTION 'Expected latest migration m20261204_000004_zip_store';
    END IF;
END $$;
LOCK TABLE object_versions, objects, version_residencies, physical_residencies, residency_references
    IN SHARE ROW EXCLUSIVE MODE;

DO $$ BEGIN
    -- Site-specific update hooks could suppress or redirect these metadata changes.
    IF EXISTS (
        SELECT FROM pg_trigger g WHERE g.tgrelid IN ('objects'::regclass,'object_versions'::regclass)
          AND NOT g.tgisinternal AND g.tgenabled IN ('O','A') AND (g.tgtype & 16)<>0
          AND (g.tgattr=''::int2vector OR (g.tgrelid='objects'::regclass AND
               (SELECT attnum FROM pg_attribute WHERE attrelid=g.tgrelid AND attname='is_latest')=ANY(g.tgattr)))
          AND NOT (g.tgrelid='objects'::regclass AND g.tgname IN ('hot_unpin_object_change','hot_reprotect_objects'))
    ) OR EXISTS (
        SELECT FROM pg_rewrite WHERE ev_class IN ('objects'::regclass,'object_versions'::regclass)
            AND ev_type='2' AND ev_enabled IN ('O','A')
    ) THEN RAISE EXCEPTION 'Unsupported update trigger or rule on objects or object_versions'; END IF;

    IF EXISTS (
        SELECT FROM object_versions v LEFT JOIN objects o ON o.id=v.object_id
        WHERE v.kind='object' AND (o.id IS NULL OR (v.bucket,v.key,v.is_latest)
                                  IS DISTINCT FROM (o.bucket,o.key,o.is_latest))
    ) OR EXISTS (
        SELECT FROM objects o WHERE o.is_latest
          AND EXISTS (SELECT FROM object_versions v WHERE v.bucket=o.bucket AND v.key=o.key)
          AND NOT EXISTS (SELECT FROM object_versions v WHERE v.bucket=o.bucket AND v.key=o.key
                          AND v.is_latest AND v.kind='object' AND v.object_id=o.id)
    ) THEN RAISE EXCEPTION 'Object identity or current projection conflicts with the version history'; END IF;

    IF EXISTS (
        SELECT FROM object_versions v WHERE v.kind='object' AND NOT EXISTS (
            SELECT FROM version_residencies r JOIN objects o ON o.id=r.object_id AND o.cid=r.cid
            JOIN physical_residencies p ON (p.tier,p.cid)=(r.primary_tier,r.cid)
            JOIN residency_references h ON h.owner_kind='version' AND h.reason='retained_version'
                AND h.owner_id=v.id AND h.version_row_id=v.id AND h.object_id=o.id
                AND (h.tier,h.cid)=(r.primary_tier,r.cid)
            WHERE r.version_row_id=v.id AND r.object_id=v.object_id AND r.revision>0
              AND ((r.primary_tier='hot' AND r.storage_class='STANDARD') OR
                   (r.primary_tier='cold' AND r.storage_class='STANDARD_IA'
                    AND p.verification_state='verified' AND length(p.node_identity)>0
                    AND length(p.verification_receipt)>0 AND p.verified_at IS NOT NULL))
        )
    ) THEN RAISE EXCEPTION 'Content version lacks matching primary residency, retained hold, or cold verification'; END IF;
END $$;

ALTER TABLE object_versions ADD COLUMN storage_tier TEXT NOT NULL DEFAULT 'hot' CHECK (storage_tier IN ('hot','cold'));
UPDATE object_versions v SET storage_tier='cold' FROM version_residencies r
WHERE r.version_row_id=v.id AND r.primary_tier='cold';
-- A key with no version history still uses its original legacy visibility flag.
UPDATE objects o SET is_latest=FALSE WHERE o.is_latest AND EXISTS (
    SELECT FROM object_versions v WHERE v.bucket=o.bucket AND v.key=o.key AND v.object_id=o.id
);

INSERT INTO seaql_migrations(version,applied_at)
VALUES ('m20261204_000005_version_tier',extract(epoch FROM current_timestamp)::bigint);
COMMIT;
