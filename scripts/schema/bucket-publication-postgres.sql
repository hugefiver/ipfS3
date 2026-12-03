-- Stop all writers and take a restorable backup before running with psql -X -f.
\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.current_schema() AS target_schema \gset
SET LOCAL search_path TO :"target_schema", pg_temp;
SET LOCAL row_security = off;
LOCK TABLE :"target_schema".seaql_migrations IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT max(version) FROM seaql_migrations) IS DISTINCT FROM 'm20261204_000001_compact_store' THEN
        RAISE EXCEPTION 'Expected latest migration m20261204_000001_compact_store in schema %', current_schema();
    END IF;
END $$;

ALTER TABLE :"target_schema".buckets ADD COLUMN incarnation TEXT NOT NULL DEFAULT (gen_random_uuid()::text);
CREATE UNIQUE INDEX uq_buckets_incarnation ON buckets(incarnation);

CREATE FUNCTION bucket_quota_enable() RETURNS trigger LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT SET row_security = off AS $$
BEGIN
    IF current_setting('transaction_isolation') IN ('repeatable read', 'serializable') THEN
        RAISE EXCEPTION 'Enabling a bucket quota requires READ COMMITTED' USING ERRCODE = '25000';
    END IF;
    -- The publisher we waited for must be visible to the recount.
    SELECT COALESCE(SUM(o.size), 0) INTO NEW.used_bytes
    FROM object_versions v JOIN objects o ON o.id = v.object_id
    WHERE v.bucket = NEW.name AND v.kind = 'object';
    RETURN NEW;
END;
$$;
CREATE TRIGGER bucket_quota_enable
BEFORE UPDATE OF quota_bytes ON buckets
FOR EACH ROW WHEN (OLD.quota_bytes IS NULL AND NEW.quota_bytes IS NOT NULL)
EXECUTE FUNCTION bucket_quota_enable();

INSERT INTO :"target_schema".seaql_migrations(version, applied_at)
VALUES ('m20261204_000002_bucket_publication', extract(epoch FROM current_timestamp)::bigint);
COMMIT;
