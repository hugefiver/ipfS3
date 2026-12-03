.bail on
-- Stop all writers, take a restorable backup, and open the existing file with mode=rw.
PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TEMP TABLE publication_guard (expected_compact_store INTEGER CHECK (expected_compact_store));
INSERT OR ROLLBACK INTO publication_guard
SELECT max(version) IS 'm20261204_000001_compact_store' FROM main.seaql_migrations;
DROP TABLE temp.publication_guard;

-- A constant default permits ADD COLUMN without replacing this cascading FK parent.
ALTER TABLE main.buckets ADD COLUMN incarnation TEXT NOT NULL DEFAULT '';
UPDATE main.buckets SET incarnation = lower(hex(randomblob(16)));
CREATE UNIQUE INDEX main.uq_buckets_incarnation ON buckets(incarnation);
CREATE TRIGGER main.bucket_incarnation_insert AFTER INSERT ON buckets
FOR EACH ROW WHEN NEW.incarnation = ''
BEGIN
    UPDATE buckets SET incarnation = lower(hex(randomblob(16))) WHERE name = NEW.name;
END;

CREATE TRIGGER main.bucket_quota_enable
AFTER UPDATE OF quota_bytes ON buckets
FOR EACH ROW WHEN OLD.quota_bytes IS NULL AND NEW.quota_bytes IS NOT NULL
BEGIN
    UPDATE buckets SET used_bytes = (
        SELECT COALESCE(SUM(o.size), 0)
        FROM object_versions v JOIN objects o ON o.id = v.object_id
        WHERE v.bucket = NEW.name AND v.kind = 'object'
    ) WHERE name = NEW.name;
END;

INSERT INTO main.seaql_migrations(version, applied_at)
VALUES ('m20261204_000002_bucket_publication', unixepoch());
COMMIT;
