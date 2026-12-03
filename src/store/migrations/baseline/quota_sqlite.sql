CREATE TRIGGER bucket_incarnation_insert
AFTER INSERT ON buckets FOR EACH ROW WHEN NEW.incarnation = ''
BEGIN
    UPDATE buckets SET incarnation = lower(hex(randomblob(16))) WHERE name = NEW.name;
END;

CREATE TRIGGER bucket_quota_enable
AFTER UPDATE OF quota_bytes ON buckets
FOR EACH ROW WHEN OLD.quota_bytes IS NULL AND NEW.quota_bytes IS NOT NULL
BEGIN
    UPDATE buckets SET used_bytes = (
        SELECT COALESCE(SUM(o.size), 0)
        FROM object_versions v JOIN objects o ON o.id = v.object_id
        WHERE v.bucket = NEW.name AND v.kind = 'object'
    ) WHERE name = NEW.name;
END;
