CREATE FUNCTION bucket_quota_enable() RETURNS trigger LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT SET row_security = off AS $$
BEGIN
    IF current_setting('transaction_isolation') IN ('repeatable read', 'serializable') THEN
        RAISE EXCEPTION 'Enabling a bucket quota requires READ COMMITTED' USING ERRCODE = '25000';
    END IF;
    -- A separate query in this volatile function sees publishers that committed
    -- while the outer UPDATE waited for the bucket row lock.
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
