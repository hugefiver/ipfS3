# Bucket storage quota

A bucket quota limits the logical bytes in published S3 object versions. New buckets have no limit by default. To set a limit, run a controlled SQL update against the gateway's metadata database (SQLite or PostgreSQL):

```sql
-- Allow 1 GiB in the paste bucket.
UPDATE buckets SET quota_bytes = 1073741824 WHERE name = 'paste';
SELECT name, used_bytes, quota_bytes FROM buckets WHERE name = 'paste';
```

Use a nonnegative integer for `quota_bytes`. Set it to `0` to stop net growth or `NULL` to remove the limit. The change takes effect when the SQL transaction commits. Lowering a limit leaves existing objects readable and allows deletions, smaller replacements and writes with no net growth. Change only `quota_bytes`. While the limit is `NULL`, `used_bytes` is not maintained: it can be zero or a historical count. Enabling a limit recalculates usage from all addressable versions before the update commits, including publications that finished while it waited. No write shutdown is required. Use PostgreSQL `READ COMMITTED` (the default) to enable a quota; `REPEATABLE READ` and `SERIALIZABLE` cannot refresh an earlier snapshot and reject this change.

To read an unlimited bucket's actual logical usage at the query's snapshot without changing its quota, sum the published versions:

```sql
SELECT COALESCE(SUM(o.size), 0) AS live_used_bytes
FROM object_versions v JOIN objects o ON o.id = v.object_id
WHERE v.bucket = 'paste' AND v.kind = 'object';
```

## What counts

Each addressable object version counts at its plaintext size, including noncurrent versions and copies of the same CID. With versioning enabled, overwriting a key adds a charged version. With versioning suspended, a write replaces the null version and retains named versions. Delete markers use zero bytes. Creating one frees only the null version it actually replaces; permanently deleting a version frees that version's bytes. Lifecycle expiry uses the same rules.

A completed multipart upload counts only the selected parts' combined plaintext size. Uncompleted parts, directory DAGs, backup pins and replicas do not count. A ZIP publication charges the source when published and the successful output objects, applying replacements across the entire batch. Skipped or failed entries add no bytes.

## When the limit is enforced

For a quota-enabled bucket, PUT, CopyObject, import, multipart completion and ZIP publication settle their net byte change against the bucket counter in the same transaction that publishes the versions. Concurrent gateways cannot spend the same remaining quota twice. A publication that reaches the exact limit succeeds. A positive net change above the limit returns S3 `QuotaExceeded` (HTTP 403); no new S3 versions become visible, and the previous versions and usage remain intact. Asynchronous imports record terminal failure `quota_exceeded`.

The quota protects published metadata, not upload bandwidth or physical Kubo space: content may already have reached Kubo before publication is rejected. Keep request-size and ZIP extraction limits for those resources. Once a limit is active, publications and deletions update usage by their net byte change without scanning the bucket.
