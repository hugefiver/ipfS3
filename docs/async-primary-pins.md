# Asynchronous primary pins

By default, ordinary S3 PUT and multipart requests wait for the primary Kubo pin. A synchronous pin failure fails the request. To acknowledge the upload before pinning, disable periodic and manual garbage collection on the primary Kubo, then configure every gateway sharing that database and Kubo repository:

```toml
[storage]
primary_pin_mode = "async"
```

`IPFS_S3_PRIMARY_PIN_MODE=async` overrides the TOML setting. Use `sync` to restore synchronous writes. Before starting the new gateway against an existing database, stop the old gateway and run `ipfs-s3-gateway --upgrade-database` against the same database. Fresh databases are initialized on startup.

## Uploads and retention

- PUT returns its CID/ETag after Kubo finishes the add and the object metadata and primary pin job commit together.
- UploadPart returns the part CID after one unpinned add and the part record commit. It does not create a pin job. Plaintext Complete reuses a single part CID or links the selected parts, in order, under a UnixFS File root. It does not download the part bodies.
- SSE-S3 and SSE-C retain their normal key checks and authenticated encryption. Encrypted Complete decrypts the selected parts and re-encrypts a single object stream; its CID identifies ciphertext.
- Only the published final root is queued for recursive pinning. Matching CIDs share one job. Overwrite and abort do not unpin shared part CIDs. Copy, imports, legacy ZIP and remote backup policy keep their existing behavior.

**Keep primary Kubo GC disabled while unpinned data is needed.** This includes open multipart uploads, publication in progress, and roots pending, claimed, retrying or failed. An empty queue alone does not establish that GC is safe. Switching back to `sync` does not pin parts left by earlier uploads: finish or abort those uploads and drain outstanding work before enabling GC.

## Inspect and recover jobs

```sql
SELECT state, COUNT(*) FROM primary_pins GROUP BY state;
SELECT cid, state, attempts, available_at FROM primary_pins WHERE state <> 'pinned';
```

`pending` includes retries; `available_at` is a Unix timestamp (zero means immediately eligible). For `claimed` it is the lease expiry. Workers resume abandoned claims after expiry, including after a gateway restart. Only a recursive pin reply acknowledging the requested CID records `pinned`. The worker retries failures with exponential backoff, up to eight attempts per CID; `failed` requires operator attention. Workers also drain existing jobs when new writes use `sync`.

For failed roots, restore access to the primary Kubo and any missing blocks first. Publishing the CID again requeues a failed job. To retry an existing failed job without creating another S3 version, use a parameterized update with the affected CID:

```sql
UPDATE primary_pins SET state='pending', attempts=0, available_at=0
WHERE cid=$1 AND state='failed';
```
