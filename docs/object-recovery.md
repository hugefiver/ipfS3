# Check, repair or promote an object

Use signed S3 SigV4 requests. A status check requires `GetObject` and `GetPinningStatus` on the selected version. Repair and promotion also require `PutObject` independent of public ACL grants. Omit `versionId` for the current object or supply an exact version, including `null` when applicable.

```http
GET /assets/site/index.html?ipfs3-recovery
GET /assets?ipfs3-recovery&cid=<file-cid>&prefix=site%2F
```

The second form requires `ListObjectsV2` and selects the first authorized current object matching the CID. Use the key form to inspect a particular owner's backup references. The gateway checks the configured nodes offline after authorization.

- `hot` and `cold` report `complete`, `incomplete`, `unavailable` or `unconfigured`. Completeness describes local blocks; it is not a promise of future retention.
- `primary` and `storage_class` select the read path. `verification` and `verified_at` describe recorded residency, separate from the live probe.
- `references` shows unexpired backup references and provider acknowledgments. An acknowledgment is not a live download check.
- `last_recovery` is null until an outcome is recorded, then includes `operation`, `source`, `status` and `at` for this version.

## Manual recovery

```http
POST /assets/site/index.html?ipfs3-recovery=repair
POST /assets/site/index.html?ipfs3-recovery=promote&versionId=<version-id>
```

`repair` restores the existing primary. `promote` changes a cold version from `STANDARD_IA` to `STANDARD` in place. Neither creates a new object version nor changes its content, ETag, timestamps, encryption, tags or logical quota. Promotion leaves the cold copy in place. Lifecycle rules still apply.

Recovery first tries to pin and verify existing local blocks. If necessary it copies the DAG from the other configured tier or restores an active, accepted independent Kubo RPC backup for that object. Other providers are listed for inspection only. There is no automatic public gateway fetch.

Successful responses report `repaired`, `promoted` or `already_hot`. If the result is `failed`, check node availability and the backup's eligibility, then repeat the POST. For `stale`, check which version is current before retrying. A concurrent replacement must not redirect recovery to the replacement version.

## Opt in on GET

Add `ipfs3-on-read=repair`, `promote` or `both` to a signed proxy GET. Without it, reads retain the usual tier selection and do not initiate recovery.

- `repair`: read local blocks only, even on hot storage, so missing blocks do not wait for a network fetch. If opening the content stream fails, start or join a repair for this version. After success, reopen the same CID and byte range once. If the stream fails or ends short after the response starts, discard the partial response. Repair can run asynchronously; check status before retrying.
- `promote`: after a successful cold read, schedule promotion. The current response still reports `STANDARD_IA`. A later status check or HEAD shows the new class after commit.
- `both`: enable both behaviors. A redirect does not read content through the gateway. Use `x-ipfs3-download-gateway: proxy` to force proxy delivery.

For legacy SSE-C objects without a stored key fingerprint, the gateway must read the ciphertext to authenticate the key before starting automatic recovery. If local blocks are missing, run a manual repair first.

Automatic work is best effort. Each gateway combines simultaneous requests for one version, runs up to four transfers and skips new work when full. Shutdown cancels outstanding automatic transfers. Use the manual operation when you need an immediate result.
