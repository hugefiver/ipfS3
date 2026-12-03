# Online primary repository maintenance

Enabling one bucket gives the gateways exclusive management of the **whole primary Kubo repository**. `pin/rm` processes release events for enabled buckets; `repo/gc` can remove **any unpinned blocks in that repository**, including data unrelated to those buckets. The optional cold storage node is not the target of either operation.

## Enable

1. Use a dedicated primary Kubo repository. Keep `ipfs daemon --enable-gc=false`; exclude other RPC writers, unaffiliated pins, manual GC and external unpinned staging. Back up the repository and metadata before opting in. All gateway instances must point at the same primary repo and durable SQLite database or PostgreSQL schema. Do not use separate databases or `sqlite::memory:` for shared/persistent storage.
2. If the database uses an older schema, follow the [offline upgrade procedure](database-storage.md#upgrade-an-existing-database). Deploy this version on **every** instance before enabling the first bucket. Distinct deployments must not share a primary repository.
3. As a trusted database operator, insert the bucket into the allowlist. The list starts empty. Removing the row stops further release events for that bucket. Before disabling the last bucket, resolve outstanding unpin outcomes; wait for any maintenance already dispatched to finish.

```sql
INSERT INTO hot_unpin_buckets(bucket) VALUES ('photos') ON CONFLICT DO NOTHING;
-- Disable this bucket:
DELETE FROM hot_unpin_buckets WHERE bucket='photos';
```

Configure the same scheduling policy on the gateways. The following values are the defaults:

```toml
[repo_maintenance]
poll_interval_secs = 30
gc_min_interval_secs = 3600
gc_pressure_percent = 90
```

Intervals are positive seconds; pressure is `1..100`, inclusive. Cold GC requires Kubo `repo/stat?size-only=true` to report `RepoSize / StorageMax` at or above the threshold and the minimum interval since the last completed GC to have elapsed. An unavailable or unlimited capacity reading cannot trigger GC. A hot batch needs due release events, not pressure. No maintenance RPC is sent when the allowlist is empty.

## What happens in a window

Each process registers once and uses a local reader/writer lock for mutations across **all** buckets. Before issuing a destructive RPC the scheduler claims a unique epoch in the shared database. Each instance can acknowledge that exact epoch only after obtaining its exclusive local lock. A new instance starts with writes closed. If an upload, background task or unreachable instance prevents the handshake, the scheduling owner skips this attempt before dispatch. Ordinary reads continue; a new mutation at a gateway draining or holding its local lock receives S3 `503 ServiceUnavailable` and can be retried. Ongoing uploads do not wait for pins in async mode.

The hot worker checks the batch's CIDs against holders before unpinning. Cold GC additionally checks open multipart uploads (including uploads in other buckets), unconfirmed or failed primary pins, import/ZIP staging and root recovery obligations, and unresolved unpins. Live hot roots without a verification receipt can enter the normal recursive-pin worker in pages of 64. GC waits for confirmation; those pins run **outside** the maintenance window. A permitted cold window sends one `repo/gc` to the primary daemon and consumes its full response.

Reference identities are immutable: the gateway replaces a residency or pin owner by removing the old reference and inserting the new one. ZIP manifest CIDs and ZIP import source descriptors are fixed at insertion. Do not reassign these identities with direct SQL updates: the maintenance queues observe the supported insert and release operations.

## Inspect and recover

```sql
SELECT owner, last_gc FROM repo_maintenance WHERE id=1;
SELECT instance, parked FROM repo_gateways ORDER BY instance;
SELECT state, COUNT(*) FROM primary_pins GROUP BY state;
SELECT state, COUNT(*) FROM hot_unpin_receipts GROUP BY state;
SELECT bucket, COUNT(*) FROM multipart_uploads GROUP BY bucket;
```

`last_gc` is the database Unix time of the last confirmed GC (`0` means none). `owner` is the active maintenance epoch; `parked` is the last epoch a gateway acknowledged, not a timestamp. A dead gateway cannot acknowledge a future epoch. Clean shutdown removes its registration after workers and requests drain. A broken connection, incomplete GC stream, lost destructive RPC result or owner crash can leave the epoch in place. There is no expiry or startup takeover.

Only an operator with control of **all** gateway processes and the daemon may clear a fence:

1. Stop traffic and all gateway processes, including isolated replicas; fence hosts from the database and Kubo if their shutdown cannot be established. Verify that no old process can resume.
2. Verify that Kubo has finished any prior GC or unpin. If the outcome cannot be established, stop the daemon, confirm it has exited, then restart the same repository with daemon GC disabled. Inspect backups and restore missing required blocks/pins before resuming. Restarting Kubo ends old requests; it does not restore removed data.
3. Inspect outstanding hot-unpin receipts and retry or restore the affected CIDs under the [hot unpin recovery procedure](hot-unpin.md). Resolve failed async pins using [primary pin recovery](async-primary-pins.md). Never mark a root pinned solely to unblock GC.
4. With every gateway still stopped, remove only the confirmed obsolete registrations and clear only the observed epoch, in one transaction. Bind the values from the queries above; check the affected rows before committing. If the owner has changed, roll back and re-establish isolation. If there is no owner, omit the epoch update.

```sql
BEGIN;
DELETE FROM repo_gateways WHERE instance=$1;
-- Repeat the registration removal for each confirmed stopped instance.
UPDATE repo_maintenance SET owner=NULL WHERE id=1 AND owner=$1; -- bind the observed epoch here
COMMIT;
```

Restart the gateways. Each receives a new registration. If healthy writers are busy or a durable recovery obligation remains, maintenance will continue to skip rather than reclaim unprotected data.
