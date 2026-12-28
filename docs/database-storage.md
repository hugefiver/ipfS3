# Database storage and upgrades

The gateway keeps S3 metadata and durable work in SQLite or PostgreSQL. Object bytes live in Kubo. Use a persistent SQLite URL for data you want to keep (for example, `sqlite:///data/ipfs-s3.db?mode=rwc` in Docker), or provision a PostgreSQL database and schema before starting the gateway.

Each gateway process uses up to 16 PostgreSQL connections. When sizing the database connection limit, allow for all gateway replicas and other database clients.

## Initialize an empty database

Start the gateway normally to initialize an empty database. Startup installs the current schema directly and records `m20261204_000006_hot_events` in `seaql_migrations`. PostgreSQL serializes concurrent initialization with a transaction-scoped advisory lock. For an existing nonempty database, this version requires that same latest marker; startup does not rerun DDL or audit the catalog.

## Upgrade an existing database

Stop all gateway replicas, workers and other writers. Take a restorable backup and read the latest marker in the gateway's database and schema:

```sql
SELECT version FROM seaql_migrations ORDER BY version DESC LIMIT 1;
```

Run only the commands for your backend, from the repository root. Keep writers stopped across all required steps. For PostgreSQL, use the gateway's database, role and schema search path. For SQLite, `mode=rw` prevents creating a file at a mistyped path.

1. **If the marker is `m20261203_000001_repo_maintenance`**, first run the compact step. It moves frozen multipart contracts and exact replay responses onto their upload intake rows. A mismatched identity or incomplete response stops the transaction. If the marker is already `m20261204_000001_compact_store`, skip to step 2.

   ```powershell
   sqlite3 -bail 'file:/absolute/path/to/ipfs-s3.db?mode=rw' '.read scripts/schema/compact-sqlite.sql'
   # or, on PostgreSQL:
   psql -X --dbname "$env:IPFS_S3_DATABASE_URL" --file scripts/schema/compact-postgres.sql
   ```

2. **From `m20261204_000001_compact_store`**, run the bucket publication step. It assigns each existing bucket an incarnation, installs [quota activation](bucket-quota.md), and keeps existing limits, counters, object versions, receipts and in-flight work.

   ```powershell
   sqlite3 -bail 'file:/absolute/path/to/ipfs-s3.db?mode=rw' '.read scripts/schema/bucket-publication-sqlite.sql'
   # or, on PostgreSQL:
   psql -X --dbname "$env:IPFS_S3_DATABASE_URL" --file scripts/schema/bucket-publication-postgres.sql
   ```

3. **From `m20261204_000002_bucket_publication`**, run `inline-config-sqlite.sql` or `inline-config-postgres.sql` from `scripts/schema/` with the same command for your backend. This moves CORS and lifecycle configuration to the bucket row and the frozen import inputs to the job row. Configuration revisions, scan leases, timestamps and private input text are retained.
4. **From `m20261204_000003_inline_config`**, run `unify-zip-sqlite.sql` or `unify-zip-postgres.sql`. ZIP v1 and v2 share a task and manifest without changing either wire protocol. A v2 upload that has not prepared a manifest remains distinguishable from an empty published archive. Existing multipart XML and response headers are retained. If a project's ZIP table has local extensions, review their dependencies before upgrading.
5. **From `m20261204_000004_zip_store`**, run `version-tier-sqlite.sql` or `version-tier-postgres.sql`. Disk placement and current-version selection move to the version row. Shared physical receipts, transition holds and unversioned legacy visibility remain intact. Inconsistent current projections or unverifiable cold records stop the upgrade.

6. **From `m20261204_000005_version_tier`**, run `hot-events-sqlite.sql` or `hot-events-postgres.sql`. Gateway writers now enqueue releases and restore primary pins in their own transactions. The existing cleanup queue, unresolved unpin receipts and multi-gateway maintenance fence stay in place; all writers must switch together.

Each step commits its marker with its changes in one transaction. On failure, stop and inspect the reported error; do not edit the marker. After the last step, confirm the version with the new binary and restart every writer on that version. To roll back before reopening writes, restore the backup and use the previous binary. Restoring it after reopening writes would discard newer data.

For layouts older than `m20261203_000001_repo_maintenance`, first follow the [database upgrade instructions for `bd6d731`](https://github.com/hugefiver/ipfS3/blob/bd6d731723d39e51065db336707633a89a4425d2/docs/database-storage.md#upgrade-an-existing-database) to reach that marker, then run the remaining steps above.

## Confirm the database version

With the **current** binary, `--upgrade-database` only checks that the configured database is already at `m20261204_000006_hot_events`. It is read-only: it cannot create a SQLite file, initialize an empty database, or upgrade an older schema. Check `storage.database_url` and any `IPFS_S3_DATABASE_URL` override before running it:

```powershell
$env:IPFS_S3_CONFIG = "C:\gateway\config.toml"
ipfs-s3-gateway --upgrade-database
```

## Optional operation data

The first authorized [snapshot save or annotation](snapshots-and-migration.md) installs `directory_snapshot_details`. The first recorded [repair or promotion](object-recovery.md) installs `recovery_outcomes`. These tables are optional for existing databases. Neither startup nor `--upgrade-database` creates them. The first write requires permission to create the table and reference its parent, or a DBA can pre-create it using the definitions in [snapshot details](../src/store/directory_roots/details.rs) and [recovery outcomes](../src/store/residency/outcomes.rs). Include both tables in backups when present. Releasing a root or deleting a version removes the associated details.

## Metadata relationships

- `object_versions` records each version or delete marker under a bucket and key. A content version references `objects`; a delete marker has no content row. The latest and public-version indexes support lookups without loading the version history.
- `object_versions.storage_tier` selects the primary tier. New hot versions need no separate placement or verification rows. A verified physical copy is shared by `(tier, CID)`; cold transitions retain their verification, revision and holds. Deleting one version does not release blocks another owner still uses.
- A ZIP v2 multipart upload has one `zip_v2_mpu_intakes` row. The first Complete freezes the ordered parts contract there. Successful publication stores the response XML and headers in that row, in the same transaction that removes the active upload. A retry can return the original response after a restart. ZIP targets reference the manifest entry that identifies their execution and output.
- `pin_refs` records per-owner backup demand; `pin_resources` tracks work shared by that provider and CID. A primary pin, a remote backup acknowledgment, and a pending unpin are distinct states. See [repository maintenance](repository-maintenance.md) for the release and recovery operations.

## Durable import requests

`import_jobs` stores the frozen source, metadata, tags, and pin or ZIP inputs on the same row as the claim epoch, progress, idempotency key and terminal state. The worker uses the options captured at admission even if the gateway configuration changes. Public status queries do not fetch the private source or the full request.

The worker first selects bounded candidate pages and loads complete requests only for jobs it claims. It reads large request values in bounded byte slices and decodes UTF-8 after reassembly. Renewal, progress, and ownership checks don't load or rewrite full request bodies. Status queries project only the state and capture fields needed for the response. See the [import request and status contract](../README.md#durable-ipfs3-import).
