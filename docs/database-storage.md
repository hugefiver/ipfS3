# Database storage and upgrades

The gateway keeps S3 metadata and durable work in SQLite or PostgreSQL. Object bytes live in Kubo. Use a persistent SQLite URL for data you want to keep (for example, `sqlite:///data/ipfs-s3.db?mode=rwc` in Docker), or provision a PostgreSQL database and schema before starting the gateway.

Each gateway process uses up to 16 PostgreSQL connections. When sizing the database connection limit, allow for all gateway replicas and other database clients.

## Initialize an empty database

Start the gateway normally to initialize an empty database. Startup installs the current schema directly and records `m20261203_000001_repo_maintenance` in `seaql_migrations`. PostgreSQL serializes concurrent initialization with a transaction-scoped advisory lock. For an existing nonempty database, this version requires the latest ledger marker to be `m20261203_000001_repo_maintenance`; startup does not rerun DDL or audit the catalog.

## Upgrade an existing database

For an older database, drain and stop every gateway and worker that writes to it and take a restorable backup. Use the gateway binary built from [`bd6d731`](https://github.com/hugefiver/ipfS3/commit/bd6d731723d39e51065db336707633a89a4425d2) as the bridge. Follow [that version's database upgrade instructions](https://github.com/hugefiver/ipfS3/blob/bd6d731723d39e51065db336707633a89a4425d2/docs/database-storage.md#upgrade-an-existing-database) for the source schema, including any earlier upgrade steps. Keep writers stopped until the upgrade succeeds and every gateway can switch to the current version. Never edit `seaql_migrations` by hand: changing the marker does not migrate the schema or data.

## Confirm the database version

With the **current** binary, `--upgrade-database` only checks that the configured database is already at `m20261203_000001_repo_maintenance`. It is read-only: it cannot create a SQLite file, initialize an empty database, or upgrade an older schema. Check `storage.database_url` and any `IPFS_S3_DATABASE_URL` override before running it:

```powershell
$env:IPFS_S3_CONFIG = "C:\gateway\config.toml"
ipfs-s3-gateway --upgrade-database
```

## Durable import requests

`import_jobs` holds scheduling, claim epochs, progress, destination identity, idempotency keys, and terminal state. Its one-to-one `import_job_requests` row holds the frozen source value, content type, metadata, tags, and pin or ZIP inputs. Admission commits both together, and deleting a job cascades to its request. The request keeps SQL text and nullable cells. ZIP capture carries the frozen options used at execution instead of applying live defaults to an already admitted job.

The worker first selects bounded candidate pages and loads complete requests only for jobs it claims. It reads large request values in bounded byte slices and decodes UTF-8 after reassembly. Renewal, progress, and ownership checks don't load or rewrite full request bodies. Status queries project only the state and capture fields needed for the response. See the [import request and status contract](../README.md#durable-ipfs3-import).
