# ipfS3

**English** · [简体中文](README.zh-CN.md) · [Esperanto](README.eo.md)

An S3-compatible object storage gateway backed by IPFS (Kubo). Upload and manage files with standard S3 tools (`aws cli`, SDKs, rclone), and read plaintext objects directly over IPFS by CID.

[![CI](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml/badge.svg)](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml)
[![License: AAAPL](https://img.shields.io/badge/License-AAAPL-blue.svg)](LICENSE.md)

## Features

- **S3 API** — Buckets, objects, batch delete, `ListObjects` v1/v2, multipart upload, versioning, tagging, bucket CORS, and SigV4 (including presigned GET/PUT).
- **[S3 client compatibility](docs/client-compatibility.md)** — Use conditional reads and writes, HTTP cache and download headers, `GetObjectAttributes`, `UploadPartCopy` and downloads by completed part number.
- **IPFS-native storage** — Kubo stores the bytes; SQLite or PostgreSQL stores metadata. The object's `ETag` is its CID. Read plaintext with `ipfs cat <cid>` on a node that has or can retrieve the blocks.
- **Optional encryption** — Plaintext by default; supports streaming AES-256-GCM encryption via SSE-S3 (`AES256`) and SSE-C, including encrypted byte-range reads.
- **Access control & limits** — Bucket ACLs (`private`, `authenticated-read`, `public-read`, `public-read-write`), local user/bucket/anonymous policies, offline temporary session credentials, bucket storage quotas, and per-caller rate limits.
- **IPFS gateway redirects** — Optionally answer `GetObject` with `307 Temporary Redirect` to an IPFS HTTP gateway, matched by bucket, prefix, filename glob, user, or anonymous caller. Clients can override with `X-IPFS3-Download-Gateway: prefer | require | proxy`.
- **Remote pinning** — Async backup pinning to Pinata, Filebase, remote Kubo RPC, or IPFS Cluster with per-policy or per-tag TTLs (`ipfs-s3:pin`, `ipfs-s3:duration`, `ipfs-s3:retain-until`).
- **[Asynchronous primary pins](docs/async-primary-pins.md)** — Opt-in PUT and multipart uploads finish on the Kubo CID and metadata commit. Only the final root is queued; plaintext multipart completion links the parts without re-uploading their bytes. Keep periodic daemon GC disabled; use [coordinated repository maintenance](docs/repository-maintenance.md) for online reclamation.
- **Lifecycle & tiering** — Expiration, incomplete multipart cleanup, and `STANDARD` → `STANDARD_IA` transitions to an optional cold Kubo node.
- **Imports, ZIP extraction & directory CIDs** — Async CID or allowlisted HTTPS imports, server-side ZIP extraction with optional UnixFS directory roots, and on-demand UnixFS directory CIDs from `ListObjectsV2`.
- **Static Pastebin** — Includes a zero-backend static web UI in [`pastebin/`](pastebin/README.md) for publishing text, files, encrypted shares (client-side E2EE), and ZIP directories.

## IPFS workflows

Use path-style requests and sign the full query with S3 SigV4. The examples show the HTTP method and request target; each guide covers permissions and request bodies.

| Task | Example request |
| --- | --- |
| [Find files or preview a batch copy or move](docs/file-management.md) | `GET /assets?ipfs3-search&prefix=site%2F&suffix=.html` |
| [Keep the ZIP and its contents in separate buckets](docs/direct-zip.md) | `PUT /archives/release.zip?decompress-zip=site%2F&ipfs3-zip-target-bucket=assets` |
| [Save, compare or restore a directory snapshot](docs/snapshots-and-migration.md) | `POST /assets?ipfs3-snapshot=save&prefix=site%2F` |
| [Sync files or migrate with CAR and a manifest](docs/snapshots-and-migration.md#synchronize-a-manifest) | `GET /assets?ipfs3-export=manifest&prefix=site%2F` |
| [Check replicas, repair or promote a cold version](docs/object-recovery.md) | `GET /assets/site/index.html?ipfs3-recovery` |

You can also [publish a retained snapshot to IPNS](docs/snapshots-and-migration.md#publish-a-retained-site) with a dedicated Kubo key. Publishing is disabled by default.

## Quick Start

### Docker Compose (local / SQLite)

```bash
git clone https://github.com/hugefiver/ipfS3.git
cd ipfS3
cp .env.example .env
docker compose -f docker-compose.yml up -d --build --wait
curl -fsS http://127.0.0.1:9000/ready  # READY
```

Use an isolated development host. The bundled [`config.docker.toml`](config.docker.toml) uses `test` / `test`, and Compose publishes Kubo RPC on port 5001. Keep RPC private. For custom S3 credentials, set `IPFS_S3_CONFIG_FILE` to a TOML file with your own `[[auth.credentials]]` and set a unique 64-hex-character `IPFS_S3_MASTER_KEY` in `.env` before the first upload. To enable Cloudflare Tunnel, set `CLOUDFLARE_TUNNEL_TOKEN` and run `docker compose --profile tunnel up -d`.

For production deployments, use [`docker-compose.postgres.yml`](docker-compose.postgres.yml) (single gateway + PostgreSQL 18 + Kubo) or [`docker-compose.multi-gateway.yml`](docker-compose.multi-gateway.yml) (two gateways behind Nginx sharing PostgreSQL + Kubo).

An empty database is initialized on startup. Before starting this version against an older database, follow the [offline upgrade procedure](docs/database-storage.md#upgrade-an-existing-database).

### Use with AWS CLI

```bash
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1

endpoint=http://127.0.0.1:9000
aws --endpoint-url "$endpoint" s3 mb s3://my-bucket
printf 'Hello, ipfS3!\n' | aws --endpoint-url "$endpoint" s3 cp - s3://my-bucket/hello.txt
aws --endpoint-url "$endpoint" s3 ls s3://my-bucket/
```

### Read via IPFS

Use a signed HEAD to get the CID, then fetch the same file through the local Kubo gateway:

```bash
cid=$(aws --endpoint-url "$endpoint" s3api head-object --bucket my-bucket --key hello.txt \
  --query ETag --output text | tr -d '"')
curl -fsS "http://127.0.0.1:8080/ipfs/$cid"
```

Direct IPFS reads bypass S3 policies. Anyone who knows a plaintext CID and can reach the blocks can read the file. For an encrypted object, the CID identifies ciphertext.

## Configuration

Settings load from `config.toml` (or `IPFS_S3_CONFIG`) and can be overridden with environment variables. See [`config.example.toml`](config.example.toml) for the full schema.

| Environment Variable | Purpose | Default |
| --- | --- | --- |
| `IPFS_S3_CONFIG` | Path to TOML config file | `config.toml` |
| `IPFS_S3_BIND` | S3 HTTP listen address | `0.0.0.0:9000` |
| `IPFS_S3_KUBO_RPC_URL` | Primary Kubo RPC URL | `http://127.0.0.1:5001` |
| `IPFS_S3_COLD_KUBO_RPC_URL` | Independent Kubo node for `STANDARD_IA` | disabled |
| `IPFS_S3_PRIMARY_PIN_MODE` | [Primary pinning](docs/async-primary-pins.md): `sync` or `async` | `sync` |
| `IPFS_S3_DATABASE_URL` | SQLite or PostgreSQL URL | `sqlite::memory:` |
| `IPFS_S3_ACCESS_KEY_ID` | Static S3 access key | `test` |
| `IPFS_S3_SECRET_ACCESS_KEY` | Static S3 secret key | `test` |
| `IPFS_S3_MASTER_KEY` | 64-char hex key for SSE-S3 & SSE-C fingerprints | all zeros (dev only) |
| `IPFS_S3_METRICS_BIND` | Optional Prometheus `/metrics` address | disabled |
| `IPFS_S3_TRUST_PROXY_HEADERS` | Trust reverse-proxy client IP headers for rate limits | `false` |

Health endpoints on the S3 port:
- `GET /health` — process liveness (`200 OK`)
- `GET /ready` — database readiness (`200 READY` / `503 NOT READY`)

`--ready-probe` checks `/ready` at the configured S3 bind address, using loopback for a wildcard bind (default `127.0.0.1:9000`). It bypasses proxies and redirects and succeeds only on `200` with the exact body `READY` within two seconds. `--config-explain` prints the effective non-secret config.

## Key Design Trade-offs

- **ETag = CID** — `ETag` is the IPFS CID rather than MD5. Clients that strictly check MD5 ETags may need that check disabled (see [client compatibility](docs/client-compatibility.md)).
- **Metadata in DB, bytes in Kubo** — Strong S3 consistency comes from SQLite/PostgreSQL transactions while Kubo stores content-addressed blocks.
- **Primary retention** — Deleting an object keeps its pin by default. Buckets on a dedicated repository can opt into [batch unpin and coordinated idle GC](docs/repository-maintenance.md). References in other buckets and versions still protect shared CIDs.
- **Fixed master key** — Keep `IPFS_S3_MASTER_KEY` unchanged for the lifetime of any encrypted objects; key rotation is not implemented.
- **Multipart completion** — Synchronous plaintext uploads use the same root CID as adding the whole file. [Async plaintext uploads](docs/async-primary-pins.md) can link part CIDs without reading the data again. Encrypted completion authenticates and re-encrypts the selected parts.

## Benchmarks

### Signed object I/O and part reads

Warp 1.3.1 ran each workload for 15 s (12–13 s analyzed) over SigV4 HTTP on a single Docker bridge. Both release builds used the same compiler and settings, separate initially empty PostgreSQL 18.7 databases and Kubo 0.43.2 repositories, and synchronous primary pins. The table shows one sequential comparison, with no reported errors in the measured runs. It is not a sustained-load result.

| Workload | Concurrency | `933bb8b` ops/s | `bcdbc87` ops/s | Request P90, before → after |
| --- | ---: | ---: | ---: | ---: |
| LIST 1,000 keys (keys/s) | 1 | 36,756.43 | 44,374.62 | 30.7 → 23.7 ms |
| PUT 64 KiB | 16 | 132.60 | 135.58 | 128.1 → 123.8 ms |
| GET 64 KiB (256 objects) | 16 | 962.75 | 3,280.85 | 47.4 → 6.5 ms |
| Mixed 256 KiB (256 objects, 45% GET / 30% STAT / 15% PUT / 10% DELETE) | 16 | 673.69 | 655.91 | GET: 48.0 → 5.2 ms |
| PUT 4 MiB | 8 | 101.19 | 90.59 | 86.0 → 99.6 ms |
| GET 4 MiB (64 objects) | 8 | 177.73 | 190.74 | 79.2 → 50.4 ms |
| STAT (1,000 objects, 1 KiB) | 16 | 5,481.70 | 4,711.96 | 3.7 → 4.8 ms |
| GET one of four 5 MiB parts | 4 | Invalid size | 27.69 | 214.1 ms |

Use `warp list --concurrent=1 --objects=1000 --max-keys=1000` to list 1,000 matching keys per request. In Warp 1.3.1 `--noprefix` writes root keys but lists the literal prefix `/`. `warp multipart --parts=4 --part.size=5MiB --concurrent=4` measures [part downloads](docs/client-compatibility.md#reading-completed-parts), not upload throughput. The older gateway returned all 20 MiB per request. Mixed throughput, STAT and large PUT were lower in this comparison.

Large PUT results varied with backend state. A reverse-order 20 s run on the populated repositories measured 60.44 vs 19.31 PUT/s. Alternating the two gateways against **one shared** database and Kubo repository for 12 s each gave 75.25–76.99 vs 71.28–76.41 PUT/s. These results do not establish a large-write speedup.

### ipfS3 `5122970`

Warp 1.3.1 ran each workload once, sequentially, over signed plaintext HTTP on a single-host Docker bridge. The gateway used PostgreSQL 18.7, Kubo 0.43.2 and default synchronous primary pins (0 errors on all completed workloads; gateway RSS ~49.6 MiB). Warp analyzed 57 s of the 60 s 64 KiB PUT run and 27 s of each 30 s run. MinIO and RustFS were not remeasured.

| Workload | Concurrency | Operations/s | MiB/s | Request P50 | vs `34a1f3a` |
| --- | ---: | ---: | ---: | ---: | --- |
| PUT 64 KiB | 16 | 60.14 | 3.76 | 260.3 ms | **2.51×** ops/s, **−65.9%** P50 (was 23.97 / 763.7 ms) |
| GET 64 KiB (256 objects) | 16 | 644.01 | 40.25 | 16.1 ms | Completed cleanly (previously timed out) |
| PUT 4 MiB | 8 | 49.36 | 197.43 | 156.2 ms | **1.24×** ops/s, **−14.5%** P50 (was 39.81 / 182.6 ms) |
| GET 4 MiB (64 objects) | 8 | 87.94 | 351.77 | 82.4 ms | 0.87× ops/s, +17.4% P50 (was 101.60 / 70.2 ms) |
| STAT (1,000 objects, 1 KiB) | 16 | 2,831.22 | — | 6.1 ms | **1.14×** ops/s (was 2,480.58 / 5.2 ms) |
| Mixed 256 KiB (45% GET, 30% STAT, 15% PUT, 10% DELETE; 256 objects) | 16 | 222.23 | 33.33 | — | 0.65× ops/s (was 341.29; separate host session) |

**What improved over `34a1f3a`:**

- **Write hot path:** Ordinary PUTs now commit with per-key publication instead of reserving destination/lease tables, skip per-write bucket usage updates when no quota is configured, store hot placement directly on `object_versions`, and replace hot business DML triggers with explicit transactional GC events. This lifted real-Kubo 64 KiB PUT from 23.97 to **60.14 obj/s** (2.51×) and cut P50 from 763.7 ms to **260.3 ms**, while 4 MiB PUT rose from 159.22 to **197.43 MiB/s** (+24.0%) and STAT rose to **2,831.22 obj/s** (+14.1%).
- **Metadata & SQL overhead (mock-Kubo paired check):** In a paired single-bucket signed 4 KiB PUT test (`8709a8c` → `d7b4437`, concurrency 8, 512 requests, local mock Kubo, Cargo `test` profile), observed SQL per PUT dropped **69.8%** on SQLite (`52.96 → 16.01`, `69.36 → 180.28 PUT/s`, 2.60×) and **68.5%** on PostgreSQL 18.7 (`53.98 → 17.01`, `24.77 → 211.62 PUT/s`, 8.54×). With real Kubo synchronous pinning, Kubo I/O remains the dominant bound on large objects and reads; GET 4 MiB and Mixed 256 KiB were lower than the earlier separate-session `34a1f3a` run.
- **Small GET completion:** 64 KiB GET at concurrency 16 now completes cleanly at **644.01 obj/s** (40.25 MiB/s, P50 16.1 ms) instead of stalling on response bodies.

Two workloads in this historical run had no valid throughput figure:

- **LIST, 1,000 keys (`--noprefix --max-keys 1000`):** Warp reported 39,298 errors (0.00 obj/s).
- **Multipart, 4 × 5 MiB:** Warp expected a 5 MiB part (`5,242,880` bytes) during download verification but received the full 20 MiB object (`20,971,520` bytes), reporting 499 errors. This run does not measure multipart upload throughput.

### Earlier cross-store comparison

Measured sequentially on a single-host Docker bridge network with `minio/warp 1.3.1` (plaintext HTTP, SigV4, 0 errors across all runs), comparing **ipfS3** ([`docker-compose.postgres.yml`](docker-compose.postgres.yml): PostgreSQL 18.7 + Kubo 0.43.2) against single-node **MinIO** (`RELEASE.2026-11-23`) and **RustFS** (`1.0.7`).

![S3 Benchmark Comparison: ipfS3 vs MinIO vs RustFS](docs/assets/benchmark-comparison.svg)

| Scenario | ipfS3 (PG18 + Kubo) | MinIO | RustFS | ipfS3 vs MinIO / RustFS |
| --- | --- | --- | --- | --- |
| PUT 64 KiB (`C=16`) | 51.3 obj/s · 3.2 MiB/s (P50 325.2 ms) | 1,180.4 obj/s · 73.8 MiB/s (P50 12.6 ms) | 597.5 obj/s · 37.3 MiB/s (P50 25.6 ms) | 0.04× / 0.09× |
| GET 64 KiB (`C=16`) | 766.3 obj/s · 47.9 MiB/s (P50 8.2 ms) | 6,939.6 obj/s · 433.7 MiB/s (P50 2.0 ms) | 9,291.7 obj/s · 580.7 MiB/s (P50 1.6 ms) | 0.11× / 0.08× |
| PUT 4 MiB (`C=8`) | 42.4 obj/s · 169.6 MiB/s (P50 188.0 ms) | 94.7 obj/s · 378.7 MiB/s (P50 123.1 ms) | 59.4 obj/s · 237.7 MiB/s (P50 154.9 ms) | 0.45× / 0.71× |
| GET 4 MiB (`C=8`) | 123.2 obj/s · 492.8 MiB/s (P50 57.7 ms) | 701.3 obj/s · 2,805.4 MiB/s (P50 11.3 ms) | 208.7 obj/s · 834.8 MiB/s (P50 37.2 ms) | 0.18× / 0.59× |
| Multipart 20 MiB (`4×5 MiB, C=8`) | 23.3 parts/s · 116.4 MiB/s (P50 95.6 ms) | 67.9 parts/s · 339.3 MiB/s (P50 66.2 ms) | 42.9 parts/s · 214.5 MiB/s (P50 113.1 ms) | 0.34× / 0.54× |
| Mixed 256 KiB (`45G/30S/15P/10D, C=16`) | 214.6 obj/s · 32.1 MiB/s | 2,183.2 obj/s · 327.5 MiB/s | 589.7 obj/s · 88.4 MiB/s | 0.10× / 0.36× |
| STAT 1K objects (`C=16`) | 1,489.5 obj/s (P50 10.4 ms) | 9,116.6 obj/s (P50 1.5 ms) | 9,969.5 obj/s (P50 1.4 ms) | 0.16× / 0.15× |
| LIST 1K objects (`C=8`) | 42,797 obj/s (P50 23.0 ms) | 32,655 obj/s (P50 29.8 ms) | 52,871 obj/s (P50 18.8 ms) | **1.31×** / 0.81× |

In the earlier comparison, gateway RSS was about 46.5 MiB. With SSE-S3 enabled, 4 MiB GET reached 414.8 MiB/s and PUT reached 93.2 MiB/s.

## Documentation

- [Configuration reference](config.example.toml) — full annotated TOML config (redirects, rate limits, pinning, lifecycle, ZIP, imports)
- [Local policies & bucket ACLs](docs/local-policies.md) — bucket ACLs, prefix/anonymous rules, tag conditions
- [Temporary sessions](docs/local-sessions.md) — offline STS-style session credentials
- [Bucket storage quotas](docs/bucket-quota.md) — per-bucket logical byte limits
- [Database storage & upgrades](docs/database-storage.md) — SQLite/PostgreSQL setup and schema migrations
- [Directory CID](docs/directory-cid.md) — generating a UnixFS directory CID for an S3 prefix
- [Remote pinning recovery](docs/pinning-recovery.md) — inspecting and recovering remote pin tasks
- [Client compatibility](docs/client-compatibility.md) — notes for AWS CLI, SDKs, and S3 clients
- [Static Pastebin](pastebin/README.md) — browser upload/share frontend and Cloudflare Pages deployment
- [Roadmap](ROADMAP.md) — planned features

## Development

Requires Rust 1.92+ (edition 2024).

```bash
cargo check
cargo test --lib --test integration
cargo run   # requires Kubo at http://127.0.0.1:5001
```

See [testing guidance](docs/testing.md) for PostgreSQL, Docker, and end-to-end suites.

## License

Copyright (c) 2026 hugefiver. Licensed under the [AAAPL](LICENSE.md) (Anti American AI Public License).
