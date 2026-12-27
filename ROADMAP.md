# Roadmap

## Stability and performance

- [x] P0: Validate Nginx readiness before testing write isolation and signed read failover. Run ZIP v2, cross-replica multipart and lifecycle races, PostgreSQL residency and crash recovery in CI or release validation.
- [x] P1: Measure 1,000 matching keys per LIST and support [GET and HEAD by completed part number](docs/client-compatibility.md#reading-completed-parts), including versioned and encrypted objects.
- [x] P1: [Benchmark signed object workloads](README.md#benchmarks) with PostgreSQL and Kubo. Batch LIST and ZIP lookups, combine PostgreSQL PUT lock acquisition and reduce delayed writes at the end of streamed responses.
- [ ] P1: Track 4 MiB PUT variability, mixed write latency and STAT throughput under sustained load. Separate Kubo add and synchronous pin time from database lock waits and monitor resource reclamation.
- [ ] Follow-up: Exercise public ingress and rehearse coordinated recovery of PostgreSQL, Kubo and encryption keys, including encrypted reads after recovery.

## Implemented

### S3 operations

- Bucket creation, deletion, HEAD, listing and location (`us-east-1`).
- Object PUT, GET, HEAD, COPY, single and batch DELETE, ListObjects v1/v2 and per-version tags. The object ETag is its IPFS CID; standard PUT also returns the CID and its `ipfs://` URI in response headers.
- Multipart upload initiation, part upload, `ListParts`, completion and abort. [ListMultipartUploads](docs/local-policies.md#operations-spanning-multiple-resources) lists incomplete uploads by bucket and prefix; `ListParts` lists the parts of one upload. Encrypted parts must use the same SSE-C key as the upload.
- Bucket versioning (enable/suspend), `ListObjectVersions`, delete markers and exact-version operations.
- [Object queries](docs/object-queries.md): streaming S3 Select for CSV and JSON Lines, and signed tag search over readable current objects.
- Path-style bucket CORS. CORS and lifecycle configuration APIs honor `ExpectedBucketOwner` when supplied.

### Access control and limits

- SigV4 with configured access keys and [locally issued temporary sessions](docs/local-sessions.md), including presigned access. [Local user and bucket policies](docs/local-policies.md) constrain operations, prefixes, versions and supported tag conditions.
- Optional [per-caller limits](config.example.toml#L10-L17) on S3 request rate and aggregate proxy download bandwidth. Redirected downloads count as requests only.
- [Bucket quotas](docs/bucket-quota.md) are enforced by atomically applying the net logical byte change to `buckets.used_bytes` in the publication transaction. Quota admission does not count the bucket's objects.

### Imports, ZIP and CID reuse

- Durable, signed `ipfs3-import` from a CID or allowlisted HTTPS URL, with persisted progress, lease recovery, optional idempotency and ownership-fenced publication. `202 Accepted` acknowledges the job, before object publication or remote pin submission.
- Streaming ZIP extraction for PUT, multipart completion and import, with durable batch results, optional source publication in v2, UnixFS directory roots and opt-in automatic pinning for published outputs.
- [Stateless direct ZIP and CID reuse](docs/direct-zip.md): signed uploads can publish just the extracted files, or preflight a complete manifest and upload only missing files. A bodyless signed PUT can reuse a readable plaintext hot object from the same bucket.
- [Network CID reuse](docs/direct-zip.md#network-cid-reuse) fetches a file from an independent HTTPS gateway only on explicit request with a matching policy grant. The hot Kubo add must reproduce the requested CID before publication.
- [Manifest ZIP downloads](docs/direct-zip.md) stream a new archive of authorized current hot files without storing or pinning the archive.

### Lifecycle, pinning and retention

- Lifecycle expiration for current and noncurrent versions and eligible delete markers, incomplete multipart abort, and current/noncurrent transitions from `STANDARD` to `STANDARD_IA` on a configured independent cold Kubo. Rules support [prefix, tag and size filters](src/lifecycle/filter.rs) where the action allows them.
- Asynchronous remote backups with Pinata, Filebase, independent Kubo RPC and IPFS Cluster. Signed S3 requests manage expiring per-file/version references and query status; references share one remote resource per provider allocation domain and canonical CID. Submit and cleanup finish on the provider's acknowledgment. See [remote pin operations](docs/pinning-recovery.md).
- Primary pinning is synchronous by default. In [async mode](docs/async-primary-pins.md), publication queues only the final root CID. Plaintext multipart completion links the selected part CIDs as a UnixFS file without transferring the part bodies again.
- [Explicit directory retention](docs/directory-cid.md) supports a replaceable latest root and independently retained versions. Ordinary directory-CID queries still create no pin.
- [Primary repository maintenance](docs/repository-maintenance.md) captures release events for opted-in buckets, batches unpins across eligible CIDs, and runs repository GC in coordinated idle windows under storage pressure. Open multipart uploads and unprotected published data block GC.

### Object I/O

- Streaming plaintext, SSE-S3 and SSE-C object I/O. Encrypted Range reads fetch and authenticate the covering ciphertext frames; legacy SSE-C key enrollment still verifies the full object once. Each [AES-GCM stream](src/crypto/chunker.rs) reuses its cipher; encryption generates a fresh nonce per chunk.
- Ordinary synchronous `PUT` streams the file and pins it in one Kubo add. A single publication transaction checks the bucket incarnation, applies the locked quota mode and inserts the pin decision with the object version. New keys with no version history skip replacement work.
- Concurrent SQLite PUTs wait for the single writer before checking out a publication connection. Uploads remain concurrent. [Single-bucket PUT benchmarks](tests/support/single_bucket_put.rs) exercise the signed HTTP path against SQLite or PostgreSQL with a mock Kubo.
- Synchronous multipart completion reads the selected parts to preserve the whole-file CID. Encrypted completion authenticates the parts and produces fresh ciphertext.
- GET/HEAD load version, metadata, residency and any required tags in one SQL snapshot. No-Origin requests can reuse a short-lived negative CORS lookup. Plaintext GET streams directly into length and EOF validation.

### Deployment and monitoring

- [Static website hosting](deploy/website/README.md) serves pinned directory versions through a single-host IPFS Gateway and DNSLink. The optional Compose override keeps Kubo RPC and the raw HTTP gateway internal.
- SQLite and PostgreSQL metadata storage. Each gateway's PostgreSQL pool allows up to 16 connections.
- A two-gateway profile shares PostgreSQL and Kubo and uses [Nginx upstream keepalive](deploy/nginx/multi-gateway.conf). A separate same-host IPFS Cluster replication profile uses a private Kubo swarm.
- An optional Prometheus listener exposes S3 request and background pin timing and outcome metrics.
