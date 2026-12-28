# S3 Client Compatibility

## Endpoint and authentication contract

- Path-style endpoint, SigV4 service `s3`, region `us-east-1`.
- Credentials in development examples are `test` / `test`.
- Host path: `http://127.0.0.1:9000` (used by both Mc and AWS same-client dual-endpoint HEAD/stat verification).
- Compose-network path: `http://gateway:9000` (the only endpoint exercised by rclone).
- ETag is the IPFS CID, not an MD5 digest. Options that require an MD5 ETag are unsupported.

## Reading completed parts

Use `GET /bucket/key?partNumber=3` or `HEAD` with the same query to select the part numbered 3 in the completed object. `versionId` selects the layout of that version. Numbers follow the upload, so completing parts 1 and 3 leaves part 2 unavailable. The ETag remains the object CID. A copy inherits the source layout.

Nonempty GETs return `206` with the part's `Content-Range`; HEAD returns `200` with its length. Multipart responses include `x-amz-mp-parts-count`. An empty final part returns `200` and length zero. Part reads use the proxy, including for encrypted objects. `x-ipfs3-download-gateway: require` returns `406`.

Use numbers 1–10,000 and omit `Range` when selecting a part. A single PUT has only part 1. Missing parts and multipart versions completed before layouts were recorded return `416`; use a byte range or read the whole object instead.

## Object attributes and part copies

Send `GET /bucket/key?attributes` with `x-amz-object-attributes: ETag,ObjectSize,StorageClass,ObjectParts`. Select a historical version with `versionId`. The part listing uses the actual completed numbers and plaintext sizes. Page with `x-amz-max-parts` (up to 1,000) and pass `NextPartNumberMarker` as `x-amz-part-number-marker`. Objects without a recorded layout omit `ObjectParts`. The gateway does not derive a checksum from the CID.

For `UploadPartCopy`, initiate the destination upload normally. PUT to `?partNumber=1&uploadId=...` with `x-amz-copy-source: /source-bucket/source-key` and optionally `x-amz-copy-source-range: bytes=0-5242879`. Use a URL-encoded source path and append `?versionId=...` to select a version. A whole hot plaintext object can supply its CID directly. Ranges and encrypted copies stream through the gateway. Supply source SSE-C headers with `x-amz-copy-source-server-side-encryption-customer-` and destination headers with `x-amz-server-side-encryption-customer-`. A failed copy leaves an existing part intact.

## Caching and conditional reads

PUT and CreateMultipartUpload store `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Content-Type` and `Expires`. CopyObject inherits these and user metadata by default. `x-amz-metadata-directive: REPLACE` replaces both sets; supply all fields to keep. The tagging directive is independent.

Signed and presigned GET/HEAD requests can override these values for one response using the corresponding lowercase `response-` query fields, for example `response-content-disposition=attachment%3B%20filename%3Dreport.pdf`. The gateway proxies downloads that need these overrides or stored cache/download attributes. An explicit gateway `require` then returns 406. SSE-C uses `Cache-Control: no-store`.

GET and HEAD evaluate `If-Match` and `If-None-Match` against the selected version's quoted CID ETag or `*`. These take precedence over `If-Unmodified-Since` and `If-Modified-Since`, respectively. Dates compare at HTTP second precision. An unchanged result returns 304 without a response body. A failed `If-Match` or `If-Unmodified-Since` returns 412.

## Concurrent writes

Use `If-None-Match: *` to create only if absent, or `If-Match: "<CID>"` to replace the current content conditionally. Ordinary PUT and CompleteMultipartUpload check the condition at publication, treating a current delete marker as absent. A mismatch returns 412. After a failed conditional completion, retry with the same upload ID and parts. ZIP extraction requests do not support these write conditions.

When an ordinary `PutObject` races another PUT, a copy, a delete, an import, a multipart completion or a ZIP publication on the same key, successful changes take effect in database commit order. For example, an import can finish after a successful PUT and become the current object. A failed or cancelled PUT does not displace another writer. Versioned buckets retain the usual exact versions and delete-marker behavior. Deleting and recreating a bucket rejects an upload authorized for the old bucket, even when the name and owner are unchanged.

ZIP requests use their own publication protocol even when sent with HTTP `PUT`. A plain PUT does not invalidate their claims; conflicts between guarded operations, such as a delete of a ZIP output and the ZIP publication, still follow their admission rules.

## Recommended rclone configuration

```ini
[ipfs-s3]
type = s3
provider = Other
endpoint = http://gateway:9000
access_key_id = test
secret_access_key = test
region = us-east-1
force_path_style = true
list_version = 2
use_server_modtime = true
```

`list_version = 2` is the recommended rclone path, but the gateway also implements ListObjects v1 for SDK and legacy-client compatibility. `use_server_modtime = true` uses S3 `LastModified` rather than treating the CID ETag as MD5 metadata.

## Download redirects

With a path-style Kubo 0.43.0 HTTP gateway as the redirect target, curl 8.22.0 (`-L`) and rclone 1.76.0 (`cat`, including `--offset` and `--count`) follow the 307 for both full and ranged downloads. AWS CLI 2.42.1 (`s3api get-object` and `s3 cp`) and MinIO mc `RELEASE.2025-08-13T08-35-41Z` (`cat`) stop at the 307 rather than fetching the CID. All four clients can read through the S3 proxy, including byte ranges.

For mixed clients, use `mode = "on_request"` so ordinary downloads stay on S3. An mc caller can also override a default redirect with `mc cat --custom-header 'X-IPFS3-Download-Gateway:proxy' ALIAS/BUCKET/KEY`.

## Result definitions

- `PASSED`: the listed commands and assertions actually executed successfully.
- `FAILED`: prerequisites were available and execution started, but a command or assertion failed.
- `SKIPPED`: execution did not run because an image/tool/authorization was absent.

Rust integration results and Docker-client results are separate evidence. A compiled script or passing Rust suite does not make a client row `PASSED`.

An actually executed client with `FAILED` blocks its ROADMAP checkbox and the final v0.2 commit. A `SKIPPED` row may support checking the ROADMAP item only as “smoke artifact implemented but not executed,” and the row must remain `SKIPPED` with its authorization/image reason.

## Compatibility matrix — evidence snapshot 2026-08-13

The final transcript SHA-256 is `5a914a22fc136ba64ce0c204c629af6fa4bfe811b06b51a401c12c713617bfce`. It is the portable, deterministic derivation of the retained one-run output; its provenance receipt records the raw source SHA-256 `2ee5df03e308dfb4bb4a96b6da86a19ef2fcac9639ef4633b5353766ba791d3c`.

| Client | Version | Transport | Endpoint path | Auth/region | Operations | Recommended options | Result | Evidence date | Evidence command or log | Known limitation |
|---|---|---|---|---|---|---|---|---|---|---|
| rclone | 1.74.4; image `sha256:c61954aaa32328a5486715dd063a81c7879f5195ad3505cd362deddd509dc4a1` | Docker | Compose network: `http://gateway:9000` | SigV4, us-east-1 | mkdir, copy, ls, cat, deletefile, rmdir | `list_version = 2`, `use_server_modtime = true` | PASSED | 2026-08-13 | `docs/client-smoke-evidence-2026-08-13.log`: `[RESULT] client=Rclone status=PASSED dual_head=NOT_RUN` | Compose-network-only; no localhost probe, nested signed HEAD, or cross-client verifier is claimed. CID ETag is not MD5. |
| MinIO mc | RELEASE.2025-08-13T08-35-41Z; image `sha256:a7fe349ef4bd8521fb8497f55c6042871b2ae640607cf99d9bede5e9bdf11727` | Docker | localhost + Compose network | S3v4, us-east-1 | temporary alias config, alias list, mb, cp, ls, cat, stat, rm, rb | path-style alias | PASSED | 2026-08-13 | `docs/client-smoke-evidence-2026-08-13.log`: `[RESULT] client=Mc status=PASSED dual_head=PASSED` and `[EVIDENCE] client=Mc verifier=Mc dual_head=PASSED` | This mc release rejects the short `test` secret in `alias set`; the smoke writes the equivalent test-only temporary alias config before executing signed operations. |
| AWS CLI | 2.36.9; image `sha256:00dee8ccaf669721f8163944ea9e6ac13183851b23d5b7a9868a608bc932cfdb` | Docker | localhost + Compose network | SigV4, us-east-1 | mb, cp, ls, get-bucket-location, list-objects v1, head-object, delete-objects, rm, rb | path-style endpoint URL | PASSED | 2026-08-13 | `docs/client-smoke-evidence-2026-08-13.log`: `[RESULT] client=Aws status=PASSED dual_head=PASSED` and `[EVIDENCE] client=Aws verifier=Aws dual_head=PASSED` | CID ETag is not MD5. |
| Rust integration harness | reqwest SigV4 helper + rust-s3 0.37.2 | real TCP to in-process axum+s3s | localhost listener | SigV4, us-east-1 | reqwest SigV4 GetBucketLocation/restXml, ListObjects v1/v2 URL-encoding wire projection and raw pagination, DeleteObjects, nested HEAD; rust-s3 v2 list and object/SSE/multipart/ZIP regressions | path style for rust-s3 coverage | PASSED | 2026-07-19 | `cargo test --test integration` | Wiremock Kubo; rust-s3 0.37.2 `location()` encodes `?location` as an object path and is not Task 4 protocol evidence. |

## Re-running and updating evidence

Run the two dependency-free static tests before any Docker action. Refuse the run if either fixed container name exists in any state, then preflight a new unique lowercase `COMPOSE_PROJECT_NAME` for containers, networks, and volumes carrying that exact project label. Inspect all six required local images without pulling or installing anything.

An external ownership envelope, not `scripts/client-smoke.ps1`, owns diagnostics and cleanup. It records whether `COMPOSE_PROJECT_NAME` existed and its exact value, sets one unique value for every Compose operation, and restores the original presence and value in `finally`. Capture the runner and envelope output with `[IO.StreamWriter]` and `[Text.UTF8Encoding]::new($false)`; do not use `>` or `*>`, whose encoding is implicit.

Accept the transcript only after exact parsing finds one ordered `PASSED` result for Rclone, Mc, and Aws, with `dual_head=NOT_RUN` for Rclone and same-client `dual_head=PASSED` evidence for Mc and Aws. After an owned run, collect non-coloured project logs, then run `docker compose --project-name <claimed-project> -f docker-compose.yml down --volumes --remove-orphans` and verify that the claimed project's containers, networks, and volumes, plus the fixed containers, are absent.

Any `FAILED`, `SKIPPED`, nonzero exit, diagnostics or cleanup failure, malformed receipt, failed restoration, or residual resource blocks acceptance. Retain a failed transcript unchanged and do not update the matrix from it. Do not install a host AWS CLI or mc, pull images, or translate an unexecuted client into compatibility success.
