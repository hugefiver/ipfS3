# Direct ZIP and CID reuse

Use a signed, path-style `PUT /<bucket>/<source-key>` to publish files under a prefix without storing the ZIP. Include both `decompress-zip=<prefix>` and `ipfs3-zip-direct=<mode>` in the signed query. For example, `PUT /photos/incoming.zip?decompress-zip=album%2F&ipfs3-zip-direct=full` publishes `a.jpg` as `photos/album/a.jpg`. An empty prefix publishes at the bucket root. The source key is left unchanged, including when it already names an object.

| Mode | Request body | Successful JSON response |
| --- | --- | --- |
| `full` | ZIP containing all files | `{"files":[{"path":"a.jpg","cid":"…","size":123}]}` |
| `preflight` | Complete UTF-8 JSON manifest | `{"missing":["a.jpg"]}` |
| `commit` | 4-byte unsigned big-endian JSON byte length, complete manifest in UTF-8, then ZIP containing the files to upload | Same as `full`, including reused files |

### Separate the archive and extracted files

Use the signed `ipfs3-zip-target-bucket` query parameter with `decompress-zip`. For example:

```http
PUT /archives/release.zip?decompress-zip=site%2F&ipfs3-zip-target-bucket=assets
```

With ordinary ZIP extraction this saves `archives/release.zip` and publishes an entry named `index.html` as `assets/site/index.html`. Set a short expiration on `archives` and an independent policy on `assets`. Versioning, quota and pins follow each bucket. A destination permission or quota failure does not publish the archive separately. Expiring a published archive does not delete its extracted objects.

Include the target at multipart initiation or import submission. Complete uses the saved target; if repeated it must match. Keep status and replay requests on the original bucket and key. ZIP v2 still honors its source and extraction switches. Specify a target only when extracting files. Omit the parameter for the existing same-bucket behavior.

Direct ZIP never retains the source archive. Use the same target for `preflight` and `commit`: both operate on the output bucket, including content reuse.

### Incremental upload

1. Build a manifest with one record per desired file: `{"files":[{"path":"a.jpg","cid":"…","size":123}]}`. Use relative UTF-8 paths, IPFS file CIDs and plaintext sizes in bytes. A gateway object's unquoted ETag is its CID; an ordinary MD5 or SHA-256 digest is not a file CID. The gateway adds uploads as CIDv1 UnixFS files. The serialized manifest must fit in **1 MiB** and respect the gateway's ZIP file count, metadata, per-file and total size limits.
2. Send the manifest with `ipfs3-zip-direct=preflight`. The gateway returns paths whose CID and size cannot be reused. A hit requires a current plaintext object in this bucket, readable by the signed caller, with a complete copy on the hot node. Source `GetObject` policy is evaluated with that object's existing tags when required. Encrypted, noncurrent, cold and inaccessible sources cannot be reused. Preflight makes no writes and issues no token.
3. Build a ZIP using **manifest-relative** names for missing files. For an all-hit commit send a valid empty ZIP (the ordinary end-of-central-directory record is 22 bytes); zero ZIP bytes is an incomplete request. For all misses include every file. Send the complete manifest again with the binary length prefix and ZIP. The server checks the actual CID and size of each uploaded file and checks every omitted file's authorization and availability again. A preflight is optional.

The following Python fragment writes the binary `commit` body without loading the ZIP into memory. `manifest.json` is the complete manifest; `missing.zip` is the ZIP prepared in step 3.

```python
import shutil
from pathlib import Path

manifest = Path("manifest.json").read_bytes()
with open("commit.bin", "wb") as out, open("missing.zip", "rb") as archive:
    out.write(len(manifest).to_bytes(4, "big"))
    out.write(manifest)
    shutil.copyfileobj(archive, out)
```

Sign the entire URL, including both selectors, using normal S3 SigV4 credentials. For example, with `curl` in PowerShell:

```powershell
$digest = (Get-FileHash commit.bin -Algorithm SHA256).Hash.ToLowerInvariant()
curl.exe --aws-sigv4 "aws:amz:us-east-1:s3" --header "x-amz-content-sha256: $digest" --user "${env:AWS_ACCESS_KEY_ID}:${env:AWS_SECRET_ACCESS_KEY}" --upload-file commit.bin "http://localhost:9000/photos/incoming.zip?decompress-zip=album%2F&ipfs3-zip-direct=commit"
```

For temporary credentials include the normal `x-amz-security-token` in the signed request. Use HTTPS for remote endpoints. These selectors accept ordinary SigV4 uploads and presigned URLs. HTTP transfer chunking can stream an ordinary request; AWS `aws-chunked` payload framing, `STREAMING-*` signing and declared AWS trailers are not supported.

### Download a ZIP from a manifest

Send a signed `POST /<bucket>/<download-name>?ipfs3-zip-rebuild` with the complete UTF-8 JSON manifest from step 1 as the entire body (no length prefix). Use the rebuild selector alone. The download name is just a URL path: it need not exist and the request does not read or replace an object at that key. For example:

```powershell
$digest = (Get-FileHash manifest.json -Algorithm SHA256).Hash.ToLowerInvariant()
curl.exe --fail --aws-sigv4 "aws:amz:us-east-1:s3" --header "x-amz-content-sha256: $digest" --user "${env:AWS_ACCESS_KEY_ID}:${env:AWS_SECRET_ACCESS_KEY}" --header "Content-Type: application/json" --data-binary "@manifest.json" --output album.zip "http://localhost:9000/photos/album.zip?ipfs3-zip-rebuild"
```

The gateway checks every file using the same source permissions, tag conditions, size and hot-local availability rules as preflight. If any source is missing, inaccessible or the wrong size, it returns `404 NoSuchKey` before sending ZIP bytes. `{"files":[]}` returns an empty ZIP for an existing bucket.

A successful response is `200 application/zip`: entries appear in manifest order, with their relative names and uncompressed contents, using Deflate compression. Original ZIP bytes, timestamps and signatures are not reproduced. The caller's proxy-download limit applies to the final ZIP stream. Nothing is published, staged or pinned. If a source fails during transfer, the stream fails without a ZIP end record. Discard the incomplete download and retry the POST.

### Download a current prefix

Sign `GET /assets?ipfs3-zip-prefix=site%2F` for a streaming ZIP of the current `site/` contents with relative names. The prefix must end in `/`. The caller needs listing permission on the prefix and read access to every selected object. Only hot plaintext files are supported. The same path and size limits apply as for a manifest. Empty selections return `NoSuchKey`.

### Single-object reuse

Send `PUT /<bucket>/<destination-key>?ipfs3-reuse-cid=<cid>` with an **empty** body. The same source rules apply. Success returns `200` with the quoted CID in `ETag`, `x-amz-meta-ipfs-cid`, `x-amz-meta-ipfs-url` (`ipfs://<cid>`), and `x-amz-version-id` when versioning applies. Standard destination tags, user metadata and `Content-Type` on this request describe the new object; source metadata is not copied. A missing or unauthorized source returns the same `404 NoSuchKey`. Upload normally without the selector on a miss. A denied destination write returns `403`.

Add `ipfs3-reuse-bucket=source` to look for a readable current file in another bucket. For a file already stored on the local Kubo node, use `ipfs3-reuse-source=local` instead. This requires enabled imports plus `ImportObject` and `PutObject` on the destination. The gateway checks the offline file size and locality and pins it offline before publication, including in async mode. A missing block does not trigger a network download. Choose only one source selector.

### Network CID reuse

To fetch a public file instead of looking for a same-bucket source, sign an empty-body request including **both** selectors:

```http
PUT /photos/public/image.jpg?ipfs3-reuse-cid=<cid>&ipfs3-reuse-source=network
```

Network reuse is disabled by default. Configure a separate, public HTTPS IPFS gateway that can serve a file directly at `/ipfs/<canonical-CIDv1>` without redirection. Do not point it at your hot or cold repository or a proxy to either. The operator controls this origin; the request supplies only the CID. Add the origin to the existing import allowlist (which also permits HTTPS imports from that origin), and grant an authenticated user access to the destination:

```toml
[imports]
enabled = true
allowed_https_origins = ["https://ipfs.example.org"]
network_cid_gateway = "https://ipfs.example.org"

[[auth.policy]]
effect = "allow"
user = "publisher"
bucket = "photos"
prefix = "public/"
actions = ["PutObject", "ReuseNetworkCid"]
```

`ReuseNetworkCid` needs an explicit allow even for the bucket owner. Destination tag conditions and explicit denies apply before download and again at publication. Omitting the source selector always selects local reuse; a local miss never triggers a network request.

The request waits for the transfer. Public-address resolution, connection and idle limits, `max_download_bytes` and `job_timeout_secs` apply. The external bytes stream into an unpinned CIDv1 add on hot Kubo. Its complete file CID must match the requested CID before normal pinning and publication. Use files created with compatible UnixFS chunking, leaf encoding and layout. A directory, a different layout for identical bytes, a partial response or a different file cannot publish the destination. Success returns the same headers as local reuse.

### Publication and retries

- Direct ZIP accepts Stored (without data descriptors) or Deflate entries. Use UTF-8 names, or matching Info-ZIP Unicode Path fields in the local and central headers for a legacy encoding. Both must identify the same file. An explicit ZIP directory may be the parent of a manifest file, but cannot coincide with or descend from a manifest file. The gateway validates local headers, file data, CRC, central directory, end record and HTTP end-of-body before publishing. Duplicate paths, file/directory conflicts, traversal, absolute paths, source-key collisions, unexpected files or inconsistent sizes/CIDs fail the entire request. ZIP limits apply during streaming. Use plain files; direct ZIP does not accept object tagging, server-side encryption, ZIP v2 controls or multipart/import selectors. Single-object reuse also requires plaintext and cannot be combined with these selectors.
- The caller must be allowed `DecompressZip` on the prefix and both `DecompressZip` and `PutObject` on each output key. Single-object reuse requires `PutObject` on its destination. Explicit denies apply. A single database transaction publishes all output versions, accounts for bucket quota and applies configured output pin policies. There is no archive object, directory-root object, batch, persisted manifest or polling endpoint.
- If an ordinary S3 PUT races ZIP publication on an output key, the last successful commit determines the current version. This also applies to legacy and v2 ZIP uploads and ZIP multipart completion; a PUT does not revoke their ownership claims. Competing guarded requests keep their exact-key or prefix admission rules.
- A failure before commit publishes no object versions. Kubo may already hold bytes from files streamed before the failure. If an omitted source becomes unavailable, run preflight again and send the newly missing file. A retry after a successful or ambiguous response is a new publication: a versioned bucket can acquire an additional version. Omitting both new selectors preserves the existing durable ZIP, multipart and import protocols.
