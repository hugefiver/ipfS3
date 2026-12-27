# Static Pastebin for ipfS3

`pastebin/` is a deployable static directory. It uses native HTML, CSS,
JavaScript modules, WebCrypto and `fetch`; there is no build step, package
manager, external script or runtime dependency.

## Use

Serve this directory over HTTPS, or over HTTP on loopback for development. For
example, from the repository root:

```powershell
uv run --no-project python -m http.server 8000 --bind 127.0.0.1 --directory pastebin
```

Open `http://127.0.0.1:8000/`, configure the S3 endpoint, bucket and region, then
enter publishing credentials (or publish anonymously on a public-read-write bucket).
Text is uploaded as a `text/plain;charset=utf-8` Blob. In **File** mode, choose or
drop one or more files and click **Publish**. A single file can be renamed. Multiple
files keep their original names, each with its own size limit, object and share link.
Select a successful upload to view its links. A failed file does not stop the others.
Save the links and any keys before starting another publication or reloading the page.

ZIP directory mode accepts one archive, uses the signed `decompress-zip` extension
and displays complete or partial extraction results.

## Client-side encryption (E2EE)

Unencrypted publishing is selected by default and displays a warning banner because
plaintext content may become permanently accessible on the public IPFS network.

In Text or File mode, enable **Encrypt before upload** to encrypt the content and
original filename locally with WebCrypto AES-256-GCM before uploading an opaque
`encrypted.bin` payload:

- **Key source**: generate a random 256-bit key (`base64url`) or derive a key from a
  user passphrase with PBKDF2-SHA256 (600,000 iterations, random 16-byte salt).
  Each file gets a separate random key or a fresh salt for the shared passphrase.
- **Key delivery**: include the key or passphrase in the share URL `#fragment`
  (never sent to the server) for automatic decryption, or omit it from the URL so
  recipients enter it manually on the Pastebin decode view.
- **Decoding**: encrypted share links open inside Pastebin, fetch ciphertext from the
  selected IPFS gateway or public S3 URL, and decrypt locally. Text previews render
  as inert text (`textContent`), safe raster images (`png`/`jpeg`/`webp`/`gif`)
  preview via Blob URLs, and all other files download directly.

ZIP directory mode runs extraction on the gateway and cannot decrypt client-side
ciphertext; use File mode to share an encrypted ZIP archive.

Credentials exist only in the current page's fields. Only the endpoint, bucket,
region, effective byte limit and public IPFS gateway are saved in local storage.
Changing the S3 endpoint clears all credential fields. **Reset defaults** also
clears them. A share fragment never updates instance settings.

The deployment's `maxUploadBytes` is a default limit (64 MiB). A user can freely
change the limit in MiB for the current browser without a hard client ceiling. The
publisher checks the Blob size before reading bytes for signing.

## Sharing and previews

Choose **Share** beside the exact preview or raw link to send. IPFS,
inbrowser.link and public S3 file-preview shares are direct object URLs. S3 raw
and directory-listing shares use a fixed-size fragment containing the item name,
kind, selected backend, preview/raw mode and target URL. They do not contain
credentials, the complete ZIP entry list or failure names.

- **inbrowser.link** opens a top-level preview on `https://inbrowser.link/ipfs/`;
  raw uses the file or original archive CID with `download=true`.
- **Public IPFS gateway** uses the configured gateway. Directory preview uses
  the UnixFS root CID; raw directory download uses the original archive CID.
- **Public S3** appears only after an explicit anonymous check. Object access is
  proved with unsigned `HEAD` using `credentials: omit` and `redirect: follow`.
  Directory preview probes one `ListObjectsV2` page with `max-keys=1`; recipients
  can explicitly list the paginated extraction prefix. Individual entries are
  checked only when their own **Check** action is activated.

Opening a shared S3 directory requires the recipient to activate **List public
directory**. Parsing a share link never performs a request. Preview navigation
is blocked if uploaded active content would use the static site's own origin.
Use a separate origin for the site, S3 endpoint and IPFS gateway. IPFS raw links
use top-level gateway navigation with `download=true`. S3 raw is a button, not a
navigable object URL: activation performs an anonymous `fetch`, creates a Blob
and downloads an object URL. S3 raw GET sends
`X-IPFS3-Download-Gateway: proxy` to keep bucket download redirects at the
gateway. Failures are shown beside the action; no same-origin active content is
opened automatically.

A partial ZIP result remains explicitly marked. Failed entries are shown only on
the publisher's current page. A response without a directory root is not a
directory share.

## Deployment

The checked-in [`config.js`](config.js) keeps generic local defaults (`http://127.0.0.1:9000`,
bucket `pastebin`, region `us-east-1`, a 64 MiB default limit, `https://ipfs.io/ipfs/`,
and `https://inbrowser.link/ipfs/`).

To keep deployment-specific endpoints out of Git, run [`build.mjs`](build.mjs) with
`PASTEBIN_*` environment variables (in Cloudflare Pages build settings or GitHub Actions
repository variables):

```bash
PASTEBIN_ENDPOINT=https://s3.example.com \
PASTEBIN_BUCKET=pastebin \
PASTEBIN_MAX_UPLOAD_MIB=64 \
PASTEBIN_IPFS_GATEWAY=https://ipfs.example.com/ipfs/ \
node pastebin/build.mjs pastebin/dist
```

`build.mjs` stages only the runtime static assets into `pastebin/dist` and generates
a validated `config.js`. Supported variables: `PASTEBIN_ENDPOINT`, `PASTEBIN_BUCKET`,
`PASTEBIN_REGION`, `PASTEBIN_MAX_UPLOAD_MIB`, `PASTEBIN_MAX_UPLOAD_BYTES`,
`PASTEBIN_IPFS_GATEWAY`, `PASTEBIN_INBROWSER_GATEWAY`.

The S3 endpoint is an HTTP(S) origin only: no path, query, fragment or userinfo.
HTTPS is required except for literal `localhost`, `127.0.0.1` and `[::1]` during
development. Explicit non-default ports are preserved. The gateway URL may have
a path and must identify an IPFS path gateway ending in `/ipfs/` or an equivalent
prefix. Do not place publisher credentials in deployment files.

Create a private bucket for private publishing, or a public-read bucket when S3
links should work anonymously. Never grant anonymous write. With the bucket ACL
feature, an operator can deliberately select public read:

```powershell
$env:AWS_ACCESS_KEY_ID = "operator-access-key"
$env:AWS_SECRET_ACCESS_KEY = "operator-secret"
aws --endpoint-url https://s3.example.com s3api put-bucket-acl --bucket pastebin --acl public-read
```

This does not make writes anonymous. Signed publisher credentials still need
object write permission. Private buckets can use IPFS links when the referenced
content is available from the selected gateway; S3 checks remain unavailable.

### Bucket CORS

Replace the example origin with the exact static site origin, including a
non-default port. Do not use `*` for a publishing origin.

```powershell
aws --endpoint-url https://s3.example.com s3api put-bucket-cors `
  --bucket pastebin --cors-configuration file://pastebin/deploy/cors.example.json
```

[`deploy/cors.example.json`](deploy/cors.example.json) permits signed/anonymous `PUT`, `POST`, `DELETE`, `HEAD`, `GET` (including multipart uploads for files over 6 MiB), `authorization`, `content-type`, `x-amz-*` (including
`x-amz-tagging` and session tokens) and `x-ipfs3-download-gateway`. It exposes `ETag`,
`x-amz-meta-ipfs-cid`, `x-ipfs-s3-zip-root-cid` and
`x-ipfs-s3-zip-root-status`. CORS permits browser access; it does not change
bucket ACL or SigV4 authorization.

### Upload and ZIP limits

The examples use 64 MiB at three different boundaries:

1. [`config.js`](config.js): `maxUploadBytes = 64 * 1024 * 1024` is the browser's
   default limit on the total upload Blob, including any encryption envelope.
2. [`deploy/nginx.conf.example`](deploy/nginx.conf.example):
   `client_max_body_size 64m` limits each HTTP request body, including each S3
   multipart part. The dedicated path-style S3 virtual host covers bucket-root
   and object requests and buffers request bodies before forwarding them.
3. [`deploy/ipfs-s3.zip.toml.example`](deploy/ipfs-s3.zip.toml.example):
   `max_archive_bytes = 67108864` limits the entire ZIP input, including an
   archive uploaded in multiple parts.

The archive limit includes ZIP headers and the central directory. A 64 MiB file
stored in a ZIP without compression exceeds the input limit once wrapped. ZIP
extraction also has independent limits: 64 MiB of expanded data per archive and
per entry, 1,000 entries, 16 MiB of metadata accounting, 1,000 staged adds and a
120-second processing deadline. Changing the browser limit does not change the
proxy or gateway limits.

To cap the total storage used by a bucket, set its [ipfS3 bucket quota](../docs/bucket-quota.md). The server rejects an over-quota publication, including ZIP output, regardless of the settings in this page.

### Expiration

The site never reads or replaces lifecycle rules. An operator should first get
and review existing configuration, then merge the intended rule:
`PutBucketLifecycleConfiguration` replaces the complete configuration.

```powershell
aws --endpoint-url https://s3.example.com s3api get-bucket-lifecycle-configuration --bucket pastebin
aws --endpoint-url https://s3.example.com s3api put-bucket-lifecycle-configuration `
  --bucket pastebin --lifecycle-configuration file://pastebin/deploy/lifecycle.example.json
```

The [lifecycle example](deploy/lifecycle.example.json) uses 30 days for current
objects (`Expiration.Days`) and 7 days after a version becomes noncurrent
(`NoncurrentVersionExpiration.NoncurrentDays`). Set either duration to suit your
bucket. On a versioning-enabled bucket, current expiration can create a delete
marker and leave the content noncurrent until the noncurrent rule applies.
Review existing objects and versioning before applying the example's empty
whole-bucket `Filter`.

Expiration ends ipfS3's S3 metadata and storage commitment. It does not promise
that a CID disappears from IPFS, other pins, caches or remote providers. The
lifecycle action does not start Kubo unpin or garbage collection.

## Tests

No package installation is needed. Run deterministic module tests with:

```powershell
node --test "pastebin/test/*.test.mjs"
```

Run the same offline browser test as PR CI with an installed Chrome or Chromium
browser and Node.js 22 or later:

```powershell
node pastebin/test/run-browser.mjs google-chrome
```

Replace `google-chrome` with the browser executable path when it is not on `PATH`.
The runner serves the test on loopback and uses a temporary browser profile. The
[test page](test/publish.browser.html) exercises the multi-file editor and ZIP publishing
with simulated S3 responses; it does not upload anything. You can also open it on the
locally served source site.

To include the live signed PUT and anonymous read tests, set `PASTEBIN_TEST_ENDPOINT`,
`PASTEBIN_TEST_BUCKET`, `PASTEBIN_TEST_ACCESS_KEY` and `PASTEBIN_TEST_SECRET_KEY`
for a dedicated public-read test bucket. The live test publishes new objects.
