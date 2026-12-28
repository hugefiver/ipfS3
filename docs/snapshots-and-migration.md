# Directory snapshots, sync and migration

Sign the complete path and query with S3 SigV4. These examples use the bucket `assets` and the literal prefix `site/`. Use a trailing slash on directory prefixes. Snapshot and manifest reads require `ManageDirectoryRoot`, `ListObjectsV2` and `GetObject` on the files. `GetObjectTagging` controls tag visibility. A denied file prevents disclosure of the directory root.

## Save and browse

```http
POST /assets?ipfs3-snapshot=save&prefix=site%2F
Content-Type: application/json

{"name":"Release 1","note":"Public pages"}
```

The body is optional. Save returns `{"version":"<cid>","cid":"<cid>"}` after a recursive pin. Use this `version` as `versionId` below. It is a directory CID, not an S3 object version ID. Content and relative paths determine the root. Saving the same root again keeps the first captured attributes and annotations. A change to metadata alone does not create a new root.

| Request on `/assets?ipfs3-snapshot=…&prefix=site%2F` | Additional inputs | Result |
| --- | --- | --- |
| `GET list` | Optional `max-keys`, `start-after` | `versions` with version, CID, name, note and save time |
| `GET browse` | `versionId`; optional relative `path` | `files` for one file, a subtree or the whole directory |
| `GET diff` | `versionId` and `against=current`, `latest` or a retained CID | `added`, `removed`, `modified` relative to `versionId` |
| `POST annotate` | `versionId`; JSON `{"cid":"<cid>","name":"Release 1","note":"Live"}` | Replaces both labels; omitted labels clear. A changed CID returns 412. |

`max-keys` accepts 1–1,000. If `is_truncated` is true, pass `next_start_after` as `start-after`. List orders by version, browse and diff by relative path. Encode query values once. JSON control bodies are limited to 16 KiB.

Save uses current hot plaintext objects and the [directory CID limits](directory-cid.md). Older retained roots, including the replaceable `latest` slot, are read from local Kubo when no manifest exists. Their S3 attributes are unknown. Tag-dependent access cannot be granted from unknown tags. To release a version use the existing `DELETE /assets?ipfs3-directory-root=version&prefix=site%2F&versionId=<cid>`.

## Restore

```http
POST /assets?ipfs3-snapshot=restore&prefix=site%2F&versionId=<cid>

{"mode":"preview","destination_bucket":"staging","destination_prefix":"review/","conflict":"skip"}
```

Change `mode` to `apply` to write. Omit the destination to restore in place. To restore a single file, use `"path":"index.html"` and optionally `"destination_key":"backup/index.html"` instead of `destination_prefix`. `CopyObject` and `PutObject` must allow the destination and inherited ordinary tags. Each restored file receives its own pin and the destination's versioning, quota, lifecycle and pin policy. The operation never deletes extra files.

Inspect each entry in `items`, including `destination_version_id` and `error`. Preview reports `ready` for an eligible write. Existing keys produce `conflict` by default or `skipped` with `skip`; `overwrite` replaces the current value. Enable versioning before overwriting if you need history. A failed file does not roll back files already restored.

## Synchronize a manifest

Export requires relative file paths that sync can represent. A key equal to the prefix, a directory marker, an empty path segment, or a file and directory sharing a name (such as `a` and `a/b`) fails the entire export before paging. Rename conflicting keys or choose a different prefix before exporting.

1. Export `GET /assets?ipfs3-export=manifest&prefix=site%2F`. Add `versionId=<cid>` to read a fixed snapshot. Pages are sorted by relative path, with at most 1,000 files and 1 MiB of JSON. If present, use the **already percent-encoded** `x-ipfs3-next-start-after` response header as the next `start-after` query value. Use `max-keys` for smaller pages.
2. Send the JSON page to `PUT /staging?ipfs3-sync=preflight&prefix=site%2F&conflict=overwrite`. The response groups paths into `missing`, `reusable`, `unchanged` and `conflicts`. With `overwrite`, conflicts also appear under missing or reusable. Reuse is limited to readable local hot plaintext content in the destination bucket.
3. Send `PUT /staging?ipfs3-sync=commit&prefix=site%2F&conflict=overwrite` with a four-byte unsigned big-endian manifest length, the same UTF-8 JSON, then a ZIP of missing files with relative entry names. Use a valid empty ZIP when nothing is missing. See the [framing example and ZIP limits](direct-zip.md#incremental-upload). Identical CID and size pairs can share one uploaded entry.

```json
{"files":[{"path":"index.html","cid":"<file-cid>","size":123,"content_type":"text/html","metadata":{"lang":"en"},"tags":[{"key":"stage","value":"live"}],"http":{"cache_control":"max-age=60"}}]}
```

Each record describes the complete desired state. Omitted attributes and tags mean empty, including tags omitted because the exporting user cannot see them. Export with tag access to migrate tags. `http` also accepts `content_disposition`, `content_encoding`, `content_language` and RFC 3339 `expires`. ACLs, internal multipart layout, encryption keys, pin controls and object history are not portable attributes.

The caller needs `PutObject` and `DecompressZip` per destination, plus `GetObject` and `GetObjectTagging` to compare existing keys. The default `fail` aborts the page on a conflict (409); `skip` leaves conflicts untouched. The response lists `written`, `unchanged` and `skipped`. A repeat does not rewrite unchanged keys. Each page commits separately. If an omitted source disappears, preflight again. ZIP upload must reproduce the CID; use CAR first for other UnixFS layouts.

## Import UnixFS or transfer a CAR

With imports enabled, authorize `ImportObject` for the destination prefix and both `ImportObject` and `PutObject` for each file. The import size and time limits apply. Check each returned item for `imported`, `conflict`, `skipped` or `error`.

```http
POST /assets?ipfs3-import-directory&prefix=site%2F

{"source":"/ipns/example.org","subpath":"public","conflict":"skip"}
```

`source` accepts a bare CID, `/ipfs/<cid>`, `/ipns/<name>` or a DNSLink domain. The configured Kubo resolves mutable names once. The result includes the resolved CID and subpath. Directory imports can fetch network content. Traversal accepts UnixFS directories and files, not symlinks. It is bounded to 10,000 files, 64 levels and 64 MiB of directory metadata.

To migrate to another repository while preserving block layout:

1. Download `GET /assets?ipfs3-export=car&prefix=site%2F&versionId=<cid>` and export the manifest for the same version. The CAR streams from local Kubo. Discard a partial download.
2. Upload the unmodified single-root CARv1 as the body of `PUT /staging?ipfs3-import-car&prefix=site%2F&root=<cid>`. For a standalone UnixFS file, use `key=<target-key>` instead of `prefix`. The gateway verifies the archive and imports files from local blocks. Existing keys report conflicts.
3. To apply S3 attributes, preflight and commit the matching manifest with `overwrite`. Check for conflicts before replacing unrelated existing files. The imported local CIDs can be reused without sending file bytes again.

## Publish a retained site

Publishing is disabled unless the operator sets `IPFS_S3_IPNS_SITE` to a JSON object such as `{"bucket":"assets","prefix":"site/","principal":"publisher","key":"website","name":"<base36-IPNS-name>"}`. Use an existing dedicated Kubo key, not `self`. The gateway checks the alias against this public identity before publication.

The configured principal signs `POST /assets?ipfs3-snapshot=publish-ipns&prefix=site%2F&versionId=<cid>`. Use an independent retained version, not `latest`. Success returns `name` and `value` (`/ipfs/<cid>`). Publish an older retained version with the same operation to roll back. This does not modify DNS records.
