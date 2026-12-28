# File management

Use signed path-style requests. Include the extension parameters in the SigV4 canonical query.

## Search and usage

```http
GET /assets?ipfs3-search&prefix=site%2F&suffix=.jpg&min-size=1024&max-keys=50
GET /assets?ipfs3-search&cid=<CID>
GET /assets?ipfs3-usage
```

Search combines all supplied filters. `name` matches a substring of the filename, `suffix` matches the key ending and `content-type` is exact. Sizes (`min-size`, `max-size`) are in bytes. `from` and `to` are inclusive RFC 3339 timestamps. Use `storage-class=STANDARD` or `STANDARD_IA` and supply `tag-key` and `tag-value` together. Only current readable objects appear. Tag predicates require tag search and tag read access. The JSON response includes `objects`, `is_truncated` and `next_start_after`. Pass the last value as `start-after` with the same filters to continue. `max-keys` ranges from 1 to 1,000.

Usage reports `current_objects`, `current_bytes`, `historical_objects`, `historical_bytes`, `delete_markers`, `distinct_root_cids`, `repeated_root_groups` and `excess_references`. It requires bucket ownership or unrestricted legacy access plus bucket-wide version listing. Incomplete uploads are excluded. Logical object sizes and counts of shared root CIDs do not measure Kubo disk usage.

## Restore a historical version

With bucket versioning **Enabled**, send a CopyObject request back to the original key:

```http
PUT /assets/site/index.html
x-amz-copy-source: /assets/site/index.html?versionId=<version>
```

This creates a new current version and keeps previous versions and delete markers. Re-enable versioning before restoring if it is suspended: otherwise a write can replace the null version.

## Batch copy, move and rename

POST to `/assets?ipfs3-batch` with a JSON body. For example:

```json
{
  "operation": "move",
  "mode": "preview",
  "conflict": "skip",
  "destination_bucket": "archive",
  "prefix": "site/",
  "destination_prefix": "releases/2026/",
  "max_keys": 100
}
```

Use `copy` or `move`. Set `mode` to `apply` to execute. Preview does not reserve names. For explicit files replace both prefixes and paging fields with `"items":[{"key":"old.txt","destination_key":"new.txt"}]`. Use the same bucket for a rename. Avoid overlapping source and destination sets. A request accepts up to 4 MiB of JSON and 1,000 items. For prefix operations continue with `start_after` from `next_start_after` when `is_truncated` is true.

The default `fail` reports a conflict for an occupied key. `skip` leaves it intact; `overwrite` uses the destination bucket's normal versioning behavior. Inspect every entry in `items`: one failure does not roll back successful entries. A move deletes only after publication and only if the copied source is still current. `copied_not_deleted` means the destination succeeded but the source was not removed. Inspect both keys before retrying.

See [Direct ZIP and CID reuse](direct-zip.md) for authorized cross-bucket reuse, ZIP extraction into a separate bucket, and prefix downloads.
