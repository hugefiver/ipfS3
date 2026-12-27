# Directory CID for an S3 prefix

A signed path-style `ListObjectsV2` can return a UnixFS directory for the **whole current prefix**. Include `ipfs3-directory-cid=true` once in the SigV4 canonical query. For example, to list one entry under `photos/` and obtain the CID for every current object below it:

```http
GET /media?list-type=2&prefix=photos%2F&delimiter=%2F&max-keys=1&ipfs3-directory-cid=true
```

Read `x-ipfs3-directory-cid` from the successful response headers. The body is the ordinary list XML, including truncation and common prefixes. `max-keys`, `delimiter`, and `encoding-type=url` affect the XML only. A key such as `photos/trip/猫.jpg` is accessible as `trip/猫.jpg` under the returned CID. To consume the next XML page, send the continuation token **without** the extension. Omit the extension for ordinary lists: they perform no Kubo work.

The prefix must end in `/` and have at least one current object. The extension rejects `start-after` and `continuation-token`, even when supplied with a valid prefix. The caller must be signed, have `ListObjectsV2` on the prefix, and have `GetObject` on every current key, including keys outside the XML page. Current object tags participate in that decision. Anonymous access to a public bucket does not permit directory generation.

The XML, object CIDs, access checks and storage classes use one database snapshot. Noncurrent versions and deleted keys are excluded. If an ordinary list still shows a legacy entry without a matching current object version, the directory request fails with `NoSuchKey`. A cold or encrypted current object, a file/directory name conflict (for example `photos/a` and `photos/a/b`), or an unrepresentable relative path fails the entire request. Empty path components (including S3 folder-marker objects), `.` and `..` components, backslashes and NUL are rejected. Builds are limited to 10,000 files, 64 relative path components and a 64 MiB builder manifest budget. No partial CID is returned.

After the snapshot closes, the gateway assembles UnixFS blocks on hot Kubo with `pin=false`. The CID names that immutable snapshot; later S3 writes or deletes do not update it. Requesting a CID does not pin or unpin any DAG, reserve storage, or extend object retention. Unpinned blocks may be garbage-collected, and a CID is not a guarantee of future availability. Sharing a reachable CID gives its recipients access through IPFS independently of subsequent S3 authorization changes.

## Save or release a directory root

To serve a [static website with DNSLink](../deploy/website/README.md), save `version` with an `index.html` and its relative assets. Keep the previous root through DNS propagation and the rollback window.

Send a separate empty-body SigV4 request to the path-style bucket URL. Include the selector and prefix in the signed query. Save returns `200` with the confirmed root in `x-ipfs3-directory-cid`. Record that CID to access the snapshot through IPFS or to release a named version later.

```http
POST /media?ipfs3-directory-root=latest&prefix=photos%2F
POST /media?ipfs3-directory-root=version&prefix=photos%2F
DELETE /media?ipfs3-directory-root=latest&prefix=photos%2F
DELETE /media?ipfs3-directory-root=version&prefix=photos%2F&versionId=<root-CID>
```

`latest` (also selected by `?ipfs3-directory-root&prefix=...`) holds one root for this bucket and prefix. Each save builds a fresh snapshot and replaces the previous reference only after hot Kubo acknowledges a recursive pin of the requested CID. A failed save leaves the published reference intact. A later latest save or release supersedes an in-flight latest save; the superseded save returns `409 OperationAborted`. Later changes to objects do not automatically refresh any root.

`version` retains one independent reference per distinct root CID for this bucket and prefix. Repeating a save of unchanged content does not create a second version. These versions are independent of S3 bucket versioning and of `latest`. Release returns `204`, including when the selected reference is already absent. It also works after the original objects have been deleted. It does not delete S3 objects or other root references.

Both operations require `ManageDirectoryRoot` and `ListObjectsV2` on the requested prefix. Grant the former explicitly to delegate root management to a prefix-scoped principal; read-only callers cannot mutate retention. Saving also requires `GetObject` on **every current key**, using existing tags and explicit denies in the same snapshot as the manifest. The representation and storage-class limits above apply. Do not combine the root selector with list pagination, other S3 subresources or ZIP controls.

Released and replaced roots, and roots from unsuccessful pin attempts, use the bucket's hot-unpin candidate mechanism. A shared Kubo repository must keep the physical pin: Kubo has no per-caller pin ownership, so removing it could release someone else's retention. Only a gateway-exclusive repository with hot cleanup enabled for the bucket may remove a physical pin, after checking the remaining references. An HTTP `204` confirms release of the gateway reference, not block deletion.
