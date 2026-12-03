# Hot pin release

Hot release removes a Kubo pin after the gateway releases a reference. It does not remove blocks. Repository garbage collection runs separately; one open multipart upload blocks repository GC but does not prevent releasing unrelated hot pins.

Enable a bucket by name with a controlled update to the metadata database (SQLite or PostgreSQL):

```sql
INSERT INTO hot_unpin_buckets(bucket) VALUES ('archive') ON CONFLICT DO NOTHING;
```

The allowlist starts empty, including after an upgrade. Enabling it starts capturing release events; it does not scan or adopt existing Kubo pins. The policy belongs to the bucket name. Deleting the S3 bucket leaves its queued cleanup intact, and a bucket recreated under that name inherits the policy. Remove the row to disable future cleanup and cancel candidates that have not been dispatched:

```sql
DELETE FROM hot_unpin_buckets WHERE bucket='archive';
```

Use gateway-managed repositories. An external client that pins data or writes blocks directly to the same Kubo repository does not participate in gateway reference tracking or the maintenance window. A bucket allowlist controls which events authorize release; references in **all** buckets, including noncurrent versions and pending imports, still protect their CIDs.

## Processing and recovery

Gateway writes record a released CID and its owning bucket in the same transaction that removes the holder. Publishing or staging a CID again, even in a different bucket, requeues any released primary pin. Use the gateway for object, upload, pin and directory-root mutations; direct metadata edits bypass these write boundaries.

The maintenance executor processes a bounded page with its writers parked. It checks object, multipart, import, backup, tier-transition and directory-root holders in bulk, including CIDv0 and the equivalent DAG-PB CIDv1. A still-held candidate is deferred. A new release event in its enabled bucket makes the candidate due again unless a prior removal is unresolved. Each exact Kubo pin index requires its own receipt. An ambiguous batch is retried one member at a time; Kubo's explicit “not pinned or pinned indirectly” response settles that member. New references after a release schedule a new primary pin. Repository GC waits while an outcome is unresolved.

```sql
SELECT cid,state,attempts FROM hot_unpin_receipts ORDER BY cid;
```

`retry` means the RPC ended without confirming that CID; another maintenance window can settle it. `restoring` waits for a replacement pin. `failed` requires operator action after repeated failures. `dispatched` means the RPC may still be running: **keep writers stopped** until the old request can no longer execute on Kubo. Do not delete a receipt to force GC. After quiescing every gateway, establishing that the old Kubo request has stopped and correcting the failure, set that receipt to `state='retry',attempts=0`. Re-enable its originating bucket and restore the `(bucket,cid)` candidate if a policy change removed it. Start the gateways with the same database and Kubo repository.
