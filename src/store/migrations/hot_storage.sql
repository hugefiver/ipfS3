CREATE TABLE primary_pins (
    cid TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    generation BIGINT NOT NULL DEFAULT 0,
    available_at BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX primary_pins_due ON primary_pins(available_at, cid) WHERE state IN ('pending','claimed');
CREATE TABLE hot_unpin_buckets (bucket TEXT PRIMARY KEY NOT NULL);
CREATE TABLE hot_unpin_candidates (
    bucket TEXT NOT NULL REFERENCES hot_unpin_buckets(bucket) ON DELETE CASCADE,
    cid TEXT NOT NULL,
    available_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY(bucket,cid)
);
CREATE INDEX hot_unpin_due ON hot_unpin_candidates(available_at,cid);
CREATE INDEX hot_unpin_by_cid ON hot_unpin_candidates(cid);
-- Dispatched operations outlive the bucket policy that authorized them.
CREATE TABLE hot_unpin_receipts (cid TEXT PRIMARY KEY NOT NULL, attempts INTEGER NOT NULL DEFAULT 1, state TEXT NOT NULL CHECK (state IN ('dispatched','retry','restoring','failed')));
CREATE TABLE directory_roots (
    bucket TEXT NOT NULL REFERENCES buckets(name) ON DELETE CASCADE,
    prefix TEXT NOT NULL, version TEXT NOT NULL, cid TEXT NOT NULL,
    PRIMARY KEY(bucket,prefix,version)
);
CREATE INDEX directory_roots_cid ON directory_roots(cid);
CREATE TABLE directory_root_updates (
    bucket TEXT NOT NULL REFERENCES buckets(name) ON DELETE CASCADE,
    prefix TEXT NOT NULL, token TEXT NOT NULL, PRIMARY KEY(bucket,prefix)
);
CREATE TABLE repo_maintenance (id INTEGER PRIMARY KEY, owner TEXT, last_gc BIGINT NOT NULL DEFAULT 0);
INSERT INTO repo_maintenance(id) VALUES (1);
CREATE TABLE repo_gateways (instance TEXT PRIMARY KEY NOT NULL, parked TEXT);

CREATE INDEX hot_objects ON objects(cid);
CREATE INDEX hot_object_versions ON object_versions(object_id);
CREATE INDEX hot_pin_source ON pin_resources(source_cid);
CREATE INDEX hot_parts ON multipart_parts(cid);
CREATE INDEX zip_manifest_cid ON zip_manifest_entries(cid) WHERE cid IS NOT NULL;
CREATE INDEX zip_active_input_cid ON zip_batches(input_art_cid) WHERE v2_state IN ('pending','admitted') AND input_art_cid IS NOT NULL;
CREATE INDEX hot_v2_import_source ON zip_v2_import_requests(source_descriptor);
CREATE INDEX zip_mpu_pending_archive ON zip_mpu_replays(prepared_archive_cid) WHERE archive_cid IS NULL AND prepared_archive_cid IS NOT NULL;
CREATE INDEX hot_zip_root ON zip_root_references(tier,cid) WHERE logical_released_at IS NULL;
CREATE INDEX import_active_source_cid ON import_jobs(source_value) WHERE source_type='cid' AND state IN ('queued','running');
CREATE INDEX hot_transition_source ON lifecycle_transitions(source_tier,source_cid) WHERE settlement_kind IS NULL;
