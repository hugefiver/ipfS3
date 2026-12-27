CREATE TABLE seaql_migrations (version VARCHAR NOT NULL PRIMARY KEY, applied_at BIGINT NOT NULL);
CREATE TABLE buckets (
    name TEXT PRIMARY KEY NOT NULL,
    created_at @TIME@ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    owner TEXT,
    versioning_status TEXT CHECK (versioning_status IS NULL OR versioning_status IN ('Enabled', 'Suspended')),
    canned_acl TEXT CHECK (canned_acl IN ('private', 'public-read', 'public-read-write', 'authenticated-read')),
    quota_bytes BIGINT CHECK (quota_bytes IS NULL OR (quota_bytes>=0@QUOTA_INTEGER@)),
    used_bytes BIGINT NOT NULL DEFAULT 0,
    incarnation TEXT NOT NULL DEFAULT @BUCKET_INCARNATION@,
    cors_json TEXT,
    cors_created_at @TIME@,
    cors_updated_at @TIME@,
    lifecycle_json TEXT CHECK (lifecycle_json IS NULL OR @JSON_CHECK@),
    lifecycle_revision BIGINT CHECK (lifecycle_revision>0),
    lifecycle_scan_cursor TEXT,
    lifecycle_scan_lease_epoch BIGINT NOT NULL DEFAULT 0 CHECK (lifecycle_scan_lease_epoch>=0),
    lifecycle_scan_lease_until @TIME@,
    lifecycle_created_at @TIME@,
    lifecycle_updated_at @TIME@,
    lifecycle_last_scanned_at @TIME@,
    CHECK ((cors_json IS NULL)=(cors_created_at IS NULL) AND (cors_json IS NULL)=(cors_updated_at IS NULL)),
    CHECK ((lifecycle_revision IS NULL)=(lifecycle_created_at IS NULL) AND (lifecycle_revision IS NULL)=(lifecycle_updated_at IS NULL) AND
           (lifecycle_revision IS NOT NULL OR (lifecycle_json IS NULL AND lifecycle_scan_cursor IS NULL AND lifecycle_scan_lease_epoch=0 AND lifecycle_scan_lease_until IS NULL AND lifecycle_last_scanned_at IS NULL)))
);
CREATE UNIQUE INDEX uq_buckets_incarnation ON buckets(incarnation);
CREATE TABLE objects (id TEXT PRIMARY KEY NOT NULL, bucket TEXT NOT NULL REFERENCES buckets(name) ON DELETE CASCADE, key TEXT NOT NULL, cid TEXT NOT NULL, size BIGINT NOT NULL, content_type TEXT, etag TEXT NOT NULL, metadata @JSON@, encrypted BOOLEAN NOT NULL DEFAULT FALSE, key_wrap TEXT, multipart BOOLEAN NOT NULL DEFAULT FALSE, is_latest BOOLEAN NOT NULL DEFAULT TRUE, created_at @TIME@ NOT NULL DEFAULT CURRENT_TIMESTAMP, sse_c_key_fingerprint TEXT, UNIQUE(bucket, key, id));
CREATE UNIQUE INDEX idx_objects_latest ON objects(bucket,key) WHERE is_latest=TRUE;
CREATE TABLE multipart_uploads (upload_id TEXT PRIMARY KEY NOT NULL, object_id TEXT NOT NULL, bucket TEXT NOT NULL REFERENCES buckets(name) ON DELETE CASCADE, key TEXT NOT NULL, created_at @TIME@ NOT NULL DEFAULT CURRENT_TIMESTAMP, encryption_mode TEXT NOT NULL DEFAULT 'none', key_wrap TEXT, content_type TEXT, metadata @JSON@, decompress_zip_target TEXT, decompress_zip_result BOOLEAN NOT NULL DEFAULT TRUE, sse_c_key_fingerprint TEXT, tags_json @JSON@ NOT NULL DEFAULT '[]', pin_decision_json @JSON@, zip_intent_json TEXT);
CREATE TABLE multipart_parts (upload_id TEXT NOT NULL REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE, part_number INTEGER NOT NULL, cid TEXT NOT NULL, size BIGINT NOT NULL, etag TEXT NOT NULL, uploaded_at @TIME@ NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(upload_id,part_number));
CREATE TABLE object_tags (object_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, CONSTRAINT pk_object_tags PRIMARY KEY(object_id,key), FOREIGN KEY(object_id) REFERENCES objects(id) ON DELETE CASCADE);
CREATE TABLE object_versions (id TEXT PRIMARY KEY NOT NULL, bucket TEXT NOT NULL REFERENCES buckets(name) ON DELETE CASCADE, key TEXT NOT NULL, version_id TEXT, kind TEXT NOT NULL, object_id TEXT REFERENCES objects(id) ON DELETE CASCADE, pin_decision TEXT, sequence BIGINT NOT NULL, is_latest BOOLEAN NOT NULL, lifecycle_age_started_at @TIME@ NOT NULL, became_noncurrent_at @TIME@, created_at @TIME@ NOT NULL, updated_at @TIME@ NOT NULL, storage_tier TEXT NOT NULL DEFAULT 'hot' CHECK(storage_tier IN ('hot','cold')), CONSTRAINT ck_object_versions_kind CHECK(kind IN ('object','delete_marker')), CONSTRAINT ck_object_versions_kind_object CHECK((kind='object' AND object_id IS NOT NULL) OR (kind='delete_marker' AND object_id IS NULL)));
CREATE UNIQUE INDEX uq_object_versions_latest ON object_versions(bucket,key) WHERE is_latest=TRUE;
CREATE UNIQUE INDEX object_versions_pin_revision ON object_versions(@PIN_REVISION@) WHERE pin_decision IS NOT NULL;
CREATE UNIQUE INDEX uq_object_versions_sequence ON object_versions(bucket,key ASC,sequence DESC);
CREATE UNIQUE INDEX uq_object_versions_null_slot ON object_versions(bucket,key) WHERE version_id IS NULL;
CREATE UNIQUE INDEX uq_object_versions_public_id ON object_versions(bucket,key,version_id) WHERE version_id IS NOT NULL;
CREATE UNIQUE INDEX uq_object_versions_residency_owner ON object_versions(id,object_id);
CREATE UNIQUE INDEX uq_objects_residency_content ON objects(id,cid);
