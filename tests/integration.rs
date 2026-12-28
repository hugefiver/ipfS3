#[path = "support/optimistic_integrity.rs"]
mod optimistic_integrity;
mod support;

// optimistic_integrity imports its shared fixtures from the integration root.
use chrono::Duration as ChronoDuration;
use common::{
    FIRST_ENTRY_BYTES, PIN_CID_ENTRY1, PIN_CID_ENTRY2, PIN_CID_PART, PIN_CID_ROOT,
    SECOND_ENTRY_BYTES, assert_put_cid_headers, latest_pinning_object, signed_complete_multipart,
    signed_copy_with_tagging, signed_create_multipart_zip_upload_with_tagging,
    signed_delete_object, signed_delete_object_tagging, signed_get, signed_put_object_tagging,
    signed_put_with_tagging, signed_upload_part, xml_text,
};
use http::StatusCode;
use ipfs_s3_gateway::store;
use support::decompress::{AddReply, legal_two_entry_zip};
use support::pinning::{PinningHarnessConfig, TEST_CID};

#[path = "integration/attributes.rs"]
mod attributes;

#[path = "integration/basics.rs"]
mod basics;

#[path = "integration/batch.rs"]
mod batch;

#[path = "integration/bucket_acl.rs"]
mod bucket_acl;

#[path = "integration/car.rs"]
mod car;

#[path = "integration/common.rs"]
mod common;

#[path = "integration/cross_bucket_zip.rs"]
mod cross_bucket_zip;

#[path = "integration/direct_zip.rs"]
mod direct_zip;

#[path = "integration/direct_zip_edges.rs"]
mod direct_zip_edges;

#[path = "integration/direct_zip_rebuild.rs"]
mod direct_zip_rebuild;

#[path = "integration/directory_cid.rs"]
mod directory_cid;

#[path = "integration/directory_import.rs"]
mod directory_import;

#[path = "integration/encryption.rs"]
mod encryption;

#[path = "integration/imports.rs"]
mod imports;

#[path = "integration/lifecycle_expiration.rs"]
mod lifecycle_expiration;

#[path = "integration/lifecycle_multipart.rs"]
mod lifecycle_multipart;

#[path = "integration/manifest_export.rs"]
mod manifest_export;

#[path = "integration/part_copy.rs"]
mod part_copy;

#[path = "integration/pinning.rs"]
mod pinning;

#[path = "integration/prefix_zip.rs"]
mod prefix_zip;

#[path = "integration/properties.rs"]
mod properties;

#[path = "integration/recovery.rs"]
mod recovery;

#[path = "integration/search.rs"]
mod search;

#[path = "integration/select.rs"]
mod select;

#[path = "integration/sigv4.rs"]
mod sigv4;

#[path = "integration/snapshot_browse.rs"]
mod snapshot_browse;

#[path = "integration/snapshot_manage.rs"]
mod snapshot_manage;

#[path = "integration/snapshot_restore.rs"]
mod snapshot_restore;

#[path = "integration/sync.rs"]
mod sync;

#[path = "integration/tag_search.rs"]
mod tag_search;

#[path = "integration/tier_reads.rs"]
mod tier_reads;

#[path = "integration/versioning.rs"]
mod versioning;

#[path = "integration/zip.rs"]
mod zip;
