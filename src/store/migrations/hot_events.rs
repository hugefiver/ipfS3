use sea_orm::{ConnectionTrait, DatabaseBackend, DbErr};

const OBJECT: &str = "SELECT OLD.bucket AS bucket, OLD.cid AS cid";
const VERSION: &str = "SELECT OLD.bucket AS bucket, o.cid FROM objects o WHERE o.id=OLD.object_id";
const RESIDENCY: &str = "SELECT o.bucket, OLD.cid AS cid FROM objects o WHERE o.id=OLD.object_id";
const PART: &str =
    "SELECT u.bucket, OLD.cid AS cid FROM multipart_uploads u WHERE u.upload_id=OLD.upload_id";
const ZIP_ENTRIES: &str = "SELECT OLD.bucket AS bucket, e.cid FROM zip_manifest_entries e WHERE e.batch_id=OLD.id AND e.version_row_id IS NULL";
const ZIP_V2_STAGING: &str = "SELECT OLD.bucket AS bucket, OLD.input_art_cid AS cid
    UNION ALL SELECT OLD.bucket, e.cid FROM zip_v2_manifest e WHERE e.batch_id=OLD.id
    AND (NEW.state='fenced' OR NOT EXISTS (SELECT 1 FROM zip_manifest_entries m
        WHERE m.batch_id=e.batch_id AND m.path=e.path AND m.version_row_id IS NOT NULL))";
const ZIP_ROOT: &str = "SELECT b.bucket, OLD.cid AS cid FROM zip_batches b WHERE b.id=OLD.batch_id";
const PIN_REF: &str = "SELECT o.bucket, COALESCE(p.source_cid, OLD.cid) AS cid FROM objects o
    JOIN pin_resources p ON p.provider=OLD.provider AND p.cid=OLD.cid WHERE o.id=OLD.owner_object_id";
const PIN_RESOURCE: &str =
    "SELECT o.bucket, COALESCE(OLD.source_cid, OLD.cid) AS cid FROM pin_refs r
    JOIN objects o ON o.id=r.owner_object_id WHERE r.provider=OLD.provider AND r.cid=OLD.cid";

pub(super) async fn install<C: ConnectionTrait>(db: &C) -> Result<(), DbErr> {
    let pg = match db.get_database_backend() {
        DatabaseBackend::Sqlite => false,
        DatabaseBackend::Postgres => true,
        _ => return Err(DbErr::Migration("unsupported database".into())),
    };
    // These JSON columns predate schema validation, including historical receipts.
    let json = |column: &str, path: &str| {
        if pg {
            format!(
                "CASE WHEN pg_input_is_valid({column}, 'jsonb') THEN {column}::jsonb {path} END"
            )
        } else {
            format!("CASE WHEN json_valid({column}) THEN {column} {path} END")
        }
    };
    let archive = json("NEW.terminal_result", "->> 'archive_cid'");
    let legacy_proof = json("b.legacy_input_proof_json", "->> 'cid'");
    let metadata_path = "-> 'legacy_input_metadata' ->> 'cid'";
    let legacy_metadata = json("b.captured_options", metadata_path);
    let old_input = json("OLD.captured_options", metadata_path);
    let new_input = json("NEW.captured_options", metadata_path);
    let staging_change = format!(
        "SELECT OLD.bucket AS bucket, {old_input} AS cid WHERE {old_input} IS DISTINCT FROM {new_input}"
    );
    let legacy_input = format!("COALESCE({legacy_proof}, {legacy_metadata})");
    let zip_import =
        "FROM zip_batches b WHERE b.id=OLD.id AND b.source='import' AND b.state='open'";
    let import_staging = format!(
        "SELECT OLD.bucket AS bucket, {legacy_input} AS cid {zip_import}
         UNION ALL SELECT OLD.bucket, e.cid FROM zip_manifest_entries e
         JOIN zip_batches b ON b.id=e.batch_id WHERE b.id=OLD.id AND b.source='import' AND b.state='open'"
    );
    let legacy_mpu = "FROM zip_batches b WHERE b.id=OLD.upload_id AND b.bucket=OLD.bucket
         AND b.source='mpu' AND b.state='open'";
    let upload_parts = format!(
        "SELECT OLD.bucket AS bucket, p.cid FROM multipart_parts p WHERE p.upload_id=OLD.upload_id
         UNION ALL SELECT OLD.bucket, r.prepared_archive_cid FROM zip_mpu_replays r WHERE r.batch_id IN (SELECT b.id {legacy_mpu})
         UNION ALL SELECT OLD.bucket, e.cid FROM zip_manifest_entries e WHERE e.batch_id IN (SELECT b.id {legacy_mpu})"
    );
    let direct_staging = "SELECT OLD.bucket AS bucket, e.cid FROM zip_manifest_entries e
         JOIN zip_batches b ON b.id=e.batch_id WHERE b.id=OLD.mutation_id AND b.bucket=OLD.bucket
         AND b.archive_key=OLD.key AND b.source='direct' AND b.state='open'";
    let zip_finish = format!(
        "{ZIP_ENTRIES}
         UNION ALL SELECT OLD.bucket, r.prepared_archive_cid FROM zip_mpu_replays r WHERE r.batch_id=OLD.id
         UNION ALL SELECT OLD.bucket, {legacy_input} FROM zip_batches b WHERE b.id=OLD.id
         UNION ALL SELECT OLD.bucket, {archive}"
    );
    let import_finish = format!("{import_staging} UNION ALL SELECT NEW.bucket, NEW.final_cid");
    let root = "SELECT OLD.bucket AS bucket, OLD.root_cid AS cid";
    let root_active = "OLD.tier='hot' AND OLD.logical_released_at IS NULL";
    let root_changed = format!(
        "{root_active} AND (NEW.logical_released_at IS NOT NULL OR NEW.tier<>'hot'
         OR NEW.cid<>OLD.cid OR NEW.batch_id<>OLD.batch_id OR NEW.node_identity<>OLD.node_identity)"
    );

    for (table, name, event, when, released) in [
        ("objects", "object_delete", "AFTER DELETE", "TRUE", OBJECT),
        (
            "objects",
            "object_change",
            "AFTER UPDATE OF cid,bucket,is_latest",
            "OLD.cid<>NEW.cid OR OLD.bucket<>NEW.bucket OR (OLD.is_latest AND NOT NEW.is_latest)",
            "SELECT OLD.bucket AS bucket, OLD.cid AS cid WHERE OLD.cid<>NEW.cid OR OLD.bucket<>NEW.bucket
             OR NOT EXISTS (SELECT 1 FROM object_versions v WHERE v.object_id=OLD.id)",
        ),
        (
            "object_versions",
            "version_delete",
            "BEFORE DELETE",
            "OLD.object_id IS NOT NULL",
            VERSION,
        ),
        (
            "object_versions",
            "version_change",
            "AFTER UPDATE OF object_id,bucket",
            "OLD.object_id IS NOT NULL AND (OLD.object_id IS DISTINCT FROM NEW.object_id OR OLD.bucket<>NEW.bucket)",
            VERSION,
        ),
        (
            "multipart_parts",
            "part_delete",
            "AFTER DELETE",
            "TRUE",
            PART,
        ),
        (
            "multipart_parts",
            "part_replace",
            "AFTER UPDATE OF cid,upload_id",
            "OLD.cid<>NEW.cid OR OLD.upload_id<>NEW.upload_id",
            PART,
        ),
        // The FK cascade removes the parent bucket lookup before part row triggers can see it.
        (
            "multipart_uploads",
            "upload_delete",
            "BEFORE DELETE",
            "TRUE",
            &upload_parts,
        ),
        (
            "standard_mutation_leases",
            "lease_delete",
            "AFTER DELETE",
            "TRUE",
            direct_staging,
        ),
        (
            "standard_mutation_leases",
            "lease_takeover",
            "AFTER UPDATE OF mutation_id",
            "OLD.mutation_id<>NEW.mutation_id",
            direct_staging,
        ),
        (
            "zip_batches",
            "zip_publish",
            "AFTER UPDATE OF state",
            "OLD.state='open' AND NEW.state='published'",
            &zip_finish,
        ),
        (
            "zip_batches",
            "zip_staging_replace",
            "AFTER UPDATE OF captured_options",
            "OLD.source='import' AND OLD.state='open' AND OLD.legacy_input_proof_json IS NULL",
            &staging_change,
        ),
        (
            "zip_v2_executions",
            "zip_v2_finish",
            "AFTER UPDATE OF state",
            "OLD.state IN ('pending','admitted') AND NEW.state IN ('completed','fenced')",
            ZIP_V2_STAGING,
        ),
        (
            "import_jobs",
            "import_finish",
            "AFTER UPDATE OF state",
            "OLD.state IN ('queued','running') AND NEW.state IN ('completed','failed','superseded')",
            &import_finish,
        ),
        (
            "import_jobs",
            "import_delete",
            "BEFORE DELETE",
            "OLD.state IN ('queued','running')",
            &import_staging,
        ),
        (
            "version_residencies",
            "residency_move",
            "AFTER UPDATE OF primary_tier,cid",
            "OLD.primary_tier='hot' AND (NEW.primary_tier<>'hot' OR OLD.cid<>NEW.cid)",
            RESIDENCY,
        ),
        (
            "residency_references",
            "hold_delete",
            "BEFORE DELETE",
            "OLD.tier='hot'",
            RESIDENCY,
        ),
        (
            "residency_references",
            "hold_change",
            "AFTER UPDATE OF tier,cid,object_id",
            "OLD.tier='hot' AND (NEW.tier<>'hot' OR NEW.cid<>OLD.cid OR NEW.object_id<>OLD.object_id)",
            RESIDENCY,
        ),
        ("pin_refs", "pin_release", "BEFORE DELETE", "TRUE", PIN_REF),
        (
            "pin_refs",
            "pin_change",
            "AFTER UPDATE OF cid,owner_object_id",
            "OLD.cid<>NEW.cid OR OLD.owner_object_id<>NEW.owner_object_id",
            PIN_REF,
        ),
        (
            "pin_resources",
            "pin_resource_delete",
            "BEFORE DELETE",
            "TRUE",
            PIN_RESOURCE,
        ),
        (
            "directory_roots",
            "directory_root_delete",
            "AFTER DELETE",
            "TRUE",
            OBJECT,
        ),
        (
            "directory_roots",
            "directory_root_change",
            "AFTER UPDATE OF cid,bucket",
            "OLD.cid<>NEW.cid OR OLD.bucket<>NEW.bucket",
            OBJECT,
        ),
        (
            "zip_batches",
            "zip_batch_root_delete",
            "AFTER DELETE",
            "OLD.root_cid IS NOT NULL",
            root,
        ),
        (
            "zip_batches",
            "zip_batch_root_change",
            "AFTER UPDATE OF root_cid,bucket",
            "OLD.root_cid IS NOT NULL AND (OLD.root_cid IS DISTINCT FROM NEW.root_cid OR OLD.bucket<>NEW.bucket)",
            root,
        ),
        (
            "zip_root_references",
            "root_ref_delete",
            "BEFORE DELETE",
            root_active,
            ZIP_ROOT,
        ),
        (
            "zip_root_references",
            "root_ref_release",
            "AFTER UPDATE OF logical_released_at,tier,cid,batch_id,node_identity",
            &root_changed,
            ZIP_ROOT,
        ),
    ] {
        let name = format!("hot_unpin_{name}");
        let insert = format!(
            "INSERT INTO hot_unpin_candidates(bucket,cid)
             SELECT DISTINCT b.bucket, lost.cid FROM hot_unpin_buckets b JOIN ({released}) lost ON lost.bucket=b.bucket
             WHERE lost.cid<>'' ORDER BY b.bucket, lost.cid ON CONFLICT(bucket,cid) DO UPDATE
             SET available_at=0 WHERE hot_unpin_candidates.available_at<>0 AND NOT EXISTS
             (SELECT 1 FROM hot_unpin_receipts r WHERE r.cid=excluded.cid);"
        );
        let trigger = if pg {
            let ret = if event.ends_with("DELETE") {
                "OLD"
            } else {
                "NEW"
            };
            db.execute_unprepared(&format!(
                "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {insert} RETURN {ret}; END; $$"
            )).await?;
            format!(
                "CREATE TRIGGER {name} {event} ON {table} FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION {name}()"
            )
        } else {
            format!(
                "CREATE TRIGGER {name} {event} ON {table} FOR EACH ROW WHEN ({when}) BEGIN {insert} END"
            )
        };
        db.execute_unprepared(&trigger).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "hot_events_tests.rs"]
mod tests;
