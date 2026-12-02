use sea_orm::{ConnectionTrait, DatabaseBackend, DbErr};

/// A released row is a tombstone, not a pin receipt. Writers using legacy or
/// synchronous publication paths must restore it too, including in other buckets.
pub(super) async fn install<C: ConnectionTrait>(db: &C) -> Result<(), DbErr> {
    let pg = db.get_database_backend() == DatabaseBackend::Postgres;
    let descriptor = if pg {
        "CASE WHEN pg_input_is_valid(NEW.source_descriptor,'jsonb') THEN CASE WHEN NEW.source_descriptor::jsonb ->> 0='cid' THEN NEW.source_descriptor::jsonb ->> 1 END END"
    } else {
        "CASE WHEN json_valid(NEW.source_descriptor) THEN CASE WHEN json_extract(NEW.source_descriptor,'$[0]')='cid' THEN json_extract(NEW.source_descriptor,'$[1]') END END"
    };
    for (table, column, select) in [
        ("objects", "cid,is_latest", "SELECT NEW.cid WHERE NEW.is_latest"),
        ("object_versions", "object_id", "SELECT o.cid FROM objects o WHERE o.id=NEW.object_id"),
        ("multipart_parts", "cid", "SELECT NEW.cid"),
        (
            "residency_references",
            "cid,tier",
            "SELECT NEW.cid WHERE NEW.tier='hot'",
        ),
        (
            "pin_refs",
            "cid,expires_at",
            "SELECT NEW.cid UNION SELECT o.cid FROM objects o WHERE o.id=NEW.owner_object_id UNION SELECT p.source_cid FROM pin_resources p WHERE p.cid=NEW.cid AND p.provider=NEW.provider",
        ),
        (
            "zip_root_references",
            "cid",
            "SELECT NEW.cid WHERE NEW.tier='hot' AND NEW.logical_released_at IS NULL",
        ),
        ("zip_manifest_entries", "cid", "SELECT NEW.cid"),
        ("zip_v2_manifest", "cid", "SELECT NEW.cid"),
        (
            "zip_v2_executions",
            "input_art_cid",
            "SELECT NEW.input_art_cid",
        ),
        (
            "zip_mpu_replays",
            "prepared_archive_cid",
            "SELECT NEW.prepared_archive_cid",
        ),
        (
            "import_job_requests",
            "source_value",
            "SELECT NEW.source_value",
        ),
        (
            "zip_v2_import_requests",
            "source_descriptor",
            &format!("SELECT {descriptor}"),
        ),
    ] {
        let reset = format!(
            "UPDATE primary_pins SET state='pending', attempts=0, available_at=0, generation=generation+1 WHERE state IN ('released','failed') AND cid IN ({select});"
        );
        let name = format!("hot_reprotect_{table}");
        if pg {
            db.execute_unprepared(&format!("CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {reset} RETURN NEW; END; $$; CREATE TRIGGER {name} AFTER INSERT OR UPDATE OF {column} ON {table} FOR EACH ROW EXECUTE FUNCTION {name}()" )).await?;
        } else {
            db.execute_unprepared(&format!("CREATE TRIGGER {name}_i AFTER INSERT ON {table} BEGIN {reset} END; CREATE TRIGGER {name}_u AFTER UPDATE OF {column} ON {table} BEGIN {reset} END" )).await?;
        }
    }
    let settle = "DELETE FROM hot_unpin_receipts WHERE cid=NEW.cid AND state IN ('restoring','retry','failed');";
    let trigger = if pg {
        format!(
            "CREATE FUNCTION hot_reprotected() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {settle} RETURN NEW; END; $$; CREATE TRIGGER hot_reprotected AFTER UPDATE OF state ON primary_pins FOR EACH ROW WHEN (NEW.state='pinned') EXECUTE FUNCTION hot_reprotected()"
        )
    } else {
        format!(
            "CREATE TRIGGER hot_reprotected AFTER UPDATE OF state ON primary_pins WHEN NEW.state='pinned' BEGIN {settle} END"
        )
    };
    db.execute_unprepared(&trigger).await?;
    Ok(())
}
