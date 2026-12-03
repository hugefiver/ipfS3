mod baseline;
mod hot_events;
mod hot_reprotect;

pub const VERSION: &str = "m20261203_000001_repo_maintenance";

pub(super) fn schema(postgres: bool) -> Vec<String> {
    let mut sql = baseline::schema(postgres);
    hot_events::append(&mut sql, postgres);
    hot_reprotect::append(&mut sql, postgres);
    sql.push(format!(
        "INSERT INTO seaql_migrations(version,applied_at) VALUES ('{VERSION}',{})",
        chrono::Utc::now().timestamp()
    ));
    sql
}
