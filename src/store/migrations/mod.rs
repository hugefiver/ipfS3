mod baseline;

pub const VERSION: &str = "m20261204_000006_hot_events";

pub(super) fn schema(postgres: bool) -> Vec<String> {
    let mut sql = baseline::schema(postgres);
    sql.push(format!(
        "INSERT INTO seaql_migrations(version,applied_at) VALUES ('{VERSION}',{})",
        chrono::Utc::now().timestamp()
    ));
    sql
}
