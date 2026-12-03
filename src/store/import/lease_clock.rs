use chrono::{DateTime, Utc};
use sea_orm::{
    DatabaseBackend,
    sea_query::{Expr, ExprTrait, SimpleExpr},
};

/// Database-clock lease predicate used by every claim-owned statement.
///
/// PostgreSQL's transaction clock is intentionally unsuitable here because a
/// transaction may have waited on a lock. SQLite timestamps are normalized
/// through `julianday`, avoiding lexical comparisons between timestamp text
/// encodings.
pub(crate) fn active_lease(backend: DatabaseBackend) -> SimpleExpr {
    match backend {
        DatabaseBackend::Postgres => Expr::cust("\"locked_until\" > clock_timestamp()"),
        DatabaseBackend::Sqlite => Expr::cust("julianday(\"locked_until\") > julianday('now')"),
        DatabaseBackend::MySql => Expr::cust("`locked_until` > UTC_TIMESTAMP(6)"),
    }
}

/// Validates a proposed renewal against the same execution-time database clock
/// as the active-lease fence.
pub(crate) fn lease_end_is_future(
    backend: DatabaseBackend,
    lease_until: DateTime<Utc>,
) -> SimpleExpr {
    match backend {
        DatabaseBackend::Postgres => Expr::value(lease_until).gt(Expr::cust("clock_timestamp()")),
        DatabaseBackend::Sqlite => {
            Expr::cust_with_values("julianday(?) > julianday('now')", [lease_until])
        }
        DatabaseBackend::MySql => Expr::cust_with_values("? > UTC_TIMESTAMP(6)", [lease_until]),
    }
}
