mod guards;

pub(super) fn schema(pg: bool) -> Vec<String> {
    let mut statements = Vec::new();
    for sql in [
        include_str!("baseline/core.sql"),
        include_str!("baseline/import.sql"),
        include_str!("baseline/lifecycle.sql"),
        include_str!("baseline/zip.sql"),
    ] {
        statements.push(
            sql.replace("@TIME@", if pg { "TIMESTAMPTZ" } else { "TIMESTAMP" })
                .replace(
                    "@TZ@",
                    if pg {
                        "TIMESTAMPTZ"
                    } else {
                        "timestamp_with_timezone_text"
                    },
                )
                .replace("@JSON@", if pg { "JSONB" } else { "TEXT" })
                .replace(
                    "@JSON_CHECK@",
                    if pg {
                        "pg_input_is_valid(lifecycle_json,'jsonb')"
                    } else {
                        "json_valid(lifecycle_json)"
                    },
                )
                .replace("@LEASE_TIME@", if pg { "TIMESTAMPTZ" } else { "TEXT" })
                .replace("@RELEASE_TIME@", if pg { "TIMESTAMPTZ" } else { "TEXT" })
                .replace(
                    "@HEX@",
                    if pg {
                        "~ '^[0-9a-f]{64}$'"
                    } else {
                        "NOT GLOB '*[^0-9a-f]*'"
                    },
                )
                .replace(
                    "@BUCKET_INCARNATION@",
                    if pg {
                        "(gen_random_uuid()::text)"
                    } else {
                        "''"
                    },
                )
                .replace(
                    "@QUOTA_INTEGER@",
                    if pg {
                        ""
                    } else {
                        " AND typeof(quota_bytes)='integer'"
                    },
                )
                .replace(
                    "@PIN_REVISION@",
                    if pg {
                        "(pin_decision::jsonb->>'control_revision')"
                    } else {
                        "json_extract(pin_decision,'$.control_revision')"
                    },
                ),
        );
    }
    statements.push(
        if pg {
            include_str!("baseline/quota_pg.sql")
        } else {
            include_str!("baseline/quota_sqlite.sql")
        }
        .to_owned(),
    );
    guards::append(&mut statements, pg);
    statements.push(include_str!("../pinning/resources/schema.sql").to_owned());
    statements.push(include_str!("hot_storage.sql").to_owned());
    statements
}
