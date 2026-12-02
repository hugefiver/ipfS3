//! Predecessor schema fixtures for shared storage migrations.
use crate::store::migrations::bridge;

/// The common deployed file-pin layout, before the ACL, quota and primary-pin upgrades.
pub async fn install_file_pin_fixture(
    db: &sea_orm::DatabaseConnection,
) -> Result<(), sea_orm::DbErr> {
    use sea_orm::ConnectionTrait;
    db.execute_unprepared(super::CREATE_LEDGER).await?;
    super::baseline::install(db).await?;
    super::index_file_pins(db).await?;
    db.execute_unprepared("INSERT INTO seaql_migrations VALUES ('m20261120_000001_file_pins',0)")
        .await?;
    Ok(())
}
pub mod m20250701_000001_init;
pub mod m20260707_000001_decompress_zip;
pub mod m20260720_000001_sse_c_key_fingerprint;
pub mod m20260721_000001_object_tagging;
pub mod m20260729_000001_ipfs3_import;
pub mod m20260729_000002_postgres_utc_timestamps;
pub mod m20260730_000001_standard_mutation_fence;
pub mod m20260813_000001_postgres_json_columns;
pub mod m20260825_000001_object_versioning;
pub mod m20260826_000001_lifecycle_expiration;
pub mod m20260831_000001_bucket_cors;
pub mod m20260901_000001_lifecycle_abort_multipart;
pub mod m20260912_000001_residency_references;
pub mod m20260912_000002_lifecycle_transition;
pub mod m20260919_000001_standard_mutation_lease;
pub mod m20260927_000001_zip_batches;
pub mod m20260927_000002_import_zip_root_capture;
pub mod m20260927_000003_zip_mpu_replay;
pub mod m20260927_000004_zip_v2_execution;
pub mod m20260927_000005_zip_v2_import;
pub mod m20260927_000006_zip_v2_mpu_intake;
pub mod m20260927_000007_zip_v2_mpu_completion;
pub mod m20261008_000001_zip_intent_capture;
pub mod m20261013_000001_zip_root_logical_release;
pub mod m20261023_000001_inline_documents;
