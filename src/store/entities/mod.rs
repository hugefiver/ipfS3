pub mod bucket;
pub mod bucket_cors_config;
pub mod bucket_lifecycle_config;
pub mod import_destination;
pub mod import_job;
pub mod import_job_request;
pub mod import_job_result;
pub mod import_job_target;
pub mod import_prefix_claim;
pub mod lifecycle_action;
pub mod lifecycle_transition;
pub mod multipart_part;
pub mod multipart_upload;
pub mod object;
pub mod object_tag;
pub mod object_version;
pub mod physical_residency;
pub mod residency_backfill;
pub mod residency_reference;
pub mod standard_mutation_lease;
pub mod version_residency;
pub mod zip_batch;
pub mod zip_manifest_entry;
pub mod zip_root_build;
pub mod zip_root_reference;

#[cfg(test)]
mod tests {
    use super::object_tag;
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, EntityTrait, IntoActiveModel};

    async fn setup() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        crate::store::run_migrations(&db).await.unwrap();
        db.execute_unprepared("INSERT INTO buckets (name) VALUES ('bucket')")
            .await
            .unwrap();
        db.execute_unprepared(
            "INSERT INTO objects (id, bucket, key, cid, size, etag) \
             VALUES ('object-1', 'bucket', 'key', 'QmObject', 7, 'QmObject')",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn ordinary_object_tags_round_trip() {
        let db = setup().await;
        let tag = object_tag::Model {
            object_id: "object-1".to_owned(),
            key: "environment".to_owned(),
            value: "test".to_owned(),
        };
        object_tag::Entity::insert(tag.clone().into_active_model())
            .exec(&db)
            .await
            .unwrap();

        assert_eq!(
            object_tag::Entity::find_by_id((tag.object_id.clone(), tag.key.clone()))
                .one(&db)
                .await
                .unwrap()
                .unwrap(),
            tag
        );
    }
}
