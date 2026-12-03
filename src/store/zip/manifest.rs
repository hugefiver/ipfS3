use chrono::Utc;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseConnection, DatabaseTransaction, EntityTrait,
    QueryFilter, Set, TransactionTrait,
};
use std::collections::{HashMap, HashSet};

use super::{invalid, required, safe_code};
use crate::error::AppResult;
use crate::store::entities::{zip_batch, zip_manifest_entry};

#[derive(Clone, Debug)]
pub enum ManifestItem {
    Success {
        /// Unique durable binding path; may be a synthetic ordinal when the
        /// original S3 object key is not a representable UnixFS path.
        path: String,
        /// Exact published S3 key, independent of the durable binding path.
        object_key: String,
        cid: String,
        size: i64,
    },
    Failure {
        path: String,
        code: String,
    },
}

fn valid_path(path: &str) -> bool {
    required(path)
        && !path.starts_with('/')
        && !path.contains('\\')
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// Stores the final (not raw extraction) path set once, before root side effects.
/// A failed ZIP entry carries only a safe code; no raw client/server error text.
pub async fn prepare_manifest(
    db: &DatabaseConnection,
    id: &str,
    items: &[ManifestItem],
) -> AppResult<()> {
    let tx = db.begin().await?;
    prepare_in_transaction(&tx, id, items, false).await?;
    tx.commit().await?;
    Ok(())
}

impl ManifestItem {
    /// Accept an exact immutable replay only before root work.
    pub(crate) async fn prepare_manifest_in_transaction(
        tx: &DatabaseTransaction,
        id: &str,
        items: &[ManifestItem],
    ) -> AppResult<()> {
        prepare_in_transaction(tx, id, items, true).await
    }
}

async fn prepare_in_transaction(
    tx: &DatabaseTransaction,
    id: &str,
    items: &[ManifestItem],
    allow_replay: bool,
) -> AppResult<()> {
    let batch = super::batch::locked_open_batch(tx, id).await?;
    if (!batch.root_attached && !allow_replay)
        || batch.root_revision != 0
        || batch.root_epoch != 0
        || (batch.manifest_prepared && !allow_replay)
        || (allow_replay && (batch.root_status != "pending" || batch.source_published))
    {
        return Err(super::stale());
    }
    let existing = if batch.manifest_prepared {
        Some(
            entries(tx, id)
                .await?
                .into_iter()
                .map(|entry| (entry.path.clone(), entry))
                .collect::<HashMap<_, _>>(),
        )
    } else {
        super::batch::require_live_legacy_mpu_upload(tx, &batch).await?;
        None
    };
    let mut paths = HashSet::new();
    let mut inserts = Vec::new();
    let now = Utc::now();
    for item in items {
        let (path, object_key, cid, size, error_code) = match item {
            ManifestItem::Success {
                path,
                object_key,
                cid,
                size,
            } if required(object_key) && required(cid) && *size >= 0 => (
                path,
                Some(object_key.clone()),
                Some(cid.clone()),
                Some(*size),
                None,
            ),
            ManifestItem::Failure { path, code } if safe_code(code) => {
                (path, None, None, None, Some(code.clone()))
            }
            _ => return Err(invalid()),
        };
        if !valid_path(path) || !paths.insert(path) {
            return Err(invalid());
        }
        if let Some(existing) = &existing {
            let old = existing.get(path).ok_or_else(super::stale)?;
            if old.object_key != object_key
                || old.cid != cid
                || old.size != size
                || old.error_code != error_code
                || old.version_row_id.is_some()
            {
                return Err(super::stale());
            }
            continue;
        }
        inserts.push(zip_manifest_entry::ActiveModel {
            batch_id: Set(id.to_owned()),
            path: Set(path.clone()),
            object_key: Set(object_key),
            cid: Set(cid),
            size: Set(size),
            version_row_id: Set(None),
            error_code: Set(error_code),
            created_at: Set(now),
            execution_id: Set(batch.execution_id.clone()),
            v2_created_at: Set(batch.execution_id.as_ref().map(|_| now)),
        });
        if inserts.len() == 100 {
            zip_manifest_entry::Entity::insert_many(inserts.drain(..))
                .exec_without_returning(tx)
                .await?;
        }
    }
    if !inserts.is_empty() {
        zip_manifest_entry::Entity::insert_many(inserts)
            .exec_without_returning(tx)
            .await?;
    }
    if let Some(existing) = existing {
        return if existing.len() == paths.len() {
            Ok(())
        } else {
            Err(super::stale())
        };
    }
    let cids = items
        .iter()
        .filter_map(|item| match item {
            ManifestItem::Success { cid, .. } => Some(cid.as_str()),
            ManifestItem::Failure { .. } => None,
        })
        .collect::<Vec<_>>();
    crate::store::hot_unpin::reacquire(tx, &cids).await?;
    let attaching = !batch.root_attached;
    let mut batch: zip_batch::ActiveModel = batch.into();
    if attaching {
        batch.root_attached = Set(true);
        batch.created_at = Set(now);
    }
    batch.manifest_prepared = Set(true);
    batch.updated_at = Set(now);
    batch.update(tx).await.map_err(|error| {
        if attaching
            && matches!(
                error.sql_err(),
                Some(sea_orm::SqlErr::UniqueConstraintViolation(_))
            )
        {
            invalid()
        } else {
            error.into()
        }
    })?;
    Ok(())
}

pub(super) async fn entries<C: sea_orm::ConnectionTrait>(
    db: &C,
    id: &str,
) -> AppResult<Vec<zip_manifest_entry::Model>> {
    Ok(zip_manifest_entry::Entity::find()
        .filter(zip_manifest_entry::Column::BatchId.eq(id))
        .all(db)
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{self, zip};
    use sea_orm::{ConnectionTrait, Database};

    #[tokio::test]
    async fn legacy_mpu_delete_releases_existing_staging_and_rejects_late_staging() {
        use super::super::batch::{
            CompleteRequest, capture_complete_request, capture_prepared_archive,
        };

        let db = Database::connect("sqlite::memory:").await.unwrap();
        store::run_migrations(&db).await.unwrap();
        store::bucket::create(&db, "bucket", None).await.unwrap();
        db.execute_unprepared("INSERT INTO hot_unpin_buckets(bucket) VALUES ('bucket')")
            .await
            .unwrap();
        for (id, archive, entry, stage_first) in [
            ("early", "early-archive", "early-entry", true),
            ("late", "late-archive", "late-entry", false),
        ] {
            store::multipart::create_upload(
                &db,
                id,
                id,
                "bucket",
                "archive.zip",
                "none",
                None,
                None,
                None,
                None,
                &[],
                Some("out/"),
                true,
            )
            .await
            .unwrap();
            zip::admit(
                &db,
                &zip::BatchAdmission {
                    id: id.into(),
                    owner: "owner".into(),
                    source: "mpu".into(),
                    token: id.into(),
                    fingerprint: "fingerprint".into(),
                    bucket: "bucket".into(),
                    archive_key: "archive.zip".into(),
                    input_identity: id.into(),
                    captured_options: "{}".into(),
                },
            )
            .await
            .unwrap();
            let request = CompleteRequest {
                owner: "owner",
                bucket: "bucket",
                key: "archive.zip",
                upload_id: id,
                parts: &[s3s::dto::CompletedPart {
                    part_number: Some(1),
                    ..Default::default()
                }],
            };
            capture_complete_request(&db, &request).await.unwrap();
            let manifest = [ManifestItem::Success {
                path: "entry".into(),
                object_key: "out/entry".into(),
                cid: entry.into(),
                size: 1,
            }];
            if stage_first {
                capture_prepared_archive(&db, &request, archive)
                    .await
                    .unwrap();
                prepare_manifest(&db, id, &manifest).await.unwrap();
            }
            let tx = db.begin().await.unwrap();
            store::import::ownership::lock_bucket_for_ownership(&tx, "bucket")
                .await
                .unwrap();
            store::multipart::delete_upload(&tx, id).await.unwrap();
            tx.commit().await.unwrap();

            if stage_first {
                capture_prepared_archive(&db, &request, archive)
                    .await
                    .unwrap();
                assert_eq!(entries(&db, id).await.unwrap().len(), 1);
            } else {
                assert!(matches!(
                    capture_prepared_archive(&db, &request, archive).await,
                    Err(crate::error::AppError::NoSuchUpload(upload)) if upload == id
                ));
                assert!(matches!(
                    prepare_manifest(&db, id, &manifest).await,
                    Err(crate::error::AppError::NoSuchUpload(upload)) if upload == id
                ));
                assert!(entries(&db, id).await.unwrap().is_empty());
            }
        }
        let released: Vec<String> = db
            .query_all(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT cid FROM hot_unpin_candidates ORDER BY cid",
            ))
            .await
            .unwrap()
            .iter()
            .map(|row| row.try_get("", "cid").unwrap())
            .collect();
        assert_eq!(released, ["early-archive", "early-entry"]);
    }

    #[tokio::test]
    async fn pending_execution_can_share_a_legacy_token_but_cannot_take_its_root() {
        use sha2::{Digest, Sha256};
        let db = Database::connect("sqlite::memory:").await.unwrap();
        store::run_migrations(&db).await.unwrap();
        store::bucket::create(&db, "bucket", None).await.unwrap();
        let admission = zip::execution::Admission {
            id: "execution".into(),
            owner: "owner".into(),
            source: "direct".into(),
            token: "token".into(),
            request_fingerprint: hex::encode(Sha256::digest(b"contract")),
            request_contract: "contract".into(),
            bucket: "bucket".into(),
            source_key: "archive.zip".into(),
            captured_options: "{}".into(),
        };
        zip::execution::admit(&db, &admission).await.unwrap();
        assert!(zip::snapshot(&db, "execution").await.unwrap().is_none());
        let legacy = zip::BatchAdmission {
            id: "legacy".into(),
            owner: "owner".into(),
            source: "direct".into(),
            token: "token".into(),
            fingerprint: "legacy".into(),
            bucket: "bucket".into(),
            archive_key: "archive.zip".into(),
            input_identity: "legacy".into(),
            captured_options: "{}".into(),
        };
        zip::admit(&db, &legacy).await.unwrap();
        let claim = zip::execution::claim(&db, "execution", "worker", 60)
            .await
            .unwrap()
            .unwrap();
        zip::execution::bind_clean_input(&db, &claim, &"a".repeat(64), "archive", 1)
            .await
            .unwrap();
        let tx = db.begin().await.unwrap();
        store::import::ownership::lock_bucket_for_ownership(&tx, "bucket")
            .await
            .unwrap();
        let result =
            zip::execution::admit_manifest_in_transaction(&tx, &claim, &[], &Default::default())
                .await;
        assert!(matches!(
            result,
            Err(crate::error::AppError::InvalidZipParameter(_))
        ));
        tx.rollback().await.unwrap();
        assert_eq!(
            zip::execution::read(&db, "execution")
                .await
                .unwrap()
                .unwrap()
                .state,
            "pending"
        );
        assert_eq!(zip::admit(&db, &legacy).await.unwrap().id, "legacy");
    }

    #[tokio::test]
    async fn synthetic_path_binds_exact_version_without_rewriting_legacy_object_key() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        store::run_migrations(&db).await.unwrap();
        store::bucket::create(&db, "bucket", None).await.unwrap();
        zip::admit(
            &db,
            &zip::BatchAdmission {
                id: "batch".into(),
                owner: "owner".into(),
                source: "direct".into(),
                token: "token".into(),
                fingerprint: "fingerprint".into(),
                bucket: "bucket".into(),
                archive_key: "archive.zip".into(),
                input_identity: "input".into(),
                captured_options: "{}".into(),
            },
        )
        .await
        .unwrap();

        db.execute_unprepared(
            "INSERT INTO primary_pins(cid,state) VALUES ('cid','released');
            INSERT INTO hot_unpin_buckets VALUES ('bucket')",
        )
        .await
        .unwrap();
        // The durable path is a unique binding ID, not a rewritten S3 key.
        assert!(
            prepare_manifest(
                &db,
                "batch",
                &[ManifestItem::Success {
                    path: "a//b".into(),
                    object_key: "out/a//b".into(),
                    cid: "cid".into(),
                    size: 2,
                }],
            )
            .await
            .is_err()
        );
        prepare_manifest(
            &db,
            "batch",
            &[ManifestItem::Success {
                path: "invalid/3".into(),
                object_key: "out/a//b".into(),
                cid: "cid".into(),
                size: 2,
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            store::primary_pins::claim(&db, 1, 0).await.unwrap()[0].cid,
            "cid"
        );
        db.execute_unprepared("INSERT INTO objects (id,bucket,key,cid,size,etag) VALUES ('obj','bucket','out/a//b','cid',2,'cid')").await.unwrap();
        db.execute_unprepared("INSERT INTO object_versions (id,bucket,key,kind,object_id,sequence,is_latest,created_at,updated_at,lifecycle_age_started_at) VALUES ('version','bucket','out/a//b','object','obj',1,TRUE,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)").await.unwrap();
        let tx = db.begin().await.unwrap();
        let binding = zip::binding_for_published_object(&tx, "invalid/3", "obj")
            .await
            .unwrap();
        zip::publish(
            &tx,
            "batch",
            &[binding],
            false,
            r#"{"archive_cid":"archive"}"#,
            zip::RootOutcome::Failed {
                code: "invalid_manifest",
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let snapshot = zip::snapshot(&db, "batch").await.unwrap().unwrap();
        let due = db
            .query_one(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT bucket,cid FROM hot_unpin_candidates",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(due.try_get::<String>("", "bucket").unwrap(), "bucket");
        assert_eq!(due.try_get::<String>("", "cid").unwrap(), "archive");
        assert_eq!(snapshot.batch.root_status, "failed");
        assert_eq!(snapshot.entries[0].path, "invalid/3");
        assert_eq!(snapshot.entries[0].object_key.as_deref(), Some("out/a//b"));
        assert_eq!(
            snapshot.entries[0].version_row_id.as_deref(),
            Some("version")
        );
    }
}
