use std::collections::HashMap;

use s3s::S3Result;
use sea_orm::{
    AccessMode, ColumnTrait, Condition, ConnectionTrait, DatabaseBackend, DatabaseConnection,
    DatabaseTransaction, EntityTrait, IsolationLevel, QueryFilter, TransactionTrait,
};

use crate::{
    error::{AppError, AppResult},
    residency::{KuboTier, StorageClass as ResidencyStorageClass, VerificationState},
    store::entities::{object, object_version, physical_residency, version_residency},
};

// At most two binds per object, including both directions of the residency lookup.
const LOOKUP_CHUNK_SIZE: usize = 1000;

#[derive(sea_orm::DerivePartialModel)]
#[sea_orm(entity = "object_version::Entity", from_query_result)]
struct VersionOwner {
    id: String,
    object_id: Option<String>,
    bucket: String,
    key: String,
    kind: String,
    storage_tier: String,
}

#[derive(sea_orm::DerivePartialModel)]
#[sea_orm(entity = "version_residency::Entity", from_query_result)]
struct Residency {
    version_row_id: String,
    object_id: String,
    primary_tier: String,
    storage_class: String,
    cid: String,
    revision: i64,
}

#[derive(sea_orm::DerivePartialModel)]
#[sea_orm(entity = "physical_residency::Entity", from_query_result)]
struct Physical {
    tier: String,
    cid: String,
    node_identity: Option<String>,
    verification_state: String,
    verification_receipt: Option<String>,
    verified_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ObjectIdentity<'a> {
    pub id: &'a str,
    pub bucket: &'a str,
    pub key: &'a str,
    pub cid: &'a str,
}

pub(crate) fn require_standard_write_headers(headers: &http::HeaderMap) -> S3Result<()> {
    for value in headers.get_all("x-amz-storage-class") {
        let value = value.to_str().map_err(|_| {
            s3s::s3_error!(
                InvalidRequest,
                "direct writes only support STANDARD storage class"
            )
        })?;
        require_standard_write(Some(&s3s::dto::StorageClass::from(value.to_owned())))?;
    }
    Ok(())
}

pub(super) fn require_standard_write(
    storage_class: Option<&s3s::dto::StorageClass>,
) -> S3Result<()> {
    if storage_class.is_some_and(|storage_class| storage_class.as_str() != "STANDARD") {
        return Err(s3s::s3_error!(
            InvalidRequest,
            "direct writes only support STANDARD storage class"
        ));
    }
    Ok(())
}

pub(super) async fn classes_for_objects(
    db: &DatabaseConnection,
    objects: &[&object::Model],
) -> AppResult<HashMap<String, ResidencyStorageClass>> {
    if objects.is_empty() {
        return Ok(HashMap::new());
    }
    let identities = objects
        .iter()
        .map(|object| ObjectIdentity {
            id: &object.id,
            bucket: &object.bucket,
            key: &object.key,
            cid: &object.cid,
        })
        .collect::<Vec<_>>();
    let txn = begin_read_snapshot(db).await?;
    let classes = classes_in_snapshot(&txn, &identities).await?;
    txn.commit().await?;
    Ok(classes)
}

/// Listing rows and all batched owner/residency/physical reads share this
/// snapshot. SQLite BEGIN retains its first read; PostgreSQL needs explicit
/// REPEATABLE READ instead of its default READ COMMITTED.
pub(crate) async fn begin_read_snapshot(db: &DatabaseConnection) -> AppResult<DatabaseTransaction> {
    Ok(if db.get_database_backend() == DatabaseBackend::Sqlite {
        db.begin().await?
    } else {
        db.begin_with_config(
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
        .await?
    })
}

/// The caller owns the read snapshot, including the selected listing rows.
pub(crate) async fn classes_in_snapshot<C: ConnectionTrait>(
    db: &C,
    objects: &[ObjectIdentity<'_>],
) -> AppResult<HashMap<String, ResidencyStorageClass>> {
    let mut selected = HashMap::with_capacity(objects.len());
    for &object in objects {
        if let Some(existing) = selected.insert(object.id.to_owned(), object)
            && existing != object
        {
            return Err(corrupt("conflicting selected immutable objects"));
        }
    }
    let mut object_ids = selected.keys().cloned().collect::<Vec<_>>();
    object_ids.sort();

    let mut versions_by_object = HashMap::with_capacity(object_ids.len());
    let mut residencies_by_object = HashMap::with_capacity(object_ids.len());
    for chunk in object_ids.chunks(LOOKUP_CHUNK_SIZE) {
        let rows = object_version::Entity::find()
            .filter(object_version::Column::ObjectId.is_in(chunk.to_vec()))
            .into_partial_model::<VersionOwner>()
            .all(db)
            .await?;
        for version in rows {
            let object_id = version
                .object_id
                .ok_or_else(|| corrupt("content version has no immutable object"))?;
            let object = selected
                .get(&object_id)
                .ok_or_else(|| corrupt("version owner is not a selected immutable object"))?;
            if version.kind != "object"
                || version.bucket != object.bucket
                || version.key != object.key
            {
                return Err(corrupt(
                    "version owner does not match immutable object metadata",
                ));
            }
            if versions_by_object
                .insert(object_id, (version.id, version.storage_tier))
                .is_some()
            {
                return Err(corrupt("immutable object has multiple content versions"));
            }
        }

        // Match either side to expose broken ownership even when the other ID
        // points outside the page. A valid pair belongs to exactly one chunk.
        let version_ids = chunk.iter().filter_map(|id| {
            versions_by_object
                .get(id)
                .map(|(version, _)| version.clone())
        });
        let rows = version_residency::Entity::find()
            .filter(
                Condition::any()
                    .add(version_residency::Column::ObjectId.is_in(chunk.to_vec()))
                    .add(version_residency::Column::VersionRowId.is_in(version_ids)),
            )
            .into_partial_model::<Residency>()
            .all(db)
            .await?;
        for residency in rows {
            let Some((version_id, tier)) = versions_by_object.get(&residency.object_id) else {
                return Err(corrupt("residency owner version is missing"));
            };
            if &residency.version_row_id != version_id
                || &residency.primary_tier != tier
                || residency.cid != selected[&residency.object_id].cid
            {
                return Err(corrupt("residency owner is not the exact content version"));
            }
            if residencies_by_object
                .insert(residency.object_id.clone(), residency)
                .is_some()
            {
                return Err(corrupt("immutable object has multiple residencies"));
            }
        }
    }

    let mut physical_by_location = HashMap::with_capacity(residencies_by_object.len());
    let mut residency_cids = residencies_by_object
        .values()
        .map(|residency| residency.cid.clone())
        .collect::<Vec<_>>();
    residency_cids.sort();
    residency_cids.dedup();
    for chunk in residency_cids.chunks(LOOKUP_CHUNK_SIZE) {
        let rows = physical_residency::Entity::find()
            .filter(physical_residency::Column::Cid.is_in(chunk.to_vec()))
            .into_partial_model::<Physical>()
            .all(db)
            .await?;
        for physical in rows {
            let location = (physical.tier.clone(), physical.cid.clone());
            if physical_by_location
                .insert(location, (physical, false))
                .is_some()
            {
                return Err(corrupt("duplicate physical residency"));
            }
        }
    }

    let mut classes = HashMap::with_capacity(selected.len());
    for object_id in object_ids {
        let Some((_, storage_tier)) = versions_by_object.get(&object_id) else {
            // Pre-residency object rows have no version index at all.
            classes.insert(object_id, ResidencyStorageClass::Standard);
            continue;
        };
        let Some(residency) = residencies_by_object.get(&object_id) else {
            if storage_tier != "hot" {
                return Err(corrupt("cold version has no published residency"));
            }
            classes.insert(object_id, ResidencyStorageClass::Standard);
            continue;
        };

        let tier = KuboTier::from_db_str(&residency.primary_tier)?;
        let storage_class = ResidencyStorageClass::from_db_str(&residency.storage_class)?;
        if residency.revision <= 0
            || !matches!(
                (tier, storage_class),
                (KuboTier::Hot, ResidencyStorageClass::Standard)
                    | (KuboTier::Cold, ResidencyStorageClass::StandardIa)
            )
        {
            return Err(corrupt("invalid primary residency"));
        }
        let (physical, validated) = physical_by_location
            .get_mut(&(residency.primary_tier.clone(), residency.cid.clone()))
            .ok_or_else(|| corrupt("primary physical residency is missing"))?;
        if !*validated {
            validate_physical(physical, tier)?;
            *validated = true;
        }
        classes.insert(object_id, storage_class);
    }
    Ok(classes)
}

fn validate_physical(physical: &Physical, tier: KuboTier) -> AppResult<()> {
    if KuboTier::from_db_str(&physical.tier)? != tier {
        return Err(corrupt("physical residency tier mismatch"));
    }
    let verification = VerificationState::from_db_str(&physical.verification_state)?;
    let valid_shape = match verification {
        VerificationState::Verified => {
            physical
                .node_identity
                .as_deref()
                .is_some_and(|value| !value.is_empty())
                && physical
                    .verification_receipt
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                && physical.verified_at.is_some()
        }
        VerificationState::Pending | VerificationState::Failed => {
            physical.node_identity.is_none()
                && physical.verification_receipt.is_none()
                && physical.verified_at.is_none()
        }
    };
    if !valid_shape {
        return Err(corrupt("invalid physical verification shape"));
    }
    if tier == KuboTier::Cold && verification != VerificationState::Verified {
        return Err(corrupt("cold physical residency is not verified"));
    }
    if tier == KuboTier::Cold {
        crate::residency::router::validate_cold_receipt(
            &physical.cid,
            physical.node_identity.as_deref(),
            physical.verification_receipt.as_deref(),
        )?;
    }
    Ok(())
}

fn corrupt(message: &str) -> AppError {
    AppError::Internal(format!("invalid residency state: {message}"))
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, EntityTrait};

    use super::*;
    use crate::{error::AppError, store};

    async fn setup() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        store::run_migrations(&db).await.unwrap();
        db.execute_unprepared("INSERT INTO buckets (name) VALUES ('bucket')")
            .await
            .unwrap();
        db
    }

    async fn insert_object(
        db: &DatabaseConnection,
        id: &str,
        key: &str,
        cid: &str,
        indexed: bool,
    ) -> object::Model {
        db.execute_unprepared(&format!(
            "INSERT INTO objects (id, bucket, key, cid, size, etag) \
             VALUES ('{id}', 'bucket', '{key}', '{cid}', 1, '{cid}')"
        ))
        .await
        .unwrap();
        if indexed {
            db.execute_unprepared(&format!(
                "INSERT INTO object_versions \
                 (id, bucket, key, kind, object_id, sequence, is_latest, \
                  lifecycle_age_started_at, created_at, updated_at) \
                 VALUES ('version-{id}', 'bucket', '{key}', 'object', '{id}', 1, TRUE, \
                         CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
            ))
            .await
            .unwrap();
        }
        object::Entity::find_by_id(id)
            .one(db)
            .await
            .unwrap()
            .unwrap()
    }

    async fn insert_residency(
        db: &DatabaseConnection,
        object_id: &str,
        tier: &str,
        class: &str,
        cid: &str,
        verification_state: &str,
    ) {
        let receipt_json = serde_json::to_string(&crate::kubo::LocalResidencyVerificationReceipt {
            cid: cid.to_owned(),
            node_identity: "node".to_owned(),
        })
        .unwrap();
        db.execute_unprepared(&format!(
            "UPDATE object_versions SET storage_tier='{tier}' WHERE id='version-{object_id}'"
        ))
        .await
        .unwrap();
        let encoded_receipt = format!("'{receipt_json}'");
        let (node_identity, receipt, verified_at) = if verification_state == "verified" {
            ("'node'", encoded_receipt.as_str(), "CURRENT_TIMESTAMP")
        } else {
            ("NULL", "NULL", "NULL")
        };
        db.execute_unprepared(&format!(
            "INSERT INTO physical_residencies \
             (tier, cid, node_identity, verification_state, verification_receipt, verified_at, \
              created_at, updated_at) \
             VALUES ('{tier}', '{cid}', {}, '{verification_state}', {}, {}, \
                     CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
            node_identity, receipt, verified_at,
        ))
        .await
        .unwrap();
        db.execute_unprepared(&format!(
            "INSERT INTO version_residencies \
             (version_row_id, object_id, primary_tier, storage_class, cid, revision, \
              created_at, updated_at) \
             VALUES ('version-{object_id}', '{object_id}', '{tier}', '{class}', '{cid}', 1, \
                     CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        ))
        .await
        .unwrap();
    }

    fn assert_internal<T>(result: Result<T, AppError>) {
        assert!(matches!(result, Err(AppError::Internal(_))));
    }

    #[test]
    fn direct_writes_accept_only_standard_or_unspecified() {
        assert!(require_standard_write(None).is_ok());
        let standard = s3s::dto::StorageClass::from_static("STANDARD");
        assert!(require_standard_write(Some(&standard)).is_ok());

        let standard_ia = s3s::dto::StorageClass::from_static("STANDARD_IA");
        let error = require_standard_write(Some(&standard_ia)).unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidRequest");
        assert_eq!(
            error.message(),
            Some("direct writes only support STANDARD storage class")
        );
    }

    #[tokio::test]
    async fn legacy_objects_default_to_standard_only_when_residency_is_absent() {
        let db = setup().await;
        let object_only = insert_object(&db, "object-only", "old", "cid-old", false).await;
        let indexed = insert_object(&db, "indexed", "indexed", "cid-indexed", true).await;

        let classes = classes_for_objects(&db, &[&object_only, &indexed])
            .await
            .unwrap();
        assert_eq!(classes["object-only"], ResidencyStorageClass::Standard);
        assert_eq!(classes["indexed"], ResidencyStorageClass::Standard);
    }

    #[tokio::test]
    async fn same_cid_can_have_different_classes_by_immutable_object_id() {
        let db = setup().await;
        let cid = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
        let hot = insert_object(&db, "a-hot-object", "hot", cid, true).await;
        let cold = insert_object(&db, "cold-object", "cold", cid, true).await;
        let mut shared = insert_object(&db, "cold-shared", "shared", cid, true).await;
        insert_residency(&db, "a-hot-object", "hot", "STANDARD", cid, "verified").await;
        insert_residency(&db, "cold-object", "cold", "STANDARD_IA", cid, "verified").await;
        db.execute_unprepared(&format!(
            "INSERT INTO version_residencies \
             (version_row_id, object_id, primary_tier, storage_class, cid, revision, \
              created_at, updated_at) \
             VALUES ('version-cold-shared', 'cold-shared', 'cold', 'STANDARD_IA', '{cid}', 1, \
                     CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        ))
        .await
        .unwrap();

        db.execute_unprepared(
            "UPDATE object_versions SET storage_tier='cold' WHERE id='version-cold-shared'",
        )
        .await
        .unwrap();
        let classes = classes_for_objects(&db, &[&hot, &cold, &shared])
            .await
            .unwrap();
        assert_eq!(classes["a-hot-object"], ResidencyStorageClass::Standard);
        assert_eq!(classes["cold-object"], ResidencyStorageClass::StandardIa);
        assert_eq!(classes["cold-shared"], ResidencyStorageClass::StandardIa);

        shared.cid = "different-cid".to_owned();
        assert_internal(classes_for_objects(&db, &[&hot, &cold, &shared]).await);

        db.execute_unprepared(&format!(
            "UPDATE physical_residencies SET node_identity = 'replacement-node' \
             WHERE tier = 'cold' AND cid = '{cid}'"
        ))
        .await
        .unwrap();
        assert!(matches!(
            classes_for_objects(&db, &[&hot, &cold]).await,
            Err(AppError::Tier(
                crate::error::TierError::NodeIdentityMismatch
            ))
        ));
    }

    #[tokio::test]
    async fn corrupt_owner_class_tier_and_physical_state_never_default_to_standard() {
        let db = setup().await;
        let owner = insert_object(&db, "bad-owner", "owner", "cid-owner", true).await;
        insert_residency(&db, "bad-owner", "hot", "STANDARD", "cid-owner", "verified").await;
        db.execute_unprepared("PRAGMA foreign_keys = OFF")
            .await
            .unwrap();
        db.execute_unprepared(
            "UPDATE object_versions SET key = 'other' WHERE id = 'version-bad-owner'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&owner]).await);

        let other = insert_object(&db, "other-object", "other-key", "cid-owner", true).await;
        db.execute_unprepared(
            "UPDATE object_versions SET key = 'owner' WHERE id = 'version-bad-owner';
             UPDATE version_residencies SET object_id = 'other-object' WHERE object_id = 'bad-owner'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&owner]).await);
        assert_internal(classes_for_objects(&db, &[&other]).await);

        let db = setup().await;
        let class = insert_object(&db, "bad-class", "class", "cid-class", true).await;
        insert_residency(&db, "bad-class", "hot", "STANDARD", "cid-class", "verified").await;
        db.execute_unprepared("PRAGMA ignore_check_constraints = ON")
            .await
            .unwrap();
        db.execute_unprepared(
            "UPDATE version_residencies SET storage_class = 'STANDARD_IA' \
             WHERE object_id = 'bad-class'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&class]).await);

        let db = setup().await;
        let tier = insert_object(&db, "bad-tier", "tier", "cid-tier", true).await;
        insert_residency(&db, "bad-tier", "hot", "STANDARD", "cid-tier", "verified").await;
        db.execute_unprepared("PRAGMA foreign_keys = OFF")
            .await
            .unwrap();
        db.execute_unprepared("PRAGMA ignore_check_constraints = ON")
            .await
            .unwrap();
        db.execute_unprepared(
            "UPDATE version_residencies SET primary_tier = 'archive' \
             WHERE object_id = 'bad-tier'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&tier]).await);

        let db = setup().await;
        let missing = insert_object(&db, "missing-physical", "missing", "cid-missing", true).await;
        insert_residency(
            &db,
            "missing-physical",
            "hot",
            "STANDARD",
            "cid-missing",
            "verified",
        )
        .await;
        db.execute_unprepared("PRAGMA foreign_keys = OFF")
            .await
            .unwrap();
        db.execute_unprepared(
            "DELETE FROM physical_residencies WHERE tier = 'hot' AND cid = 'cid-missing'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&missing]).await);

        let db = setup().await;
        let physical = insert_object(&db, "bad-physical", "physical", "cid-physical", true).await;
        insert_residency(
            &db,
            "bad-physical",
            "hot",
            "STANDARD",
            "cid-physical",
            "verified",
        )
        .await;
        db.execute_unprepared("PRAGMA ignore_check_constraints = ON")
            .await
            .unwrap();
        db.execute_unprepared(
            "UPDATE physical_residencies SET verification_state = 'unknown' \
             WHERE tier = 'hot' AND cid = 'cid-physical'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&physical]).await);
    }

    #[tokio::test]
    async fn cold_residency_must_be_verified_with_a_receipt() {
        let db = setup().await;
        let pending = insert_object(&db, "cold-pending", "pending", "cid-pending", true).await;
        insert_residency(
            &db,
            "cold-pending",
            "cold",
            "STANDARD_IA",
            "cid-pending",
            "pending",
        )
        .await;
        assert_internal(classes_for_objects(&db, &[&pending]).await);

        let db = setup().await;
        let no_receipt =
            insert_object(&db, "cold-no-receipt", "no-receipt", "cid-no-receipt", true).await;
        insert_residency(
            &db,
            "cold-no-receipt",
            "cold",
            "STANDARD_IA",
            "cid-no-receipt",
            "verified",
        )
        .await;
        db.execute_unprepared("PRAGMA ignore_check_constraints = ON")
            .await
            .unwrap();
        db.execute_unprepared(
            "UPDATE physical_residencies SET verification_receipt = NULL \
             WHERE tier = 'cold' AND cid = 'cid-no-receipt'",
        )
        .await
        .unwrap();
        assert_internal(classes_for_objects(&db, &[&no_receipt]).await);
    }

    #[tokio::test]
    async fn lookup_batches_full_pages_and_reads_each_residency_once() {
        let db = setup().await;
        for index in 0..1001 {
            insert_object(
                &db,
                &format!("object-{index:04}"),
                &format!("key-{index:04}"),
                &format!("cid-{index}"),
                true,
            )
            .await;
        }
        insert_residency(&db, "object-0000", "hot", "STANDARD", "cid-0", "pending").await;
        insert_residency(&db, "object-1000", "hot", "STANDARD", "cid-1000", "pending").await;
        let txn = begin_read_snapshot(&db).await.unwrap();
        let objects = store::object::list(&txn, "bucket", None, None, 1001)
            .await
            .unwrap();
        let identities = objects
            .iter()
            .map(|object| ObjectIdentity {
                id: &object.id,
                bucket: &object.bucket,
                key: &object.key,
                cid: &object.cid,
            })
            .collect::<Vec<_>>();
        let meter = store::object::query_meter::QueryMeter::new(&txn);
        let classes = classes_in_snapshot(&meter, &identities).await.unwrap();
        assert_eq!(classes.len(), 1001);
        assert!(
            meter.counts().0 <= 5,
            "owner/residency reads must stay batched"
        );
        assert_eq!(meter.counts().1, 1001 + 2 + 2);
        assert!(!meter.fields().contains("created_at"));
        assert!(!meter.fields().contains("is_latest"));
        assert!(
            classes
                .values()
                .all(|class| *class == ResidencyStorageClass::Standard)
        );
        txn.commit().await.unwrap();
    }

    #[tokio::test]
    async fn multiple_version_rows_for_one_object_are_corruption() {
        let db = setup().await;
        let object = insert_object(&db, "duplicate-owner", "duplicate", "cid", true).await;
        db.execute_unprepared(
            "INSERT INTO object_versions \
             (id, bucket, key, version_id, kind, object_id, sequence, is_latest, \
              lifecycle_age_started_at, created_at, updated_at) \
             VALUES ('version-duplicate-owner-2', 'bucket', 'duplicate', 'v2', 'object', \
                     'duplicate-owner', 2, FALSE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, \
                     CURRENT_TIMESTAMP)",
        )
        .await
        .unwrap();

        assert_internal(classes_for_objects(&db, &[&object]).await);
    }
}
