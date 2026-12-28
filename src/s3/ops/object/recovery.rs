use std::{collections::HashMap, sync::Arc};

use chrono::Utc;
use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use sea_orm::DatabaseTransaction;

use crate::{
    access,
    error::AppError,
    iam::{Action, Resource, Scope},
    kubo::KuboClient,
    pinning::{provider::canonical_cid, tags::ObjectTag},
    residency::{
        VerificationState,
        recovery::{self, Target},
    },
    s3::{
        ops::{storage_class::begin_read_snapshot, tagging::status::file_references},
        query,
        route::json,
    },
    state::AppState,
    store::{
        object::search,
        object_version::{self, BucketVersioningState},
        residency::outcomes,
    },
};

pub(super) fn authorize(
    scope: &Scope<'_>,
    key: &str,
    version: Option<&str>,
    tags: &[ObjectTag],
    write: bool,
) -> S3Result<()> {
    let check = |scope: &Scope<'_>, action| {
        super::check_object_policy(
            scope,
            &super::object_access_context(action, key, version),
            None,
            Some(tags),
        )
    };
    check(scope, Action::GetObject)?;
    check(scope, Action::GetPinningStatus)?;
    if write {
        check(&scope.clone().without_public_grants(), Action::PutObject)?;
    }
    Ok(())
}

async fn find_key(
    tx: &DatabaseTransaction,
    scope: &Scope<'_>,
    bucket: &str,
    prefix: &str,
    cid: &str,
) -> S3Result<String> {
    access::authorize_scope(scope, Action::ListObjectsV2, Resource::Prefix(prefix))?;
    let cid = canonical_cid(cid).map_err(|_| s3_error!(InvalidArgument))?;
    let mut after = String::new();
    loop {
        let mut rows = search::batch(tx, bucket, prefix, &after).await?;
        let full = rows.len() == search::BATCH_SIZE;
        if full {
            after.clone_from(&rows.last().unwrap().key);
        }
        rows.retain(|row| canonical_cid(&row.cid).is_ok_and(|root| root == cid));
        if !rows.is_empty() && !scope.is_unrestricted() {
            let tags = search::tags(tx, &rows).await?;
            rows.retain(|row| {
                let tags = tags.get(&row.id).map(Vec::as_slice).unwrap_or_default();
                authorize(scope, &row.key, None, tags, false).is_ok()
            });
        }
        if let Some(row) = rows.into_iter().next() {
            return Ok(row.key);
        }
        if !full {
            return Err(s3_error!(NoSuchKey));
        }
    }
}

async fn availability(client: Option<&KuboClient>, cid: &str) -> &'static str {
    let Some(client) = client else {
        return "unconfigured";
    };
    let Ok(cid) = canonical_cid(cid) else {
        return "unavailable";
    };
    match client.local_reuse_file_size(&cid).await {
        Ok(Some(_)) => "complete",
        Ok(None) => "incomplete",
        Err(_) => "unavailable",
    }
}

pub(crate) async fn call(
    state: &Arc<AppState>,
    req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    if req.credentials.is_none() || req.region.is_none() || req.service.as_deref() != Some("s3") {
        return Err(s3_error!(AccessDenied));
    }
    let invalid = || s3_error!(InvalidArgument);
    if access::has_zip_controls(&req.headers, &req.uri) {
        return Err(invalid());
    }
    let path = req.uri.path().strip_prefix('/').ok_or_else(invalid)?;
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let decode = |s: &str| {
        percent_encoding::percent_decode_str(s)
            .decode_utf8()
            .map(|s| s.into_owned())
            .map_err(|_| invalid())
    };
    let bucket = decode(bucket)?;
    if bucket.is_empty() || bucket.contains('/') {
        return Err(invalid());
    }
    let mut args = HashMap::new();
    for (name, value) in query::authenticated_business_query_pairs(&req.uri)? {
        if args.insert(name, value).is_some() {
            return Err(invalid());
        }
    }
    let action = match (&req.method, args.remove("ipfs3-recovery").as_deref()) {
        (&Method::GET, Some("")) => None,
        (&Method::POST, Some("repair")) if !key.is_empty() => Some(recovery::Action::Repair),
        (&Method::POST, Some("promote")) if !key.is_empty() => Some(recovery::Action::Promote),
        (&Method::GET | &Method::POST, _) => return Err(invalid()),
        _ => return Err(s3_error!(MethodNotAllowed)),
    };
    let db = state.store.db();
    let tx = begin_read_snapshot(db).await?;
    let (scope, _) = access::existing_bucket_scope(state, &tx, &req, &bucket).await?;
    let by_cid = key.is_empty();
    let (key, version) = if by_cid {
        let cid = args.remove("cid").ok_or_else(invalid)?;
        let prefix = args.remove("prefix").unwrap_or_default();
        if !args.is_empty() {
            return Err(invalid());
        }
        (find_key(&tx, &scope, &bucket, &prefix, &cid).await?, None)
    } else {
        let version = args.remove("versionId");
        if !args.is_empty() {
            return Err(invalid());
        }
        (decode(key)?, version)
    };
    let selector = super::object_version_selector(version.as_deref())?;
    let snapshot = object_version::read_snapshot_projected(
        &tx,
        &bucket,
        &key,
        &selector,
        !by_cid && !scope.is_unrestricted(),
    )
    .await;
    // CID discovery already checked the matching row in this read snapshot.
    if !by_cid {
        let tags = snapshot
            .as_ref()
            .map(|s| s.tags.as_slice())
            .unwrap_or_default();
        authorize(&scope, &key, version.as_deref(), tags, action.is_some())?;
    }
    let snapshot = snapshot?;
    let current = version.is_none();
    let Some(residency) = snapshot.residency else {
        return Err(AppError::DeleteMarker {
            version_id: snapshot.version.public_version_id,
            created_at: snapshot.version.created_at,
            current,
        }
        .into());
    };
    if let Some(action) = action {
        tx.commit().await.map_err(AppError::from)?;
        let target = Target {
            bucket,
            key,
            current,
            residency,
        };
        return json(&recovery::execute(state, &target, action).await?);
    }
    let references = file_references(&tx, &residency.identity.object_id, Utc::now()).await?;
    tx.commit().await.map_err(AppError::from)?;
    let last = outcomes::last(db, &residency.identity.version_row_id).await?;
    let cid = &residency.identity.cid;
    let (hot, cold) = tokio::join!(
        availability(Some(&state.kubo), cid),
        availability(state.cold_kubo.as_ref(), cid)
    );
    let version_id = (snapshot.versioning_state != BucketVersioningState::Unversioned)
        .then_some(snapshot.version.public_version_id);
    let verification = match residency.physical.verification_state {
        VerificationState::Verified => "verified",
        VerificationState::Pending => "pending",
        VerificationState::Failed => "failed",
    };
    json(&serde_json::json!({
        "key": key, "version_id": version_id, "cid": cid,
        "storage_class": residency.storage_class.as_db_str(), "primary": residency.primary.tier.as_db_str(),
        "verification": verification, "verified_at": residency.physical.verified_at,
        "hot": hot, "cold": cold, "references": references, "last_recovery": last,
    }))
}
