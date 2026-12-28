use std::collections::HashSet;

use http_body_util::BodyExt as _;
use s3s::{Body, s3_error};
use sea_orm::{ConnectionTrait, DatabaseTransaction, Statement};
use serde::{Deserialize, Serialize};

use super::super::storage_class::begin_read_snapshot;
use super::*;
use crate::store::pinning::publication;

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Operation {
    Copy,
    Move,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Preview,
    Apply,
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Conflict {
    #[default]
    Fail,
    Skip,
    Overwrite,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    operation: Operation,
    mode: Mode,
    #[serde(default)]
    conflict: Conflict,
    destination_bucket: String,
    items: Option<Vec<Item>>,
    prefix: Option<String>,
    destination_prefix: Option<String>,
    max_keys: Option<usize>,
    start_after: Option<String>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Item {
    key: String,
    destination_key: String,
}

#[derive(Default, Serialize)]
struct Outcome {
    #[serde(flatten)]
    item: Item,
    status: &'static str,
    source_version_id: Option<String>,
    destination_version_id: Option<String>,
    delete_marker_version_id: Option<String>,
    error: Option<String>,
}

fn invalid() -> s3s::S3Error {
    s3_error!(InvalidArgument, "invalid batch request")
}

async fn parse(body: &mut Body) -> S3Result<Request> {
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|_| s3_error!(IncompleteBody))?.into_data() {
            if bytes.len() + data.len() > 4 * 1024 * 1024 {
                return Err(s3_error!(EntityTooLarge));
            }
            bytes.extend_from_slice(&data);
        }
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}

impl Request {
    async fn page(
        &mut self,
        txn: &DatabaseTransaction,
        bucket: &str,
        scope: &Scope<'_>,
    ) -> S3Result<(Vec<Item>, Option<String>)> {
        let same_bucket = bucket == self.destination_bucket;
        let mut next = None;
        let items = match (self.items.take(), &self.prefix, &self.destination_prefix) {
            (Some(items), None, None)
                if (1..=1000).contains(&items.len())
                    && self.max_keys.is_none()
                    && self.start_after.is_none() =>
            {
                items
            }
            (None, Some(prefix), Some(destination)) => {
                let limit = self.max_keys.unwrap_or(1000);
                // Overlap can change the input of subsequent pages as well as this one.
                if !(1..=1000).contains(&limit)
                    || (same_bucket
                        && (prefix.starts_with(destination) || destination.starts_with(prefix)))
                {
                    return Err(invalid());
                }
                access::authorize_scope(scope, Action::ListObjectsV2, Resource::Prefix(prefix))?;
                let mut rows = crate::store::object::list(
                    txn,
                    bucket,
                    Some(prefix),
                    self.start_after.as_deref(),
                    limit as u64 + 1,
                )
                .await?;
                if rows.len() > limit {
                    rows.pop();
                    next = rows.last().map(|row| row.key.clone());
                }
                rows.into_iter()
                    .map(|row| Item {
                        destination_key: format!("{destination}{}", &row.key[prefix.len()..]),
                        key: row.key,
                    })
                    .collect()
            }
            _ => return Err(invalid()),
        };
        let mut destinations = HashSet::new();
        let mut sources = HashSet::new();
        for item in &items {
            if [&item.key, &item.destination_key]
                .iter()
                .any(|key| key.is_empty() || key.len() > 1024 || key.contains('\0'))
                || !destinations.insert(&item.destination_key)
                || (!sources.insert(&item.key) && self.operation == Operation::Move)
            {
                return Err(invalid());
            }
        }
        if same_bucket && !sources.is_disjoint(&destinations) {
            return Err(invalid());
        }
        Ok((items, next))
    }
}

struct Batch<'a> {
    state: &'a Arc<AppState>,
    principal: &'a str,
    headers: &'a http::HeaderMap,
    source: &'a str,
    source_scope: Scope<'a>,
    destination_scope: Scope<'a>,
    source_incarnation: String,
    destination_incarnation: String,
    request: Request,
}

impl Batch<'_> {
    async fn item_snapshot(&self) -> S3Result<DatabaseTransaction> {
        let txn = begin_read_snapshot(self.state.store.db()).await?;
        let row = txn
            .query_one(Statement::from_sql_and_values(
                txn.get_database_backend(),
                "SELECT 1 FROM buckets s CROSS JOIN buckets d
             WHERE s.name=$1 AND s.incarnation=$2 AND d.name=$3 AND d.incarnation=$4",
                [
                    self.source.into(),
                    self.source_incarnation.as_str().into(),
                    self.request.destination_bucket.as_str().into(),
                    self.destination_incarnation.as_str().into(),
                ],
            ))
            .await
            .map_err(AppError::from)?;
        if row.is_none() {
            return Err(s3_error!(NoSuchBucket));
        }
        Ok(txn)
    }

    async fn execute(&self, item: &Item, result: &mut Outcome) -> S3Result<&'static str> {
        let db = self.state.store.db();
        let destination = (
            self.request.destination_bucket.as_str(),
            item.destination_key.as_str(),
        );
        let preview = self.request.mode == Mode::Preview;
        let moving = self.request.operation == Operation::Move;
        let overwrite = self.request.conflict == Conflict::Overwrite;
        let conflict = if self.request.conflict == Conflict::Skip {
            "skipped"
        } else {
            "conflict"
        };
        access::authorize_scope(
            &self.destination_scope,
            Action::CopyObject,
            Resource::Object(destination.1),
        )?;
        let txn = self.item_snapshot().await?;
        let snapshot = select_snapshot(
            &txn,
            &self.source_scope,
            Action::GetObject,
            self.source,
            &item.key,
            None,
            true,
        )
        .await?;
        let occupied = if overwrite {
            false
        } else {
            match crate::store::object::get_latest(&txn, destination.0, destination.1).await {
                Ok(_) => true,
                Err(AppError::NoSuchKey(_)) => false,
                Err(error) => return Err(error.into()),
            }
        };
        txn.commit().await.map_err(AppError::from)?;
        let source = resolve_selected(self.state, snapshot, true, preview).await?;
        let delete = object_access_context(Action::DeleteObject, &item.key, None);
        let authorize_delete =
            |tags: &[ObjectTag]| check_object_policy(&self.source_scope, &delete, None, Some(tags));
        if moving {
            authorize_delete(&source.tags)?;
        }
        let mut plan = prepare_copy(
            self.state,
            source,
            destination,
            &self.destination_scope,
            self.principal,
            self.headers,
            None,
        )
        .await?;
        result.source_version_id = plan.source.public_version_id.clone();
        if occupied {
            return Ok(conflict);
        }
        if preview {
            return Ok("ready");
        }
        let content_type = plan.source.object.content_type.take();
        let metadata = plan.source.object.metadata.take();
        let (publication, receipt) = plan
            .transfer(self.state, destination, content_type, metadata)
            .await?;
        let published = publication::batch::publish(
            db,
            publication,
            receipt,
            decided_publish(self.state, &plan.decision),
            &self.destination_incarnation,
            overwrite,
        )
        .await;
        result.destination_version_id = match published {
            Ok(published) => published.version_id,
            Err(AppError::InvalidArgument(code))
                if code == crate::error::WRITE_PRECONDITION_FAILED =>
            {
                return Ok(conflict);
            }
            Err(error) => return Err(error.into()),
        };
        if !plan.policy.leases.is_empty() {
            self.state.pinning.notify_pin_work();
        }
        if !moving {
            return Ok("copied");
        }
        match publication::delete_selected_version(
            db,
            self.source,
            &item.key,
            VersionSelector::Current,
            Some(&plan.source.object.id),
            Some(authorize_delete),
            chrono::Utc::now(),
        )
        .await
        {
            Ok(deleted) => {
                result.delete_marker_version_id = deleted.version_id;
                Ok("moved")
            }
            Err(error) => {
                result.error = Some(s3s::S3Error::from(error).code().as_str().to_owned());
                Ok("copied_not_deleted")
            }
        }
    }
}

pub(crate) async fn call(
    state: &Arc<AppState>,
    mut req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    let bucket = crate::s3::route::signed_bucket(&req)?;
    if req.method != http::Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    let pairs = crate::s3::query::authenticated_business_query_pairs(&req.uri)?;
    if !matches!(pairs.as_slice(), [(key, value)] if key == "ipfs3-batch" && value.is_empty())
        || access::has_zip_controls(&req.headers, &req.uri)
    {
        return Err(invalid());
    }
    let principal = principal_id(state, &req)?;
    let mut request = parse(&mut req.input).await?;
    let txn = begin_read_snapshot(state.store.db()).await?;
    let (source_scope, source_incarnation) =
        access::put_bucket_scope(state, &txn, Some(&principal), &bucket).await?;
    let source_incarnation = source_incarnation.ok_or_else(|| s3_error!(NoSuchBucket))?;
    let (destination_scope, destination_incarnation) =
        access::put_bucket_scope(state, &txn, Some(&principal), &request.destination_bucket)
            .await?;
    let destination_incarnation = destination_incarnation.ok_or_else(|| s3_error!(NoSuchBucket))?;
    let (items, next) = request.page(&txn, &bucket, &source_scope).await?;
    txn.commit().await.map_err(AppError::from)?;
    let batch = Batch {
        state,
        principal: &principal,
        headers: &req.headers,
        source: &bucket,
        source_scope,
        destination_scope,
        source_incarnation,
        destination_incarnation,
        request,
    };
    let mut results = Vec::with_capacity(items.len());
    for item in items {
        let mut result = Outcome::default();
        result.status = match batch.execute(&item, &mut result).await {
            Ok(status) => status,
            Err(error) => {
                result.error = Some(error.code().as_str().to_owned());
                "error"
            }
        };
        result.item = item;
        results.push(result);
    }
    let body =
        serde_json::json!({"items":results,"is_truncated":next.is_some(),"next_start_after":next});
    let mut response = S3Response::new(Body::from(body.to_string()));
    response.headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    Ok(response)
}
