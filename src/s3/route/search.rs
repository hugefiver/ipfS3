use std::collections::HashMap;

use chrono::{DateTime, Utc};
use http::{HeaderValue, Method, Uri};
use s3s::{Body, S3Request, S3Response, S3Result};
use serde_json::json;

use crate::{
    access,
    error::AppError,
    iam::{Action, Context, Resource},
    pinning::{
        provider::canonical_cid,
        tags::{ObjectTag, validate_tag_set},
    },
    residency::StorageClass,
    s3::{
        ops::storage_class::{ObjectIdentity, begin_read_snapshot, classes_in_snapshot},
        query,
    },
    state::AppState,
    store::object::search,
};

struct Search {
    prefix: String,
    start_after: String,
    max_keys: usize,
    cid: Option<String>,
    name: String,
    suffix: String,
    min_size: i64,
    max_size: i64,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    content_type: Option<String>,
    storage_class: Option<StorageClass>,
    tag: Option<ObjectTag>,
}

impl Search {
    fn parse(uri: &Uri) -> S3Result<Self> {
        let invalid = || s3s::s3_error!(InvalidArgument, "invalid search controls");
        let mut args = HashMap::new();
        for (name, value) in query::authenticated_business_query_pairs(uri)? {
            if args.insert(name, value).is_some() {
                return Err(invalid());
            }
        }
        if args.remove("ipfs3-search").as_deref() != Some("") {
            return Err(invalid());
        }
        let tag = match (args.remove("tag-key"), args.remove("tag-value")) {
            (None, None) => None,
            (Some(key), Some(value)) => {
                let tag = ObjectTag::new(key, value);
                validate_tag_set(std::slice::from_ref(&tag)).map_err(|_| invalid())?;
                Some(tag)
            }
            _ => return Err(invalid()),
        };
        let size = |s: String| s.parse::<i64>().map_err(|_| invalid());
        let time = |s: String| {
            DateTime::parse_from_rfc3339(&s)
                .map(|dt| dt.to_utc())
                .map_err(|_| invalid())
        };
        let search = Self {
            prefix: args.remove("prefix").unwrap_or_default(),
            start_after: args.remove("start-after").unwrap_or_default(),
            max_keys: args
                .remove("max-keys")
                .map(|s| s.parse())
                .transpose()
                .map_err(|_| invalid())?
                .unwrap_or(1000),
            cid: args
                .remove("cid")
                .map(|s| canonical_cid(&s))
                .transpose()
                .map_err(|_| invalid())?,
            name: args.remove("name").unwrap_or_default(),
            suffix: args.remove("suffix").unwrap_or_default(),
            min_size: args.remove("min-size").map(size).transpose()?.unwrap_or(0),
            max_size: args
                .remove("max-size")
                .map(size)
                .transpose()?
                .unwrap_or(i64::MAX),
            from: args.remove("from").map(time).transpose()?,
            to: args.remove("to").map(time).transpose()?,
            content_type: args.remove("content-type"),
            storage_class: args
                .remove("storage-class")
                .map(|s| StorageClass::from_db_str(&s))
                .transpose()
                .map_err(|_| invalid())?,
            tag,
        };
        if !args.is_empty()
            || !(1..=1000).contains(&search.max_keys)
            || search.min_size < 0
            || search.min_size > search.max_size
            || search
                .from
                .zip(search.to)
                .is_some_and(|(from, to)| from > to)
        {
            return Err(invalid());
        }
        Ok(search)
    }

    fn matches(&self, row: &search::Row) -> bool {
        (self.min_size..=self.max_size).contains(&row.size)
            && row.key.ends_with(&self.suffix)
            && row.key.rsplit('/').next().unwrap().contains(&self.name)
            && self.from.is_none_or(|from| row.created_at >= from)
            && self.to.is_none_or(|to| row.created_at <= to)
            && self
                .content_type
                .as_ref()
                .is_none_or(|kind| row.content_type.as_ref() == Some(kind))
            && self
                .cid
                .as_ref()
                .is_none_or(|cid| canonical_cid(&row.cid).is_ok_and(|root| &root == cid))
    }
}

pub(super) async fn call(state: &AppState, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    let bucket = super::signed_bucket(&req)?;
    if req.method != Method::GET {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    if access::has_zip_controls(&req.headers, &req.uri) {
        return Err(s3s::s3_error!(InvalidArgument));
    }
    let mut search = Search::parse(&req.uri)?;
    let txn = begin_read_snapshot(state.store.db()).await?;
    let (scope, _) = access::existing_bucket_scope(state, &txn, &req, &bucket).await?;
    let prefix = Resource::Prefix(&search.prefix);
    access::authorize_scope(&scope, Action::ListObjectsV2, prefix)?;
    if search.tag.is_some() {
        access::authorize_scope(&scope, Action::SearchObjectTags, prefix)?;
    }
    let mut after = std::mem::take(&mut search.start_after);
    let mut objects = Vec::new();
    let is_truncated = 'scan: loop {
        let mut rows = search::batch(&txn, &bucket, &search.prefix, &after).await?;
        let full = rows.len() == search::BATCH_SIZE;
        if full {
            after.clone_from(&rows.last().unwrap().key);
        }
        rows.retain(|row| search.matches(row));
        if !rows.is_empty() && (search.tag.is_some() || !scope.is_unrestricted()) {
            let tags = search::tags(&txn, &rows).await?;
            rows.retain(|row| {
                let tags = tags.get(&row.id).map(Vec::as_slice).unwrap_or_default();
                let allows = |action| {
                    scope.allows(&Context {
                        action,
                        resource: Resource::Object(&row.key),
                        version: None,
                        request_tags: None,
                        existing_tags: Some(tags),
                    })
                };
                allows(Action::GetObject)
                    && search
                        .tag
                        .as_ref()
                        .is_none_or(|tag| tags.contains(tag) && allows(Action::GetObjectTagging))
            });
        }
        let identities = rows
            .iter()
            .map(|row| ObjectIdentity {
                id: &row.id,
                bucket: &bucket,
                key: &row.key,
                cid: &row.cid,
            })
            .collect::<Vec<_>>();
        let classes = classes_in_snapshot(&txn, &identities).await?;
        for row in rows {
            let class = classes[&row.id];
            if search
                .storage_class
                .is_some_and(|expected| expected != class)
            {
                continue;
            }
            if objects.len() == search.max_keys {
                break 'scan true;
            }
            objects.push(json!({"key":row.key,"cid":row.cid,"size":row.size,"content_type":row.content_type,"last_modified":row.created_at,"storage_class":class.as_db_str()}));
        }
        if !full {
            break false;
        }
    };
    txn.commit().await.map_err(AppError::from)?;
    let next = is_truncated.then(|| &objects.last().unwrap()["key"]);
    let body = json!({"objects":objects,"is_truncated":is_truncated,"next_start_after":next});
    let mut response = S3Response::new(Body::from(body.to_string()));
    response.headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(response)
}
