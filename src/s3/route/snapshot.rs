use std::{collections::HashMap, sync::Arc};

use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QuerySelect};

use crate::{
    access,
    error::AppError,
    iam::{Action, Context, Resource},
    kubo::{directory::MAX_FILES, unixfs},
    pinning::tags::ObjectTag,
    s3::{
        ops::{object::directory_cid, storage_class},
        query,
    },
    state::AppState,
    store::{
        directory_roots,
        entities::{object, object_tag},
        manifest::File,
    },
};

mod browse;
pub(crate) mod ipns;
mod manage;
mod restore;

use super::{json, json_bytes};

fn controls(req: &S3Request<Body>) -> S3Result<(String, String, HashMap<String, String>)> {
    let bucket = super::signed_bucket(req)?;
    if access::has_zip_controls(&req.headers, &req.uri) {
        return Err(s3_error!(InvalidArgument));
    }
    let mut args = HashMap::new();
    for (name, value) in query::authenticated_business_query_pairs(&req.uri)? {
        if args.insert(name, value).is_some() {
            return Err(s3_error!(InvalidArgument, "duplicate parameter"));
        }
    }
    let prefix = args
        .remove("prefix")
        .filter(|p| p.ends_with('/'))
        .ok_or_else(|| s3_error!(InvalidArgument, "directory prefix must end in /"))?;
    Ok((bucket, prefix, args))
}

pub(super) async fn call(
    state: &Arc<AppState>,
    site: Option<&ipns::Site>,
    req: S3Request<Body>,
) -> S3Result<S3Response<Body>> {
    let (bucket, prefix, mut args) = controls(&req)?;
    let op = args
        .remove("ipfs3-snapshot")
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let scope = access::scope(state, &req, Some(&bucket)).await?;
    directory_cid::authorize_retention(&scope, &prefix)?;
    match op.as_str() {
        "save" | "list" | "annotate" => manage::call(state, req, &bucket, &prefix, &op, args).await,
        "browse" | "diff" => browse::call(state, req, &bucket, &prefix, &op, args).await,
        "restore" => restore::call(state, req, &bucket, &prefix, args).await,
        "publish-ipns" => ipns::call(state, site, req, &bucket, &prefix, args).await,
        _ => Err(s3_error!(InvalidArgument, "unknown snapshot operation")),
    }
}

pub(super) struct Snapshot {
    pub(super) cid: String,
    files: Vec<File>,
    captured: bool,
}

pub(super) async fn load(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
    version: &str,
) -> S3Result<Snapshot> {
    read_version(state, req, bucket, prefix, version, false).await
}

async fn read_version(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
    version: &str,
    copy_tags: bool,
) -> S3Result<Snapshot> {
    if version != "latest" && (version.contains('/') || cid::Cid::try_from(version).is_err()) {
        return Err(s3_error!(InvalidArgument, "invalid snapshot version"));
    }
    let tx = storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, _) = access::existing_bucket_scope(state, &tx, req, bucket).await?;
    directory_cid::authorize_retention(&scope, prefix)?;
    let (cid, stored) = directory_roots::load(&tx, bucket, prefix, version).await?;
    tx.commit().await.map_err(AppError::from)?;
    let captured = stored.is_some();
    let mut files = match stored {
        Some(files) => files,
        None => unixfs::walk(&state.kubo, &cid, "", true, u64::MAX).await?,
    };
    for file in &mut files {
        file.normalize_http();
        if file.path.is_empty() {
            return Err(s3_error!(
                InvalidRequest,
                "snapshot root is not a directory"
            ));
        }
        if !scope.is_unrestricted() {
            let key = format!("{prefix}{}", file.path);
            let permitted = |action| {
                scope.allows(&Context {
                    action,
                    resource: Resource::Object(&key),
                    version: None,
                    request_tags: None,
                    existing_tags: file.tags.as_deref(),
                })
            };
            if !permitted(Action::GetObject) {
                return Err(s3_error!(AccessDenied));
            }
            // CopyObject inherits tags internally; only responses disclose tag values.
            if !copy_tags && !permitted(Action::GetObjectTagging) {
                file.tags = None;
            }
        }
        if let Some(tags) = &mut file.tags {
            tags.retain(|tag| !tag.key.starts_with("ipfs-s3:"));
        }
    }
    Ok(Snapshot {
        cid,
        files,
        captured,
    })
}

async fn current(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
) -> S3Result<Vec<File>> {
    Ok(read_files(state, req, bucket, prefix, false).await?.1)
}

async fn capture(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
) -> S3Result<(String, Vec<File>)> {
    read_files(state, req, bucket, prefix, true).await
}

async fn read_files(
    state: &AppState,
    req: &S3Request<Body>,
    bucket: &str,
    prefix: &str,
    retain_policy_tags: bool,
) -> S3Result<(String, Vec<File>)> {
    let tx = storage_class::begin_read_snapshot(state.store.db()).await?;
    let (scope, incarnation) =
        access::put_bucket_scope(state, &tx, access::subject(state, req)?, bucket).await?;
    let incarnation = incarnation.ok_or_else(|| s3_error!(NoSuchBucket))?;
    directory_cid::authorize_retention(&scope, prefix)?;
    let (rows, _) =
        directory_cid::current_files(&tx, bucket, prefix, &scope, MAX_FILES as u64).await?;
    let mut files = Vec::with_capacity(rows.len());
    let mut bytes = 0;
    for batch in rows.chunks(250) {
        let ids = || batch.iter().map(|row| row.id.as_str());
        let mut properties = object::Entity::find()
            .select_only()
            .columns([
                object::Column::Id,
                object::Column::ContentType,
                object::Column::Metadata,
            ])
            .filter(object::Column::Id.is_in(ids()))
            .into_tuple::<(String, Option<String>, Option<serde_json::Value>)>()
            .all(&tx)
            .await
            .map_err(AppError::from)?
            .into_iter()
            .map(|(id, content_type, metadata)| (id, (content_type, metadata)))
            .collect::<HashMap<_, _>>();
        let mut tags = HashMap::<String, Vec<ObjectTag>>::new();
        for tag in object_tag::Entity::find()
            .filter(object_tag::Column::ObjectId.is_in(ids()))
            .all(&tx)
            .await
            .map_err(AppError::from)?
        {
            tags.entry(tag.object_id)
                .or_default()
                .push(ObjectTag::new(tag.key, tag.value));
        }
        for row in batch {
            let (content_type, metadata) = properties
                .remove(&row.id)
                .ok_or_else(|| s3_error!(InternalError))?;
            let mut labels = tags.remove(&row.id).unwrap_or_default();
            let mut file = File::from_parts(
                row.key[prefix.len()..].into(),
                row.cid.clone(),
                row.size,
                content_type,
                metadata,
                None,
            );
            if retain_policy_tags
                || scope.allows(&Context {
                    action: Action::GetObjectTagging,
                    resource: Resource::Object(&row.key),
                    version: None,
                    request_tags: None,
                    existing_tags: Some(&labels),
                })
            {
                if !retain_policy_tags {
                    labels.retain(|tag| !tag.key.starts_with("ipfs-s3:"));
                }
                labels.sort_by(|a, b| a.key.cmp(&b.key));
                file.tags = Some(labels);
            }
            bytes += serde_json::to_vec(&file)
                .map_err(|_| s3_error!(InternalError))?
                .len();
            if bytes > crate::kubo::directory::MAX_MANIFEST_BYTES {
                return Err(s3_error!(EntityTooLarge));
            }
            files.push(file);
        }
    }
    tx.commit().await.map_err(AppError::from)?;
    Ok((incarnation, files))
}

pub(super) async fn export(state: &AppState, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
    if req.method != Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    let (bucket, prefix, mut args) = controls(&req)?;
    let version = args.remove("versionId");
    let after = args.remove("start-after").unwrap_or_default();
    let limit = args
        .remove("max-keys")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| s3_error!(InvalidArgument))?
        .unwrap_or(1000);
    if args.remove("ipfs3-export").as_deref() != Some("manifest")
        || !args.is_empty()
        || !(1..=1000).contains(&limit)
    {
        return Err(s3_error!(InvalidArgument));
    }
    let mut files = match version {
        Some(version) => load(state, &req, &bucket, &prefix, &version).await?.files,
        None => current(state, &req, &bucket, &prefix).await?,
    };
    // An empty relative path or a conflict across pages cannot be represented by sync.
    super::direct_zip::validate_export_paths(&files, &prefix)?;
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let files = &files[files.partition_point(|file| file.path <= after)..];
    let mut bytes = br#"{"files":["#.to_vec();
    let mut count = 0;
    for file in files.iter().take(limit) {
        let start = bytes.len();
        if count > 0 {
            bytes.push(b',');
        }
        serde_json::to_writer(&mut bytes, file).map_err(|_| s3_error!(InternalError))?;
        if bytes.len() + 2 > 1024 * 1024 {
            if count == 0 {
                return Err(s3_error!(EntityTooLarge));
            }
            bytes.truncate(start);
            break;
        }
        count += 1;
    }
    bytes.extend_from_slice(b"]}");
    let mut response = json_bytes(bytes);
    if count < files.len() {
        let cursor = percent_encoding::utf8_percent_encode(
            &files[count - 1].path,
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
        response.headers.insert(
            "x-ipfs3-next-start-after",
            cursor.parse().map_err(|_| s3_error!(InternalError))?,
        );
    }
    Ok(response)
}
