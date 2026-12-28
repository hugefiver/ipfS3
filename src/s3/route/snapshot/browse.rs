use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result};
use serde_json::json;

use crate::{pinning::provider::cids_equivalent, state::AppState, store::manifest::File};

fn changed(before: &File, after: &File, attributes_known: bool) -> bool {
    if before.size != after.size
        || (before.cid != after.cid && !cids_equivalent(&before.cid, &after.cid).unwrap_or(false))
    {
        return true;
    }
    // Legacy UnixFS roots have no captured attributes; tags can also be redacted.
    let tags_changed = before
        .tags
        .as_ref()
        .zip(after.tags.as_ref())
        .is_some_and(|(a, b)| a != b);
    tags_changed
        || (attributes_known
            && (before.content_type != after.content_type
                || before.metadata != after.metadata
                || before.http != after.http))
}

pub(super) async fn call(
    state: &Arc<AppState>,
    req: S3Request<Body>,
    bucket: &str,
    prefix: &str,
    op: &str,
    mut args: HashMap<String, String>,
) -> S3Result<S3Response<Body>> {
    if req.method != Method::GET {
        return Err(s3s::s3_error!(MethodNotAllowed));
    }
    let invalid = || s3s::s3_error!(InvalidArgument);
    let version = args.remove("versionId").ok_or_else(invalid)?;
    let start = args.remove("start-after").unwrap_or_default();
    let limit = args
        .remove("max-keys")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| invalid())?
        .unwrap_or(1000);
    let path = args.remove("path");
    let against = args.remove("against");
    if !args.is_empty() || !(1..=1000).contains(&limit) {
        return Err(invalid());
    }
    match (op, path, against) {
        ("browse", path, None) => {
            let mut directory = String::new();
            if let Some(path) = &path {
                let base = path.strip_suffix('/').unwrap_or(path);
                if base.contains(['\\', '\0'])
                    || base.split('/').any(|part| matches!(part, "" | "." | ".."))
                {
                    return Err(invalid());
                }
                directory = format!("{base}/");
            }
            let super::Snapshot { cid, mut files, .. } =
                super::load(state, &req, bucket, prefix, &version).await?;
            files.retain(|file| {
                file.path.starts_with(&directory) || path.as_ref() == Some(&file.path)
            });
            if files.is_empty() && path.is_some() {
                return Err(s3s::s3_error!(NoSuchKey));
            }
            files.retain(|file| file.path > start);
            files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
            let truncated = files.len() > limit;
            files.truncate(limit);
            let next = truncated.then(|| &files[limit - 1].path);
            super::json(
                &json!({"version":version,"cid":cid,"files":files,"is_truncated":truncated,"next_start_after":next}),
            )
        }
        ("diff", None, Some(against)) => {
            let super::Snapshot {
                cid,
                files: before,
                captured,
            } = super::load(state, &req, bucket, prefix, &version).await?;
            let (after, attributes_known) = if against == "current" {
                (super::current(state, &req, bucket, prefix).await?, captured)
            } else {
                let other = super::load(state, &req, bucket, prefix, &against).await?;
                (other.files, captured && other.captured)
            };
            let mut paths = BTreeMap::<&str, (Option<&File>, Option<&File>)>::new();
            for file in &before {
                paths.entry(&file.path).or_default().0 = Some(file);
            }
            for file in &after {
                paths.entry(&file.path).or_default().1 = Some(file);
            }
            let mut changes = paths.into_iter().filter(|(path, pair)| {
                *path > start.as_str()
                    && pair
                        .0
                        .zip(pair.1)
                        .is_none_or(|(a, b)| changed(a, b, attributes_known))
            });
            let (mut added, mut removed, mut modified) = (Vec::new(), Vec::new(), Vec::new());
            let mut last = None;
            for (path, pair) in changes.by_ref().take(limit) {
                match pair {
                    (None, _) => added.push(path),
                    (_, None) => removed.push(path),
                    _ => modified.push(path),
                }
                last = Some(path);
            }
            let truncated = changes.next().is_some();
            super::json(&json!({"version":version,"cid":cid,"against":against,
                "added":added,"removed":removed,"modified":modified,
                "is_truncated":truncated,"next_start_after":if truncated {last} else {None}}))
        }
        _ => Err(invalid()),
    }
}
