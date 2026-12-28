use super::*;
use crate::s3::ops::object::restore::{Conflict, Destination, Source, parse};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Preview,
    Apply,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Restore {
    mode: Mode,
    #[serde(default)]
    conflict: Conflict,
    path: Option<String>,
    destination_bucket: Option<String>,
    destination_key: Option<String>,
    destination_prefix: Option<String>,
}

pub(super) async fn call(
    state: &Arc<AppState>,
    mut req: S3Request<Body>,
    bucket: &str,
    prefix: &str,
    mut args: HashMap<String, String>,
) -> S3Result<S3Response<Body>> {
    if req.method != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    let version = args
        .remove("versionId")
        .filter(|_| args.is_empty())
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let request: Restore = parse(&mut req.input).await?;
    let target_prefix = if request.destination_key.is_some() {
        if request.path.is_none() || request.destination_prefix.is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        None
    } else {
        Some(request.destination_prefix.as_deref().unwrap_or(prefix))
    };
    let destination = Destination::new(
        state,
        &req,
        request.destination_bucket.as_deref().unwrap_or(bucket),
        target_prefix,
        request.destination_key.as_deref(),
    )
    .await?;
    let Snapshot { cid, mut files, .. } =
        read_version(state, &req, bucket, prefix, &version, true).await?;
    if let Some(path) = request.path {
        files.retain(|file| file.path == path);
        if files.is_empty() {
            return Err(s3_error!(NoSuchKey));
        }
    }
    let source = Source::Snapshot {
        preview: matches!(request.mode, Mode::Preview),
    };
    let items = destination
        .run(state, files, source, request.conflict)
        .await?;
    json(&serde_json::json!({"cid":cid, "destination_bucket":destination.bucket, "items":items}))
}
