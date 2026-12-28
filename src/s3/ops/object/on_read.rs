use std::sync::Arc;

use bytes::Bytes;
use futures_util::Stream;
use s3s::{S3Request, S3Result, dto::GetObjectInput};

use crate::{
    error::{AppError, AppResult},
    kubo::{KuboClient, cat::stream_cat},
    residency::{
        KuboTier, ResolvedVersionResidency,
        recovery::{self, RepairResult, Target},
    },
    state::AppState,
};

pub(super) struct Mode {
    pub(super) repair: bool,
    promote: bool,
}

pub(super) fn mode(req: &S3Request<GetObjectInput>) -> S3Result<Option<Mode>> {
    let Some(query) = req.uri.query() else {
        return Ok(None);
    };
    let mut values =
        url::form_urlencoded::parse(query.as_bytes()).filter(|(key, _)| key == "ipfs3-on-read");
    let Some((_, value)) = values.next() else {
        return Ok(None);
    };
    if req.credentials.is_none() || req.region.is_none() || req.service.as_deref() != Some("s3") {
        return Err(s3s::s3_error!(AccessDenied));
    }
    if values.next().is_some() || !matches!(value.as_ref(), "repair" | "promote" | "both") {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "Expected one ipfs3-on-read=repair|promote|both"
        ));
    }
    Ok(Some(Mode {
        repair: value != "promote",
        promote: value != "repair",
    }))
}

pub(in crate::s3::ops) struct Recovery {
    state: Arc<AppState>,
    target: Target,
    mode: Mode,
}

impl Mode {
    pub(super) fn bind(
        self,
        state: &Arc<AppState>,
        bucket: &str,
        key: &str,
        current: bool,
        residency: ResolvedVersionResidency,
    ) -> Box<Recovery> {
        Box::new(Recovery {
            state: state.clone(),
            target: Target {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                current,
                residency,
            },
            mode: self,
        })
    }
}

impl Recovery {
    pub(in crate::s3::ops) fn finish(self, success: bool) {
        if success && self.mode.promote && self.target.residency.primary.tier == KuboTier::Cold {
            recovery::schedule_promotion(&self.state, self.target);
        } else if !success && self.mode.repair {
            recovery::schedule_repair(&self.state, self.target);
        }
    }
}

pub(super) async fn cat(
    client: &KuboClient,
    cid: &str,
    bounds: Option<(u64, u64)>,
    recovery: Option<&Recovery>,
) -> AppResult<impl Stream<Item = Result<Bytes, std::io::Error>> + use<>> {
    let Some(read) = recovery.filter(|r| r.mode.repair) else {
        return stream_cat(client, cid, bounds).await;
    };
    let error = match stream_cat(client, cid, bounds).await {
        Ok(stream) => return Ok(stream),
        Err(error) => error,
    };
    let Some(mut repair) = recovery::schedule_repair(&read.state, read.target.clone()) else {
        return Err(error);
    };
    if repair.changed().await.is_err() {
        return Err(error);
    }
    let result = *repair.borrow();
    match result {
        Some(RepairResult::Repaired) => stream_cat(client, cid, bounds).await,
        Some(RepairResult::Stale) => Err(AppError::StaleContentMutation),
        _ => Err(error),
    }
}
