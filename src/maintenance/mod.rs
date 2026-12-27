//! Whole-primary-repository maintenance coordinated through the shared metadata database.
mod admission;
mod cold;
mod scheduler;

pub use admission::Participant;
pub use scheduler::start;

use crate::{s3::query, state::AppState};
use axum::{
    extract::{Request, State},
    middleware::Next,
    response::Response,
};
use http::{Method, StatusCode};
use serde::Deserialize;
use std::{num::NonZeroU32, sync::Arc};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MaintenanceConfig {
    pub poll_interval_secs: NonZeroU32,
    pub gc_min_interval_secs: NonZeroU32,
    pub gc_pressure_percent: u8,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: 30.try_into().unwrap(),
            gc_min_interval_secs: 3600.try_into().unwrap(),
            gc_pressure_percent: 90,
        }
    }
}

impl MaintenanceConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=100).contains(&self.gc_pressure_percent),
            "repo_maintenance.gc_pressure_percent must be in 1..=100"
        );
        Ok(())
    }
}

pub async fn admit_http(State(state): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    let writes = match *req.method() {
        Method::GET => query::query_key_is_present(req.uri(), "ipfs3-directory-cid"),
        Method::HEAD | Method::OPTIONS => false,
        Method::POST if crate::s3::ops::select::is_select(req.uri()) => false,
        Method::POST if query::query_key_is_present(req.uri(), query::ZIP_REBUILD) => {
            !query::authenticated_business_query_pairs(req.uri()).is_ok_and(|pairs| {
                matches!(pairs.as_slice(), [(selector, value)] if selector == query::ZIP_REBUILD && value.is_empty())
            })
        }
        _ => true,
    };
    if !writes {
        return next.run(req).await;
    }
    let Ok(_writer) = state.store.try_repo_writer() else {
        return Response::builder().status(StatusCode::SERVICE_UNAVAILABLE)
            .header(http::header::CONTENT_TYPE, "application/xml")
            .header(http::header::RETRY_AFTER, "1")
            .body(axum::body::Body::from("<Error><Code>ServiceUnavailable</Code><Message>Repository maintenance in progress</Message></Error>"))
            .expect("static maintenance response");
    };
    next.run(req).await
}
