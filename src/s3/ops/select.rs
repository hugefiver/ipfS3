mod format;
mod sql;
#[cfg(test)]
mod tests;

use crate::{
    config::DownloadRedirectConfig, rate_limit::DownloadBudget, s3::query, state::AppState,
};
use bytes::Bytes;
use format::{Input, Output};
use futures_util::{Stream, StreamExt};
use s3s::{
    S3Error, S3Request, S3Response, S3Result, dto::SelectObjectContentEvent as Event, dto::*,
};
use sql::Query;
use std::sync::Arc;

fn invalid(message: &'static str) -> S3Error {
    S3Error::with_message(s3s::S3ErrorCode::InvalidArgument, message)
}

pub(crate) fn is_select(uri: &http::Uri) -> bool {
    query::authenticated_business_query_pairs(uri).is_ok_and(|pairs| {
        pairs.len() == 2
            && pairs.iter().any(|(k, v)| k == "select" && v.is_empty())
            && pairs.iter().any(|(k, v)| k == "select-type" && v == "2")
    })
}

pub(crate) async fn select_object_content(
    state: &Arc<AppState>,
    mut req: S3Request<SelectObjectContentInput>,
) -> S3Result<S3Response<SelectObjectContentOutput>> {
    if !is_select(&req.uri) || req.headers.contains_key(http::header::RANGE) {
        return Err(invalid("Expected select and select-type=2 without Range"));
    }
    let request = &req.input.request;
    if request.expression_type.as_str() != "SQL"
        || request.scan_range.is_some()
        || request.request_progress.as_ref().and_then(|r| r.enabled) == Some(true)
    {
        return Err(invalid(
            "Only SQL without scan range or progress is supported",
        ));
    }
    let query = Query::parse(&request.expression)?;
    let input = Input::new(&request.input_serialization)?;
    let output = Output::new(&request.output_serialization)?;
    req.extensions.remove::<Arc<DownloadRedirectConfig>>();
    let budget = req.extensions.remove::<DownloadBudget>();
    let get = req.map_input(|i| GetObjectInput {
        bucket: i.bucket,
        key: i.key,
        expected_bucket_owner: i.expected_bucket_owner,
        sse_customer_algorithm: i.sse_customer_algorithm,
        sse_customer_key: i.sse_customer_key,
        sse_customer_key_md5: i.sse_customer_key_md5,
        ..Default::default()
    });
    let source = super::object::get_object(state, get)
        .await?
        .output
        .body
        .ok_or_else(|| s3s::s3_error!(InternalError))?;
    Ok(S3Response::new(SelectObjectContentOutput {
        payload: Some(SelectObjectContentEventStream::new(events(
            source, input, query, output, budget,
        ))),
    }))
}

fn events(
    mut source: StreamingBlob,
    mut input: Input,
    mut query: Query,
    output: Output,
    budget: Option<DownloadBudget>,
) -> impl Stream<Item = S3Result<Event>> {
    async_stream::try_stream! {
        let mut scanned = 0;
        let mut returned = 0;
        loop {
            let chunk = source.next().await.transpose()
                .map_err(|_| s3s::s3_error!(InternalError, "Object read failed"))?;
            let eof = chunk.is_none();
            let mut bytes = chunk.as_deref().unwrap_or_default();
            scanned += bytes.len() as i64;
            // LIMIT stops evaluation, not the authenticated read through EOF.
            while !query.done() && (!bytes.is_empty() || eof) {
                let record = match input.next(&mut bytes, eof)? {
                    Some(row) => query.evaluate(&row, &output)?,
                    None if eof => query.aggregate(&output)?,
                    None => break,
                };
                let Some(mut payload) = record else { continue };
                returned += payload.len() as i64;
                while !payload.is_empty() {
                    let len = match &budget {
                        Some(b) => b.take_slice(payload.len()).await,
                        None => payload.len(),
                    };
                    yield Event::Records(RecordsEvent { payload: Some(payload.split_to(len)) });
                }
            }
            if eof { break; }
        }
        yield Event::Stats(StatsEvent {
            details: Some(Stats {
                bytes_scanned: Some(scanned),
                bytes_processed: Some(scanned),
                bytes_returned: Some(returned),
            }),
        });
        yield Event::End(EndEvent::default());
    }
}
