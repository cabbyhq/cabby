//! Adapters mounting the transport-independent endpoints of other components
//! (API, Prometheus metrics) on an [`HttpServer`](super::HttpServer).

use std::sync::Arc;
use std::time::Duration;

use super::{BODY_READ_TIMEOUT, BodyError, Handler, Request, full, read_body_within, status_response};
use crate::{api, metrics};

/// The Prometheus endpoint (mount it at `metrics.http_path` when the metrics
/// port is the main server's; [`metrics::Metrics::http_endpoint`] tells).
pub fn metrics_handler(metrics: Arc<metrics::Metrics>) -> impl Handler {
    move |req: Request| {
        let metrics = Arc::clone(&metrics);
        async move {
            let (parts, _body) = req.into_parts();
            let resp = metrics.prometheus_handler(&http::Request::from_parts(parts, ()));
            let (parts, body) = resp.into_parts();
            http::Response::from_parts(parts, full(body))
        }
    }
}

/// The API server's routes: mount it at `<api.path>/*`. As upstream, the
/// routing, method and authorization checks come first, and only a publish
/// request that passes them has its body read: at most `max_body_size` bytes
/// (0: unlimited), counted while reading, and a larger body is answered 413.
/// The read must end within [`BODY_READ_TIMEOUT`]; a later body is answered as
/// a failed read (D-119).
pub fn api_handler(server: Arc<api::Server>, max_body_size: i64) -> impl Handler {
    api_handler_within(server, max_body_size, BODY_READ_TIMEOUT)
}

/// [`api_handler`] with the time a body read may take (shorter in tests).
pub(crate) fn api_handler_within(server: Arc<api::Server>, max_body_size: i64, body_timeout: Duration) -> impl Handler {
    let limit = u64::try_from(max_body_size).ok().filter(|m| *m > 0);
    move |req: Request| {
        let server = Arc::clone(&server);
        async move {
            let (parts, body) = req.into_parts();
            let mut failed_read = false;
            let resp = match server.check_http(&parts) {
                api::Check::Done(resp) => resp,
                api::Check::ReadBody(resp) => match read_body_within(body, limit, body_timeout).await {
                    Ok(body) => server.finish_publish(resp, api::PublishBody::Read(&body)),
                    Err(BodyError::TooLarge(_)) => server.finish_publish(resp, api::PublishBody::TooLarge),
                    Err(BodyError::Read(e)) => {
                        cabby_core::log_error!(api::api_logger(), "failed to read request body", "error" => e);
                        failed_read = true;
                        server.finish_publish(resp, api::PublishBody::Failed)
                    }
                },
            };
            let mut out = status_response(resp.status);
            *out.headers_mut() = resp.headers;
            if failed_read {
                // Go closes a connection whose request body failed.
                out.headers_mut().insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
            }
            *out.body_mut() = full(resp.body);
            out
        }
    }
}
