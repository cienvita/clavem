use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use async_stream::stream;
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::any;
use futures_util::StreamExt;
use http::StatusCode;
use tracing::{error, info};

use crate::provider::{Kind, Provider, Registry, path_is_canonical, strip_response_headers};
use crate::usage::{Metered, Sniffer, Tokens, Totals};

/// Cap on a buffered client request body. Bodies are read whole because
/// adapters need to inspect and (for some kinds) rewrite them.
const MAX_REQUEST_BODY: usize = 64 * 1024 * 1024;

pub struct AppState {
    pub client: reqwest::Client,
    pub registry: Registry,
    pub totals: Mutex<Totals>,
}

impl AppState {
    pub fn new(registry: Registry) -> AppState {
        AppState {
            client: reqwest::Client::new(),
            registry,
            totals: Mutex::new(Totals::default()),
        }
    }
}

pub fn app(state: Arc<AppState>) -> Router {
    // Everything not claimed by a gateway-owned route is a pass-through.
    Router::new().fallback(any(forward)).with_state(state)
}

async fn forward(State(state): State<Arc<AppState>>, req: Request) -> Response {
    match do_forward(state, req).await {
        Ok(resp) => resp,
        Err(e) => {
            // The detail can name internal upstream hosts; it stays in the log.
            error!("forward error: {e:#}");
            error_response(
                StatusCode::BAD_GATEWAY,
                "api_error",
                "clavem could not complete the upstream request",
            )
        }
    }
}

async fn do_forward(state: Arc<AppState>, req: Request) -> Result<Response> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();

    let Some((provider, rest)) = state.registry.route(path) else {
        info!("{} {path} -> no provider", parts.method);
        return Ok(error_response(
            StatusCode::NOT_FOUND,
            "unknown_provider",
            &format!(
                "no provider matches {path}; configured: {}",
                state
                    .registry
                    .providers()
                    .map(|p| p.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    };
    if !path_is_canonical(&rest) {
        return Ok(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "path contains empty, dot or encoded-separator segments",
        ));
    }

    let url = provider.upstream_url(&rest, parts.uri.query());
    info!("{} {path} -> {url}", parts.method);

    let body_bytes = match axum::body::to_bytes(body, MAX_REQUEST_BODY).await {
        Ok(b) => b,
        Err(e) => {
            return Ok(error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_too_large",
                &format!("reading request body: {e}"),
            ));
        }
    };

    let upstream = state
        .client
        .request(parts.method, &url)
        .headers(provider.upstream_headers(&parts.headers))
        .body(body_bytes)
        .send()
        .await
        .context("sending upstream")?;

    let status = upstream.status();
    let content_type = upstream
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    let mut resp = Response::builder().status(status);
    if let Some(headers) = resp.headers_mut() {
        headers.extend(upstream.headers().clone());
        strip_response_headers(headers);
    }

    // The guard records on drop. When a client disconnects, hyper drops
    // this stream mid-loop and nothing after the loop would run; the
    // tokens were still generated and billed upstream, so they are still
    // recorded.
    let mut guard = RecordOnDrop {
        sniff: sniffer_for(&provider, status, &content_type),
        state: state.clone(),
        provider: provider.name.clone(),
    };
    let body_stream = stream! {
        let mut up = upstream.bytes_stream();
        while let Some(item) = up.next().await {
            if let (Some(s), Ok(b)) = (guard.sniff.as_mut(), &item) {
                s.feed(b);
            }
            yield item;
        }
        drop(guard);
    };

    Ok(resp.body(Body::from_stream(body_stream))?)
}

struct RecordOnDrop {
    sniff: Option<Sniffer>,
    state: Arc<AppState>,
    provider: String,
}

impl Drop for RecordOnDrop {
    fn drop(&mut self) {
        if let Some(m) = self.sniff.take().and_then(Sniffer::finalize) {
            // Recording must not panic inside drop, so a poisoned lock is
            // used as-is: the totals are plain counters.
            let mut totals = self.state.totals.lock().unwrap_or_else(|e| e.into_inner());
            let grand = totals.record(&self.provider, &m.model, &m.tokens);
            drop(totals);
            report_request(&self.provider, &m, &grand);
        }
    }
}

/// Only successful responses are metered, and only for kinds that have a
/// sniffer.
fn sniffer_for(provider: &Provider, status: StatusCode, content_type: &str) -> Option<Sniffer> {
    if !status.is_success() {
        return None;
    }
    match provider.kind {
        Kind::Anthropic => Some(Sniffer::new(content_type)),
        Kind::Xai | Kind::Azure => None,
    }
}

fn report_request(provider: &str, m: &Metered, grand: &Tokens) {
    let t = &m.tokens;
    info!(
        "[{provider}/{}] in={} out={} cache_create={} cache_read={}{} | total in={} out={} cache_create={} cache_read={}",
        m.model,
        t.input,
        t.output,
        t.cache_create,
        t.cache_read,
        if m.partial { " partial" } else { "" },
        grand.input,
        grand.output,
        grand.cache_create,
        grand.cache_read
    );
}

/// Anthropic's error envelope, which Anthropic SDKs parse.
pub fn error_response(status: StatusCode, kind: &str, message: &str) -> Response {
    let body = serde_json::json!({
        "type": "error",
        "error": { "type": kind, "message": message }
    });
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("static error response is valid")
}
