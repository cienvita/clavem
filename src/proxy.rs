use std::sync::{Arc, Mutex};
use std::time::Instant;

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

use crate::hooks::{Hooks, NoHooks, RequestHead, UsageRecord};
use crate::provider::{Kind, Provider, Registry, path_is_canonical, strip_response_headers};
use crate::usage::{Metered, Sniffer, Tokens, Totals};

/// Cap on a buffered client request body. Bodies are read whole because
/// adapters need to inspect and (for some kinds) rewrite them.
const MAX_REQUEST_BODY: usize = 64 * 1024 * 1024;

pub struct AppState<H: Hooks = NoHooks> {
    pub client: reqwest::Client,
    pub registry: Registry,
    pub totals: Mutex<Totals>,
    pub hooks: H,
}

impl AppState {
    pub fn new(registry: Registry) -> AppState {
        AppState::with_hooks(registry, NoHooks)
    }
}

impl<H: Hooks> AppState<H> {
    pub fn with_hooks(registry: Registry, hooks: H) -> AppState<H> {
        AppState {
            client: reqwest::Client::new(),
            registry,
            totals: Mutex::new(Totals::default()),
            hooks,
        }
    }
}

/// The proxy as a router. Every path is a pass-through to a provider, so
/// an embedder with routes of its own puts them on another router and
/// uses this one as the fallback. Provider names cannot start with `_`,
/// which leaves that prefix free for such routes.
pub fn app<H: Hooks>(state: Arc<AppState<H>>) -> Router {
    Router::new().fallback(any(forward::<H>)).with_state(state)
}

async fn forward<H: Hooks>(State(state): State<Arc<AppState<H>>>, req: Request) -> Response {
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

async fn do_forward<H: Hooks>(state: Arc<AppState<H>>, req: Request) -> Result<Response> {
    let started = Instant::now();
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();

    let Some((provider, rest)) = state.registry.route(path) else {
        info!("{} {path} -> no provider", parts.method);
        // This answer comes before `authenticate`, so it does not list
        // the configured providers; they are logged at startup.
        return Ok(error_response(
            StatusCode::NOT_FOUND,
            "unknown_provider",
            &format!("no provider matches {path}"),
        ));
    };
    if !path_is_canonical(&rest) {
        return Ok(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "path contains empty, dot or encoded-separator segments",
        ));
    }

    let head = RequestHead {
        method: &parts.method,
        provider: &provider,
        path: &rest,
        query: parts.uri.query(),
        headers: &parts.headers,
    };
    let ctx = match state.hooks.authenticate(&head).await {
        Ok(ctx) => ctx,
        Err(resp) => {
            info!("{} {path} -> refused with {}", parts.method, resp.status());
            return Ok(resp);
        }
    };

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

    let credential = match state.hooks.authorize(&ctx, &head, &body_bytes).await {
        Ok(c) => c,
        Err(resp) => {
            info!("{} {path} -> refused with {}", parts.method, resp.status());
            return Ok(resp);
        }
    };
    if !provider.has_credential(&credential) {
        anyhow::bail!(
            "provider {:?} has no credential named {credential:?}",
            provider.name
        );
    }

    let url = provider.upstream_url(&rest, parts.uri.query());
    info!("{} {path} -> {url} (credential {credential})", parts.method);

    let upstream = state
        .client
        .request(parts.method.clone(), &url)
        .headers(provider.upstream_headers_with(&parts.headers, &credential))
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
    let request_id = upstream
        .headers()
        .get("request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let mut resp = Response::builder().status(status);
    if let Some(headers) = resp.headers_mut() {
        headers.extend(upstream.headers().clone());
        strip_response_headers(headers);
        state.hooks.response_headers(&ctx, headers);
    }

    // The guard records on drop. When a client disconnects, hyper drops
    // this stream mid-loop and nothing after the loop would run; the
    // tokens were still generated and billed upstream, so they are still
    // recorded.
    let mut guard = RecordOnDrop {
        sniff: sniffer_for(&provider, status, &content_type),
        state: state.clone(),
        ctx: Some(ctx),
        provider: provider.clone(),
        credential,
        path: rest,
        status,
        stream: content_type.contains("text/event-stream"),
        request_id,
        started,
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

struct RecordOnDrop<H: Hooks> {
    sniff: Option<Sniffer>,
    state: Arc<AppState<H>>,
    ctx: Option<H::Ctx>,
    provider: Arc<Provider>,
    credential: String,
    path: String,
    status: StatusCode,
    stream: bool,
    request_id: Option<String>,
    started: Instant,
}

impl<H: Hooks> Drop for RecordOnDrop<H> {
    fn drop(&mut self) {
        let Some(m) = self.sniff.take().and_then(Sniffer::finalize) else {
            return;
        };
        // Recording must not panic inside drop, so a poisoned lock is
        // used as-is: the totals are plain counters.
        let mut totals = self.state.totals.lock().unwrap_or_else(|e| e.into_inner());
        let grand = totals.record(&self.provider.name, &m.model, &m.tokens);
        drop(totals);
        report_request(&self.provider.name, &m, &grand);
        if let Some(ctx) = self.ctx.take() {
            self.state.hooks.record(
                ctx,
                UsageRecord {
                    provider: self.provider.clone(),
                    credential: std::mem::take(&mut self.credential),
                    path: std::mem::take(&mut self.path),
                    status: self.status,
                    stream: self.stream,
                    request_id: self.request_id.take(),
                    latency: self.started.elapsed(),
                    metered: m,
                },
            );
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
