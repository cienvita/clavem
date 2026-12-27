use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_stream::stream;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::any;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use tracing::{error, info};

use crate::bedrock::{self, BedrockSniffer};
use crate::config::Server;
use crate::hooks::{Hooks, NoHooks, RequestHead, UsageRecord};
use crate::openai::{ChatSniffer, ResponsesSniffer, UsageChunk, prepare_chat_body};
use crate::provider::{Kind, Provider, Registry, path_is_canonical, strip_response_headers};
use crate::tavily::{self, TavilySniffer};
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

/// The client for upstream calls, with the timeouts from the config. There
/// is no limit on a whole request, since a stream may run for long.
fn upstream_client(server: &Server) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(server.connect_timeout_secs))
        .read_timeout(Duration::from_secs(server.idle_timeout_secs))
        .build()
        .context("building the upstream client")
}

impl AppState {
    pub fn new(registry: Registry, server: &Server) -> Result<AppState> {
        AppState::with_hooks(registry, server, NoHooks)
    }
}

impl<H: Hooks> AppState<H> {
    pub fn with_hooks(registry: Registry, server: &Server, hooks: H) -> Result<AppState<H>> {
        Ok(AppState {
            client: upstream_client(server)?,
            registry,
            totals: Mutex::new(Totals::default()),
            hooks,
        })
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

    // Hooks saw the body as the client sent it. What goes upstream may
    // differ by the one field that makes a stream report its usage.
    let dialect = Dialect::of(&provider, &parts.method, &rest);
    let (body_bytes, usage_chunk) = match dialect {
        Some(Dialect::Chat) if provider.stream_usage => match prepare_chat_body(&body_bytes) {
            Some((rewritten, mode)) => (rewritten, mode),
            None => (body_bytes, UsageChunk::Forward),
        },
        Some(Dialect::Tavily(_)) if provider.stream_usage => (
            tavily::prepare_body(&body_bytes).unwrap_or(body_bytes),
            UsageChunk::Forward,
        ),
        _ => (body_bytes, UsageChunk::Forward),
    };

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
    // Each provider has its own name for this header.
    let request_id = [
        "request-id",
        "x-request-id",
        "x-amzn-requestid",
        "x-typesafe-request-id",
    ]
    .iter()
    .find_map(|name| upstream.headers().get(*name))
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
        sniff: meter_for(dialect, &rest, status, upstream.headers(), usage_chunk),
        state: state.clone(),
        ctx: Some(ctx),
        provider: provider.clone(),
        credential,
        path: rest,
        status,
        stream: content_type.contains("text/event-stream")
            || content_type.contains("vnd.amazon.eventstream"),
        request_id,
        started,
    };
    let body_stream = stream! {
        let mut up = upstream.bytes_stream();
        while let Some(item) = up.next().await {
            match (guard.sniff.as_mut(), item) {
                (Some(s), Ok(b)) => {
                    let out = s.feed(b);
                    if !out.is_empty() {
                        yield Ok(out);
                    }
                }
                (_, item) => yield item,
            }
        }
        if let Some(s) = guard.sniff.as_mut() {
            let rest = s.finish();
            if !rest.is_empty() {
                yield Ok(rest);
            }
        }
        drop(guard);
    };

    Ok(resp.body(Body::from_stream(body_stream))?)
}

struct RecordOnDrop<H: Hooks> {
    sniff: Option<Meter>,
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
        let Some(m) = self.sniff.take().and_then(Meter::finalize) else {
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

/// The wire dialect of one request, which decides how its response
/// reports usage. `None` means clavem forwards it without metering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Anthropic,
    Chat,
    Responses,
    Bedrock(bedrock::Api),
    /// A Tavily endpoint, by name.
    Tavily(&'static str),
}

impl Dialect {
    fn of(provider: &Provider, method: &Method, path: &str) -> Option<Dialect> {
        match provider.kind {
            Kind::Anthropic => Some(Dialect::Anthropic),
            // The same instance can serve both APIs, so the path decides.
            // Only the creating POST is metered: fetching a stored
            // response again would count its usage twice.
            Kind::Xai | Kind::Azure | Kind::Openai if method == Method::POST => {
                if path.ends_with("chat/completions") {
                    Some(Dialect::Chat)
                } else if path == "responses" || path.ends_with("/responses") {
                    Some(Dialect::Responses)
                } else {
                    None
                }
            }
            // Bedrock's own APIs, and the Chat Completions API it also
            // serves under `openai/v1`.
            Kind::Bedrock if method == Method::POST => match bedrock::route(path) {
                Some((api, _)) => Some(Dialect::Bedrock(api)),
                None if path.ends_with("chat/completions") => Some(Dialect::Chat),
                None => None,
            },
            // A decision comes back as one JSON object whose `model` and
            // `usage` have the names the Messages API uses.
            Kind::Typesafe if method == Method::POST && path.ends_with("systemone") => {
                Some(Dialect::Anthropic)
            }
            Kind::Tavily if method == Method::POST => tavily::endpoint(path).map(Dialect::Tavily),
            Kind::Xai
            | Kind::Azure
            | Kind::Openai
            | Kind::Bedrock
            | Kind::Typesafe
            | Kind::Tavily => None,
        }
    }
}

/// One response's usage sniffer, whatever its dialect.
enum Meter {
    Anthropic(Sniffer),
    Chat(ChatSniffer),
    Responses(ResponsesSniffer),
    Bedrock(BedrockSniffer),
    Tavily(TavilySniffer),
}

impl Meter {
    /// Takes a piece of the upstream body, returns what the client gets.
    fn feed(&mut self, chunk: Bytes) -> Bytes {
        match self {
            Meter::Anthropic(s) => {
                s.feed(&chunk);
                chunk
            }
            Meter::Chat(s) => s.feed(chunk),
            Meter::Responses(s) => {
                s.feed(&chunk);
                chunk
            }
            Meter::Bedrock(s) => {
                s.feed(&chunk);
                chunk
            }
            Meter::Tavily(s) => {
                s.feed(&chunk);
                chunk
            }
        }
    }

    /// Anything held back that still has to reach the client.
    fn finish(&mut self) -> Bytes {
        match self {
            Meter::Chat(s) => s.finish(),
            Meter::Anthropic(_) | Meter::Responses(_) | Meter::Bedrock(_) | Meter::Tavily(_) => {
                Bytes::new()
            }
        }
    }

    fn finalize(self) -> Option<Metered> {
        match self {
            Meter::Anthropic(s) => s.finalize(),
            Meter::Chat(s) => s.finalize(),
            Meter::Responses(s) => s.finalize(),
            Meter::Bedrock(s) => s.finalize(),
            Meter::Tavily(s) => s.finalize(),
        }
    }
}

/// Whether the response to this request is read for usage.
pub fn is_metered(provider: &Provider, method: &Method, path: &str) -> bool {
    Dialect::of(provider, method, path).is_some()
}

/// Only successful responses are metered, so an upstream error page is
/// never parsed as usage.
fn meter_for(
    dialect: Option<Dialect>,
    path: &str,
    status: StatusCode,
    headers: &HeaderMap,
    usage_chunk: UsageChunk,
) -> Option<Meter> {
    if !status.is_success() {
        return None;
    }
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    Some(match dialect? {
        Dialect::Tavily(endpoint) => Meter::Tavily(TavilySniffer::new(endpoint)),
        Dialect::Bedrock(api) => {
            let (_, model) = bedrock::route(path)?;
            Meter::Bedrock(BedrockSniffer::new(api, model, content_type, headers))
        }
        Dialect::Anthropic => Meter::Anthropic(Sniffer::new(content_type)),
        Dialect::Chat => Meter::Chat(ChatSniffer::new(content_type, usage_chunk)),
        Dialect::Responses => Meter::Responses(ResponsesSniffer::new(content_type)),
    })
}

fn report_request(provider: &str, m: &Metered, grand: &Tokens) {
    let t = &m.tokens;
    info!(
        "[{provider}/{}] in={} out={} cache_create={} cache_read={}{}{} | total in={} out={} cache_create={} cache_read={}",
        m.model,
        t.input,
        t.output,
        t.cache_create,
        t.cache_read,
        if t.credits > 0 {
            format!(" credits={}", t.credits)
        } else {
            String::new()
        },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metering_follows_the_kind_and_the_path() {
        let p = |kind| Provider::new("p", kind, "http://127.0.0.1:1", "k").unwrap();
        let post = Method::POST;
        assert!(is_metered(&p(Kind::Anthropic), &post, "v1/messages"));
        let b = p(Kind::Bedrock);
        assert!(is_metered(
            &b,
            &post,
            "model/us.amazon.nova-micro-v1:0/converse"
        ));
        assert!(is_metered(&b, &post, "model/m/invoke-with-response-stream"));
        assert!(is_metered(&b, &post, "openai/v1/chat/completions"));
        assert!(!is_metered(&b, &post, "model/m/count-tokens"));
        assert!(!is_metered(&b, &Method::GET, "model/m/converse"));
        let tv = p(Kind::Tavily);
        assert!(is_metered(&tv, &post, "search"));
        assert!(!is_metered(&tv, &post, "research"));
        assert!(!is_metered(&tv, &Method::GET, "usage"));
        let t = p(Kind::Typesafe);
        assert!(is_metered(&t, &post, "v1/systemone"));
        assert!(!is_metered(&t, &post, "v1/other"));
        assert!(!is_metered(&t, &Method::GET, "v1/systemone"));
        for kind in [Kind::Xai, Kind::Azure, Kind::Openai] {
            let p = p(kind);
            assert!(is_metered(&p, &post, "v1/chat/completions"));
            assert!(is_metered(
                &p,
                &post,
                "openai/deployments/d/chat/completions"
            ));
            assert!(is_metered(&p, &post, "v1/responses"));
            assert!(!is_metered(&p, &Method::GET, "v1/responses/resp_1"));
            assert!(!is_metered(&p, &post, "v1/embeddings"));
            assert!(!is_metered(&p, &post, "v1/images/generations"));
        }
    }
}
