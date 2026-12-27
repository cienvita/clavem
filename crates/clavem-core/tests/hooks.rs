//! The extension points, exercised over a real socket with a mock upstream.

use std::sync::{Arc, Mutex};

use axum::Json;
use axum::extract::Request;
use axum::response::Response;
use axum::routing::any;
use bytes::Bytes;
use clavem_core::config::Server;
use clavem_core::hooks::{Hooks, RequestHead, UsageRecord};
use clavem_core::provider::{Kind, Provider, Registry};
use clavem_core::proxy::{AppState, app, error_response};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

/// Echoes the credential the upstream received, with usage to meter.
async fn echo(req: Request) -> Response {
    let key = req
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let mut resp = axum::response::IntoResponse::into_response(Json(json!({
        "key": key,
        "model": "claude-haiku-4-5",
        "usage": {"input_tokens": 11, "output_tokens": 7},
    })));
    resp.headers_mut()
        .insert("request-id", "req_upstream_1".parse().unwrap());
    resp.headers_mut()
        .insert("x-internal", "secret".parse().unwrap());
    resp
}

async fn serve(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

/// Admits callers by the `x-caller` header, sends `beta` callers out with
/// the `alt` credential, and keeps what it was asked to record.
#[derive(Default)]
struct TestHooks {
    recorded: Mutex<Vec<(String, UsageRecord)>>,
}

impl Hooks for TestHooks {
    type Ctx = String;

    async fn authenticate(&self, req: &RequestHead<'_>) -> Result<String, Response> {
        match req.headers.get("x-caller").and_then(|v| v.to_str().ok()) {
            Some(c) => Ok(c.to_string()),
            None => Err(error_response(
                StatusCode::UNAUTHORIZED,
                "authentication_error",
                "no caller",
            )),
        }
    }

    async fn authorize(
        &self,
        ctx: &String,
        req: &RequestHead<'_>,
        body: &Bytes,
    ) -> Result<String, Response> {
        if body.as_ref() == b"forbidden" {
            return Err(error_response(
                StatusCode::FORBIDDEN,
                "permission_error",
                "not this body",
            ));
        }
        Ok(match ctx.as_str() {
            "beta" => "alt".to_string(),
            "broken" => "missing".to_string(),
            _ => req.provider.first_credential().to_string(),
        })
    }

    fn response_headers(&self, _ctx: &String, headers: &mut HeaderMap) {
        headers.remove("x-internal");
    }

    fn record(&self, ctx: String, usage: UsageRecord) {
        self.recorded.lock().unwrap().push((ctx, usage));
    }
}

struct Harness {
    base: String,
    hooks: Arc<TestHooks>,
    client: reqwest::Client,
}

impl Harness {
    async fn start() -> Harness {
        let upstream = serve(axum::Router::new().fallback(any(echo))).await;
        let hooks = Arc::new(TestHooks::default());
        let provider = Provider::with_credentials(
            "anthropic",
            Kind::Anthropic,
            &upstream,
            [("default", "key-default"), ("alt", "key-alt")],
        )
        .unwrap();
        let state = AppState::with_hooks(
            Registry::new(vec![provider]),
            &Server::default(),
            hooks.clone(),
        );
        let state = Arc::new(state.unwrap());
        Harness {
            base: serve(app(state)).await,
            hooks,
            client: reqwest::Client::new(),
        }
    }

    async fn post(&self, caller: Option<&str>, body: &str) -> (u16, HeaderMap, Value) {
        let mut req = self
            .client
            .post(format!("{}/anthropic/v1/messages", self.base))
            .body(body.to_string());
        if let Some(c) = caller {
            req = req.header("x-caller", c);
        }
        let resp = req.send().await.unwrap();
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let text = resp.text().await.unwrap();
        let json = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
        (status, headers, json)
    }
}

#[tokio::test]
async fn authenticate_can_refuse_before_anything_is_sent_upstream() {
    let h = Harness::start().await;
    let (status, _, body) = h.post(None, "{}").await;
    assert_eq!(status, 401);
    assert_eq!(body["error"]["type"], "authentication_error");
    assert!(h.hooks.recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn authorize_sees_the_body_and_can_refuse() {
    let h = Harness::start().await;
    let (status, _, body) = h.post(Some("alpha"), "forbidden").await;
    assert_eq!(status, 403);
    assert_eq!(body["error"]["message"], "not this body");
    assert!(h.hooks.recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn authorize_picks_the_upstream_credential() {
    let h = Harness::start().await;
    let (status, _, body) = h.post(Some("alpha"), "{}").await;
    assert_eq!((status, body["key"].as_str()), (200, Some("key-default")));
    let (status, _, body) = h.post(Some("beta"), "{}").await;
    assert_eq!((status, body["key"].as_str()), (200, Some("key-alt")));
}

#[tokio::test]
async fn an_unknown_credential_name_fails_closed() {
    let h = Harness::start().await;
    let (status, _, body) = h.post(Some("broken"), "{}").await;
    assert_eq!(status, 502);
    assert_eq!(body["error"]["type"], "api_error");
}

#[tokio::test]
async fn response_headers_can_be_edited() {
    let h = Harness::start().await;
    let (status, headers, _) = h.post(Some("alpha"), "{}").await;
    assert_eq!(status, 200);
    assert!(headers.get("x-internal").is_none());
    assert_eq!(headers["request-id"], "req_upstream_1");
}

#[tokio::test]
async fn record_gets_the_context_and_the_metered_usage() {
    let h = Harness::start().await;
    let (status, _, _) = h.post(Some("beta"), "{}").await;
    assert_eq!(status, 200);

    // Recording happens when the response body is dropped, just after
    // the client has read it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while h.hooks.recorded.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let recorded = h.hooks.recorded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let (ctx, u) = &recorded[0];
    assert_eq!(ctx, "beta");
    assert_eq!(u.provider.name, "anthropic");
    assert_eq!(u.credential, "alt");
    assert_eq!(u.path, "v1/messages");
    assert_eq!(u.status, StatusCode::OK);
    assert!(!u.stream);
    assert_eq!(u.request_id.as_deref(), Some("req_upstream_1"));
    assert_eq!(u.metered.model, "claude-haiku-4-5");
    assert_eq!((u.metered.tokens.input, u.metered.tokens.output), (11, 7));
    assert!(!u.metered.partial);
}
