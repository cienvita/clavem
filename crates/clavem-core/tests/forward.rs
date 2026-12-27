//! End-to-end tests over a real socket: gateway in front of a mock upstream.

use std::sync::Arc;

use axum::Json;
use axum::extract::Request;
use axum::response::Response;
use axum::routing::{any, get};
use clavem_core::config::Server;
use clavem_core::provider::{Kind, Provider, Registry};
use clavem_core::proxy::{AppState, app};
use serde_json::{Value, json};

/// Echoes what the upstream received, with an Anthropic-shaped `model` and
/// `usage` tail so the usage sniffer has something to read.
async fn echo(req: Request) -> Json<Value> {
    let (parts, body) = req.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    let headers: serde_json::Map<String, Value> = parts
        .headers
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), json!(v.to_str().unwrap_or(""))))
        .collect();
    Json(json!({
        "path": parts.uri.path(),
        "query": parts.uri.query(),
        "headers": headers,
        "body": String::from_utf8_lossy(&body),
        "model": "claude-haiku-4-5",
        "usage": {
            "input_tokens": 11,
            "output_tokens": 7,
            "cache_creation_input_tokens": 3,
            "cache_read_input_tokens": 5,
        },
    }))
}

async fn sse() -> Response {
    let events = concat!(
        "event: message_start\n",
        r#"data: {"type":"message_start","message":{"model":"claude-sonnet-5","usage":{"input_tokens":100,"output_tokens":1,"cache_read_input_tokens":40}}}"#,
        "\n\n",
        "event: content_block_delta\n",
        r#"data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}"#,
        "\n\n",
        "event: message_delta\n",
        r#"data: {"type":"message_delta","usage":{"output_tokens":25}}"#,
        "\n\n",
    );
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(events))
        .unwrap()
}

/// Sends message_start, then holds the stream open, as a long generation
/// would. Used to check that a client hanging up is still metered.
async fn slow_sse() -> Response {
    let start = concat!(
        "event: message_start\n",
        r#"data: {"type":"message_start","message":{"model":"claude-haiku-4-5","usage":{"input_tokens":70,"output_tokens":1}}}"#,
        "\n\n",
    );
    let body = async_stream::stream! {
        yield Ok::<_, std::convert::Infallible>(bytes::Bytes::from(start));
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    };
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from_stream(body))
        .unwrap()
}

/// An OpenAI-shaped Chat Completions upstream. A streamed answer only
/// ends with a usage chunk when the request asked for one, as upstreams
/// do, and its first chunk says whether it was asked.
async fn chat(req: Request) -> Response {
    let body = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let usage = json!({"prompt_tokens": 30, "completion_tokens": 5, "total_tokens": 35,
                       "prompt_tokens_details": {"cached_tokens": 10}});
    if v["stream"] != true {
        return axum::response::IntoResponse::into_response(Json(
            json!({"model": "grok-3-mini", "choices": [], "usage": usage}),
        ));
    }
    let asked = v["stream_options"]["include_usage"] == true;
    let mut events = vec![
        json!({"model": "grok-3-mini", "usage": null,
               "choices": [{"delta": {"content": format!("asked={asked}")}}]}),
        json!({"model": "grok-3-mini", "usage": null,
               "choices": [{"delta": {"content": " bye"}}]}),
    ];
    if asked {
        events.push(json!({"model": "grok-3-mini", "choices": [], "usage": usage}));
    }
    let mut out = String::new();
    for e in events {
        out.push_str(&format!("data: {e}\n\n"));
    }
    out.push_str("data: [DONE]\n\n");
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(out))
        .unwrap()
}

/// A Responses API upstream: usage arrives in the closing event.
async fn responses() -> Response {
    let out = format!(
        "event: response.created\ndata: {}\n\nevent: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
        json!({"type": "response.created", "response": {"model": "gpt-5"}}),
        json!({"type": "response.output_text.delta", "delta": "hi"}),
        json!({"type": "response.completed", "response": {"model": "gpt-5",
            "usage": {"input_tokens": 50, "output_tokens": 20, "total_tokens": 70,
                      "input_tokens_details": {"cached_tokens": 40}}}}),
    );
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(out))
        .unwrap()
}

/// Bedrock: an event stream captured from the real service, and an
/// InvokeModel answer whose usage is in headers. Both refuse anything
/// but the bearer key the gateway is meant to send.
async fn bedrock(req: Request) -> Response {
    if req.headers().get("authorization").map(|v| v.as_bytes()) != Some(b"Bearer bedrock-real") {
        return Response::builder()
            .status(403)
            .body(axum::body::Body::empty())
            .unwrap();
    }
    if req.uri().path().ends_with("/converse-stream") {
        return Response::builder()
            .header("content-type", "application/vnd.amazon.eventstream")
            .header("x-amzn-requestid", "req-bedrock-1")
            .body(axum::body::Body::from(
                &include_bytes!("data/bedrock-converse-stream.bin")[..],
            ))
            .unwrap();
    }
    Response::builder()
        .header("content-type", "application/json")
        .header("x-amzn-bedrock-input-token-count", "14")
        .header("x-amzn-bedrock-output-token-count", "6")
        .body(axum::body::Body::from("{}"))
        .unwrap()
}

/// A decision model answer, in the shape TypeSafe's API returns.
async fn decision(req: Request) -> Response {
    let ok = req.headers().get("authorization").map(|v| v.as_bytes()) == Some(b"Bearer jev-real");
    let body = json!({"model": "jev-1.16.0", "answers": {"q": {"type": "noul", "noul": 0.69}},
        "usage": {"input_tokens": 284, "output_tokens": 20}});
    Response::builder()
        .status(if ok { 200 } else { 401 })
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap()
}

/// A Tavily search: credits only when the request asks for them. Echoes
/// the query so a test can see the body arrived intact.
async fn search(Json(body): Json<Value>) -> Json<Value> {
    let mut out = json!({"query": body["query"], "results": []});
    if body["include_usage"] == true {
        out["usage"] = json!({"credits": 2});
    }
    Json(out)
}

async fn serve(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

struct Harness {
    base: String,
    state: Arc<AppState>,
    client: reqwest::Client,
}

impl Harness {
    /// Three provider instances, all pointing at one mock upstream, so the
    /// per-kind credential handling is what varies between them.
    async fn start() -> Harness {
        Harness::start_with(Server::default()).await
    }

    async fn start_with(server: Server) -> Harness {
        let upstream = serve(
            axum::Router::new()
                .route("/sse", get(sse))
                .route("/slow-sse", get(slow_sse))
                .route("/v1/meter/chat/completions", axum::routing::post(chat))
                .route("/v1/quiet/chat/completions", axum::routing::post(chat))
                .route("/openai/v1/responses", axum::routing::post(responses))
                .route("/model/{id}/{op}", axum::routing::post(bedrock))
                .route("/v1/systemone", axum::routing::post(decision))
                .route("/search", axum::routing::post(search))
                .fallback(any(echo)),
        )
        .await;

        let registry = Registry::new(vec![
            Provider::new("anthropic", Kind::Anthropic, &upstream, "sk-ant-real").unwrap(),
            Provider::new("xai", Kind::Xai, &upstream, "xai-real").unwrap(),
            Provider::new("azure-eu", Kind::Azure, &upstream, "azure-real").unwrap(),
            Provider::new("bedrock", Kind::Bedrock, &upstream, "bedrock-real").unwrap(),
            Provider::new("hosted", Kind::Openai, &upstream, "hosted-real").unwrap(),
            Provider::new("jev", Kind::Typesafe, &upstream, "jev-real").unwrap(),
            Provider::new("tavily", Kind::Tavily, &upstream, "tvly-real").unwrap(),
            {
                let mut quiet = Provider::new("quiet", Kind::Xai, &upstream, "xai-real").unwrap();
                quiet.stream_usage = false;
                quiet
            },
        ]);
        let state = Arc::new(AppState::new(registry, &server).unwrap());
        let base = serve(app(state.clone())).await;
        Harness {
            base,
            state,
            client: reqwest::Client::new(),
        }
    }

    /// The raw response body, once the stream has ended and been metered.
    async fn post_text(&self, path: &str, body: &str) -> String {
        let resp = self
            .client
            .post(format!("{}{path}", self.base))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let text = resp.text().await.unwrap();
        // Recording happens as the response body is dropped.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while self.totals().is_empty() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        text
    }

    async fn post(&self, path: &str, body: &str) -> (u16, Value) {
        let resp = self
            .client
            .post(format!("{}{path}", self.base))
            .header("content-type", "application/json")
            .header("x-api-key", "client-placeholder")
            .header("authorization", "Bearer client-placeholder")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap();
        let json = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
        (status, json)
    }

    fn totals(&self) -> Vec<(String, u64, u64)> {
        let t = self.state.totals.lock().unwrap();
        t.by_model
            .iter()
            .map(|(k, v)| (k.clone(), v.input, v.output))
            .collect()
    }
}

#[tokio::test]
async fn forwards_rest_of_path_and_query_verbatim() {
    let h = Harness::start().await;
    let (status, got) = h
        .post("/anthropic/v1/messages?beta=tools", r#"{"model":"x"}"#)
        .await;
    assert_eq!(status, 200);
    assert_eq!(got["path"], "/v1/messages");
    assert_eq!(got["query"], "beta=tools");
    assert_eq!(got["body"], r#"{"model":"x"}"#);
}

#[tokio::test]
async fn substitutes_the_real_credential_per_kind() {
    let h = Harness::start().await;

    let (_, got) = h.post("/anthropic/v1/messages", "{}").await;
    assert_eq!(got["headers"]["x-api-key"], "sk-ant-real");
    assert_eq!(got["headers"]["anthropic-version"], "2023-06-01");
    assert!(got["headers"]["authorization"].is_null());

    let (_, got) = h.post("/xai/v1/chat/completions", "{}").await;
    assert_eq!(got["headers"]["authorization"], "Bearer xai-real");
    assert!(got["headers"]["x-api-key"].is_null());

    let (_, got) = h.post("/azure-eu/openai/deployments/gpt/chat", "{}").await;
    assert_eq!(got["headers"]["api-key"], "azure-real");
    assert!(got["headers"]["authorization"].is_null());
}

#[tokio::test]
async fn unknown_prefix_is_rejected_before_any_upstream_call() {
    let h = Harness::start().await;
    let (status, got) = h.post("/openai/v1/chat/completions", "{}").await;
    assert_eq!(status, 404);
    assert_eq!(got["error"]["type"], "unknown_provider");
}

#[tokio::test]
async fn meters_anthropic_json_responses_by_provider_and_model() {
    let h = Harness::start().await;
    h.post("/anthropic/v1/messages", "{}").await;
    h.post("/anthropic/v1/messages", "{}").await;
    assert_eq!(
        h.totals(),
        vec![("anthropic/claude-haiku-4-5".to_string(), 22, 14)]
    );
    assert_eq!(h.state.totals.lock().unwrap().requests, 2);
}

#[tokio::test]
async fn meters_streaming_responses() {
    let h = Harness::start().await;
    let resp = h
        .client
        .get(format!("{}/anthropic/sse", h.base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["content-type"], "text/event-stream");
    let body = resp.text().await.unwrap();
    assert!(body.contains("message_delta"), "{body}");

    // output_tokens comes from message_delta, the rest from message_start.
    let totals = h.totals();
    assert_eq!(totals.len(), 1);
    assert_eq!(totals[0].0, "anthropic/claude-sonnet-5");
    assert_eq!((totals[0].1, totals[0].2), (100, 25));
    assert_eq!(
        h.state.totals.lock().unwrap().by_model["anthropic/claude-sonnet-5"].cache_read,
        40
    );
}

#[tokio::test]
async fn openai_shaped_paths_without_a_sniffer_are_not_metered() {
    let h = Harness::start().await;
    h.post("/xai/v1/embeddings", "{}").await;
    assert!(h.totals().is_empty());
}

#[tokio::test]
async fn meters_chat_completions_json() {
    let h = Harness::start().await;
    let (status, _) = h
        .post(
            "/xai/v1/meter/chat/completions",
            r#"{"model":"grok-3-mini"}"#,
        )
        .await;
    assert_eq!(status, 200);
    // 30 prompt tokens of which 10 cached: 20 input, 10 cache read.
    assert_eq!(h.totals(), vec![("xai/grok-3-mini".to_string(), 20, 5)]);
    assert_eq!(
        h.state.totals.lock().unwrap().by_model["xai/grok-3-mini"].cache_read,
        10
    );
}

#[tokio::test]
async fn streaming_chat_is_metered_without_the_client_asking() {
    let h = Harness::start().await;
    let body = h
        .post_text(
            "/xai/v1/meter/chat/completions",
            r#"{"model":"grok-3-mini","stream":true}"#,
        )
        .await;
    // The upstream was asked for usage on the client's behalf...
    assert!(body.contains("asked=true"), "{body}");
    // ...and the client sees the stream it would have got without clavem.
    assert!(!body.contains("prompt_tokens"), "{body}");
    assert!(body.contains(" bye"), "{body}");
    assert!(body.ends_with("data: [DONE]\n\n"), "{body}");
    assert_eq!(h.totals(), vec![("xai/grok-3-mini".to_string(), 20, 5)]);
}

#[tokio::test]
async fn streaming_chat_keeps_the_usage_chunk_for_a_client_that_asked() {
    let h = Harness::start().await;
    let body = h
        .post_text(
            "/xai/v1/meter/chat/completions",
            r#"{"stream":true,"stream_options":{"include_usage":true}}"#,
        )
        .await;
    assert!(body.contains("prompt_tokens"), "{body}");
    assert!(body.ends_with("data: [DONE]\n\n"), "{body}");
    assert_eq!(h.totals(), vec![("xai/grok-3-mini".to_string(), 20, 5)]);
}

#[tokio::test]
async fn stream_usage_off_leaves_the_request_alone() {
    let h = Harness::start().await;
    let body = h
        .post_text("/quiet/v1/quiet/chat/completions", r#"{"stream":true}"#)
        .await;
    assert!(body.contains("asked=false"), "{body}");
    // No usage arrived, so the stream is recorded as partial: output is
    // one token per content chunk, input unknown.
    assert_eq!(h.totals(), vec![("quiet/grok-3-mini".to_string(), 0, 2)]);
}

#[tokio::test]
async fn meters_responses_api_streams() {
    let h = Harness::start().await;
    let body = h.post_text("/azure-eu/openai/v1/responses", "{}").await;
    assert!(body.contains("response.completed"), "{body}");
    assert_eq!(h.totals(), vec![("azure-eu/gpt-5".to_string(), 10, 20)]);
}

#[tokio::test]
async fn client_disconnect_mid_stream_is_still_metered() {
    let h = Harness::start().await;
    let mut resp = h
        .client
        .get(format!("{}/anthropic/slow-sse", h.base))
        .send()
        .await
        .unwrap();
    let first = resp.chunk().await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&first)
            .unwrap()
            .contains("message_start")
    );
    // Hang up while upstream is still generating.
    drop(resp);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while h.totals().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        h.totals(),
        vec![("anthropic/claude-haiku-4-5".to_string(), 70, 1)]
    );
}

#[tokio::test]
async fn a_silent_upstream_is_cut_off_and_still_metered() {
    let h = Harness::start_with(Server {
        idle_timeout_secs: 1,
        ..Server::default()
    })
    .await;
    let started = std::time::Instant::now();
    let mut resp = h
        .client
        .get(format!("{}/anthropic/slow-sse", h.base))
        .send()
        .await
        .unwrap();
    resp.chunk().await.unwrap().unwrap();
    // The client sees a broken stream, not a clean end.
    assert!(resp.chunk().await.is_err());
    assert!(started.elapsed() < std::time::Duration::from_secs(10));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while h.totals().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        h.totals(),
        vec![("anthropic/claude-haiku-4-5".to_string(), 70, 1)]
    );
}

#[tokio::test]
async fn non_canonical_paths_are_rejected_before_any_upstream_call() {
    let h = Harness::start().await;
    let resp = h
        .client
        .get(format!("{}/anthropic/v1/models%2fagents", h.base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let got: Value = serde_json::from_str(&resp.text().await.unwrap()).unwrap();
    assert_eq!(got["type"], "error");
    assert_eq!(got["error"]["type"], "invalid_request_error");
}

#[tokio::test]
async fn meters_a_bedrock_event_stream_under_the_model_in_the_path() {
    let h = Harness::start().await;
    let resp = h
        .client
        .post(format!(
            "{}/bedrock/model/us.amazon.nova-micro-v1%3A0/converse-stream",
            h.base
        ))
        .header("authorization", "AWS4-HMAC-SHA256 Credential=client")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // The binary stream reaches the client byte for byte.
    assert_eq!(
        &resp.bytes().await.unwrap()[..],
        &include_bytes!("data/bedrock-converse-stream.bin")[..]
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while h.totals().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        h.totals(),
        vec![("bedrock/us.amazon.nova-micro-v1:0".to_string(), 6, 4)]
    );
}

#[tokio::test]
async fn meters_bedrock_invoke_from_its_headers() {
    let h = Harness::start().await;
    let (status, _) = h.post("/bedrock/model/some.model-v1:0/invoke", "{}").await;
    assert_eq!(status, 200);
    assert_eq!(
        h.totals(),
        vec![("bedrock/some.model-v1:0".to_string(), 14, 6)]
    );
}

#[tokio::test]
async fn meters_an_openai_compatible_provider() {
    let h = Harness::start().await;
    let (status, _) = h
        .post(
            "/hosted/v1/meter/chat/completions",
            r#"{"model":"grok-3-mini"}"#,
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(h.totals(), vec![("hosted/grok-3-mini".to_string(), 20, 5)]);
}

#[tokio::test]
async fn meters_a_decision_model_answer() {
    let h = Harness::start().await;
    let (status, body) = h
        .post("/jev/v1/systemone", r#"{"model":"jev-1.16.0"}"#)
        .await;
    assert_eq!(
        (status, body["answers"]["q"]["noul"].as_f64()),
        (200, Some(0.69))
    );
    assert_eq!(h.totals(), vec![("jev/jev-1.16.0".to_string(), 284, 20)]);
}

#[tokio::test]
async fn meters_tavily_credits_without_the_client_asking() {
    let h = Harness::start().await;
    let (status, body) = h.post("/tavily/search", r#"{"query":"rust axum"}"#).await;
    assert_eq!((status, body["query"].as_str()), (200, Some("rust axum")));
    let t = h.state.totals.lock().unwrap();
    assert_eq!(t.by_model["tavily/search"].credits, 2);
    assert_eq!(t.by_model["tavily/search"].total(), 0);
}
