//! Usage metering for Amazon Bedrock's runtime APIs.
//!
//! Converse reports usage in its JSON body, InvokeModel in response
//! headers. The streaming forms of both use the AWS event stream
//! encoding, a sequence of length-prefixed binary frames with a JSON
//! payload each. Converse ends with a `metadata` frame carrying usage.
//! InvokeModel wraps the model's own events in base64, so what reports
//! usage there depends on the model family.
//!
//! No response names the model the way the request did, so the model is
//! taken from the request path.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::HeaderMap;
use serde_json::{Map, Value, json};

use crate::usage::{Metered, Sniffer, Tokens};

/// Frames larger than this are not ones Bedrock sends; a length like that
/// means the stream is not being read at a frame boundary.
const MAX_FRAME: usize = 16 * 1024 * 1024;
/// Prelude (two lengths and their checksum) plus the trailing checksum.
const FRAME_OVERHEAD: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Api {
    Converse,
    Invoke,
}

/// The API and model id of a path such as `model/{id}/converse`.
pub fn route(path: &str) -> Option<(Api, String)> {
    let (id, op) = path.strip_prefix("model/")?.rsplit_once('/')?;
    let api = match op {
        "converse" | "converse-stream" => Api::Converse,
        "invoke" | "invoke-with-response-stream" => Api::Invoke,
        _ => return None,
    };
    (!id.is_empty()).then(|| (api, percent_decode(id)))
}

/// Model ids contain `:` and ARNs contain `/`, and clients differ on
/// whether they encode them.
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = (b[i] == b'%')
            .then(|| b.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match hex {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub struct BedrockSniffer {
    api: Api,
    model: String,
    is_stream: bool,
    /// A JSON body, or the part of an event stream not yet framed.
    buf: Vec<u8>,
    /// The framing was lost; nothing further is parsed.
    broken: bool,
    frames: u64,
    deltas: u64,
    /// Usage in Bedrock's own shape, from Converse or a model that uses it.
    usage: Option<Value>,
    /// What an InvokeModel response carries in headers.
    header_usage: Option<Value>,
    /// `amazon-bedrock-invocationMetrics`, the last resort.
    metrics: Option<Value>,
    /// Models that speak the Anthropic Messages event format.
    anthropic: Option<Sniffer>,
}

impl BedrockSniffer {
    pub fn new(api: Api, model: String, content_type: &str, headers: &HeaderMap) -> Self {
        Self {
            api,
            model,
            is_stream: content_type.contains("vnd.amazon.eventstream"),
            buf: Vec::new(),
            broken: false,
            frames: 0,
            deltas: 0,
            usage: None,
            header_usage: header_usage(headers),
            metrics: None,
            anthropic: None,
        }
    }

    pub fn feed(&mut self, chunk: &Bytes) {
        if !self.is_stream {
            // InvokeModel's body is the model's own; the headers have
            // the counts.
            if self.api == Api::Converse {
                self.buf.extend_from_slice(chunk);
            }
            return;
        }
        if self.broken {
            return;
        }
        self.buf.extend_from_slice(chunk);
        while self.buf.len() >= 8 {
            let total = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]);
            let headers = u32::from_be_bytes([self.buf[4], self.buf[5], self.buf[6], self.buf[7]]);
            let (total, headers) = (total as usize, headers as usize);
            if !(FRAME_OVERHEAD..=MAX_FRAME).contains(&total) || headers > total - FRAME_OVERHEAD {
                self.broken = true;
                self.buf = Vec::new();
                return;
            }
            if self.buf.len() < total {
                break;
            }
            let frame: Vec<u8> = self.buf.drain(..total).collect();
            self.frames += 1;
            self.process(&frame[12 + headers..total - 4]);
        }
    }

    fn process(&mut self, payload: &[u8]) {
        let Ok(v) = serde_json::from_slice::<Value>(payload) else {
            return;
        };
        if self.api == Api::Converse {
            if let Some(u) = v.get("usage").filter(|u| u.is_object()) {
                self.usage = Some(u.clone());
            } else if v.get("delta").is_some() {
                self.deltas += 1;
            }
            return;
        }
        let Some(inner) = v
            .get("bytes")
            .and_then(Value::as_str)
            .and_then(|b| STANDARD.decode(b).ok())
        else {
            return;
        };
        let Ok(e) = serde_json::from_slice::<Value>(&inner) else {
            return;
        };
        if let Some(m) = e
            .get("amazon-bedrock-invocationMetrics")
            .filter(|m| m.is_object())
        {
            self.metrics = Some(m.clone());
        }
        if let Some(kind) = e.get("type").and_then(Value::as_str) {
            // An Anthropic model: hand its events to the Messages parser
            // in the form that parser reads.
            let mut sse = format!("event: {kind}\ndata: ").into_bytes();
            sse.extend_from_slice(&inner);
            sse.extend_from_slice(b"\n\n");
            self.anthropic
                .get_or_insert_with(|| Sniffer::new("text/event-stream"))
                .feed(&Bytes::from(sse));
        } else if let Some(u) = e.pointer("/metadata/usage").filter(|u| u.is_object()) {
            self.usage = Some(u.clone());
        } else if e.get("contentBlockDelta").is_some() {
            self.deltas += 1;
        }
    }

    pub fn finalize(mut self) -> Option<Metered> {
        let full = |model: String, tokens: Tokens, usage: Value| Metered {
            model,
            tokens,
            usage,
            partial: false,
        };
        if !self.is_stream {
            let usage = match self.api {
                Api::Converse => serde_json::from_slice::<Value>(&self.buf)
                    .ok()?
                    .get("usage")
                    .filter(|u| u.is_object())?
                    .clone(),
                Api::Invoke => self.header_usage.take()?,
            };
            return Some(full(self.model, bedrock_tokens(&usage), usage));
        }
        if let Some(m) = self.anthropic.take().and_then(Sniffer::finalize) {
            return Some(Metered {
                model: self.model,
                ..m
            });
        }
        if let Some(usage) = self.usage.take() {
            return Some(full(self.model, bedrock_tokens(&usage), usage));
        }
        if let Some(metrics) = self.metrics.take() {
            let tokens = metrics_tokens(&metrics);
            if tokens.total() > 0 {
                return Some(full(self.model, tokens, metrics));
            }
        }
        // Cut off before usage arrived: count what was seen.
        (self.frames > 0).then(|| Metered {
            model: self.model,
            tokens: Tokens {
                output: self.deltas,
                ..Tokens::default()
            },
            usage: Value::Object(Map::new()),
            partial: true,
        })
    }
}

fn header_usage(headers: &HeaderMap) -> Option<Value> {
    let n = |name: &str| -> Option<u64> { headers.get(name)?.to_str().ok()?.trim().parse().ok() };
    let input = n("x-amzn-bedrock-input-token-count");
    let output = n("x-amzn-bedrock-output-token-count");
    if input.is_none() && output.is_none() {
        return None;
    }
    Some(json!({
        "inputTokens": input.unwrap_or(0),
        "outputTokens": output.unwrap_or(0),
        "cacheReadInputTokens": n("x-amzn-bedrock-cache-read-input-token-count").unwrap_or(0),
        "cacheWriteInputTokens": n("x-amzn-bedrock-cache-write-input-token-count").unwrap_or(0),
    }))
}

/// Usage in Bedrock's shape. The cache counts are spelled `...Tokens` in
/// some responses and `...TokenCount` in others.
fn bedrock_tokens(u: &Value) -> Tokens {
    let n = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| u.get(*k).and_then(Value::as_u64))
            .unwrap_or(0)
    };
    let raw_input = n(&["inputTokens"]);
    let output = n(&["outputTokens"]);
    let read = n(&["cacheReadInputTokens", "cacheReadInputTokenCount"]);
    let write = n(&["cacheWriteInputTokens", "cacheWriteInputTokenCount"]);
    // The total says whether the cached tokens are inside `inputTokens`
    // or beside it.
    let cached_inside = u
        .get("totalTokens")
        .and_then(Value::as_u64)
        .is_some_and(|total| total < raw_input + output + read + write);
    let input = if cached_inside {
        raw_input.saturating_sub(read + write)
    } else {
        raw_input
    };
    let write_1h = u
        .get("cacheDetails")
        .and_then(Value::as_array)
        .map(|details| {
            details
                .iter()
                .filter(|d| d.get("ttl").and_then(Value::as_str) == Some("1h"))
                .filter_map(|d| d.get("inputTokens").and_then(Value::as_u64))
                .sum::<u64>()
        })
        .unwrap_or(0)
        .min(write);
    Tokens {
        input,
        output,
        cache_create: write,
        cache_read: read,
        cache_write_5m: write - write_1h,
        cache_write_1h: write_1h,
        ..Tokens::default()
    }
}

fn metrics_tokens(m: &Value) -> Tokens {
    let n = |k: &str| m.get(k).and_then(Value::as_u64).unwrap_or(0);
    let write = n("cacheWriteInputTokenCount");
    Tokens {
        input: n("inputTokenCount"),
        output: n("outputTokenCount"),
        cache_create: write,
        cache_read: n("cacheReadInputTokenCount"),
        cache_write_5m: write,
        ..Tokens::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Responses captured from Bedrock, unmodified.
    const CONVERSE_STREAM: &[u8] = include_bytes!("../tests/data/bedrock-converse-stream.bin");
    const INVOKE_STREAM_NOVA: &[u8] =
        include_bytes!("../tests/data/bedrock-invoke-stream-nova.bin");
    const INVOKE_STREAM_ANTHROPIC: &[u8] =
        include_bytes!("../tests/data/bedrock-invoke-stream-anthropic.bin");
    const EVENT_STREAM: &str = "application/vnd.amazon.eventstream";

    fn sniff(
        api: Api,
        content_type: &str,
        headers: &HeaderMap,
        body: &[u8],
        step: usize,
    ) -> Option<Metered> {
        let mut s = BedrockSniffer::new(api, "m".into(), content_type, headers);
        for piece in body.chunks(step) {
            s.feed(&Bytes::copy_from_slice(piece));
        }
        s.finalize()
    }

    fn io(m: &Metered) -> (u64, u64, bool) {
        (m.tokens.input, m.tokens.output, m.partial)
    }

    #[test]
    fn routes_by_operation_and_decodes_the_model() {
        assert_eq!(
            route("model/us.amazon.nova-micro-v1%3A0/converse"),
            Some((Api::Converse, "us.amazon.nova-micro-v1:0".into()))
        );
        assert_eq!(
            route("model/a.b-v1:0/invoke-with-response-stream"),
            Some((Api::Invoke, "a.b-v1:0".into()))
        );
        assert_eq!(route("model/m/converse-stream").unwrap().0, Api::Converse);
        assert_eq!(route("model/m/invoke").unwrap().0, Api::Invoke);
        assert_eq!(route("model/m/count-tokens"), None);
        assert_eq!(route("model//invoke"), None);
        assert_eq!(route("openai/v1/chat/completions"), None);
    }

    #[test]
    fn converse_json_reports_usage() {
        let body = br#"{"output":{},"usage":{"inputTokens":6,"outputTokens":4,"totalTokens":10}}"#;
        let m = sniff(
            Api::Converse,
            "application/json",
            &HeaderMap::new(),
            body,
            7,
        )
        .unwrap();
        assert_eq!((m.model.as_str(), io(&m)), ("m", (6, 4, false)));
        assert_eq!(m.usage["totalTokens"], 10);
        let none = sniff(
            Api::Converse,
            "application/json",
            &HeaderMap::new(),
            b"{}",
            7,
        );
        assert!(none.is_none());
    }

    #[test]
    fn invoke_json_reads_the_count_headers() {
        let mut h = HeaderMap::new();
        h.insert("x-amzn-bedrock-input-token-count", "14".parse().unwrap());
        h.insert("x-amzn-bedrock-output-token-count", "6".parse().unwrap());
        h.insert(
            "x-amzn-bedrock-cache-read-input-token-count",
            "3".parse().unwrap(),
        );
        h.insert(
            "x-amzn-bedrock-cache-write-input-token-count",
            "2".parse().unwrap(),
        );
        let m = sniff(Api::Invoke, "application/json", &h, b"{\"anything\":1}", 5).unwrap();
        assert_eq!(io(&m), (14, 6, false));
        assert_eq!((m.tokens.cache_read, m.tokens.cache_create), (3, 2));
        let none = sniff(Api::Invoke, "application/json", &HeaderMap::new(), b"{}", 5);
        assert!(none.is_none());
    }

    #[test]
    fn captured_streams_are_metered_however_they_are_split() {
        let h = HeaderMap::new();
        for step in [1, 7, 64, 100_000] {
            let m = sniff(Api::Converse, EVENT_STREAM, &h, CONVERSE_STREAM, step).unwrap();
            assert_eq!(io(&m), (6, 4, false), "converse, step {step}");
            let m = sniff(Api::Invoke, EVENT_STREAM, &h, INVOKE_STREAM_NOVA, step).unwrap();
            assert_eq!(io(&m), (6, 5, false), "nova, step {step}");
            let m = sniff(Api::Invoke, EVENT_STREAM, &h, INVOKE_STREAM_ANTHROPIC, step).unwrap();
            assert_eq!(io(&m), (14, 6, false), "anthropic, step {step}");
            assert_eq!(m.model, "m");
        }
    }

    #[test]
    fn a_stream_cut_short_is_partial() {
        let h = HeaderMap::new();
        let cut = &CONVERSE_STREAM[..CONVERSE_STREAM.len() * 2 / 3];
        let m = sniff(Api::Converse, EVENT_STREAM, &h, cut, 50).unwrap();
        assert!(m.partial);
        assert!(
            m.tokens.output >= 1 && m.tokens.input == 0,
            "{:?}",
            m.tokens
        );
        assert!(sniff(Api::Converse, EVENT_STREAM, &h, &CONVERSE_STREAM[..10], 50).is_none());
    }

    #[test]
    fn a_stream_that_is_not_framed_is_left_alone() {
        let h = HeaderMap::new();
        let junk = vec![0xffu8; 4096];
        assert!(sniff(Api::Converse, EVENT_STREAM, &h, &junk, 100).is_none());
        let short = [0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0];
        assert!(sniff(Api::Invoke, EVENT_STREAM, &h, &short, 100).is_none());
    }

    #[test]
    fn cached_tokens_are_counted_once() {
        // Beside inputTokens: the total covers all four counts.
        let beside = json!({"inputTokens": 10, "outputTokens": 5, "totalTokens": 45,
            "cacheReadInputTokens": 20, "cacheWriteInputTokens": 10,
            "cacheDetails": [{"inputTokens": 4, "ttl": "1h"}, {"inputTokens": 6, "ttl": "5m"}]});
        let t = bedrock_tokens(&beside);
        assert_eq!(
            (t.input, t.output, t.cache_read, t.cache_create),
            (10, 5, 20, 10)
        );
        assert_eq!((t.cache_write_5m, t.cache_write_1h), (6, 4));
        // Inside inputTokens: the total is only input plus output.
        let inside = json!({"inputTokens": 40, "outputTokens": 5, "totalTokens": 45,
            "cacheReadInputTokenCount": 20, "cacheWriteInputTokenCount": 10});
        let t = bedrock_tokens(&inside);
        assert_eq!((t.input, t.cache_read, t.cache_create), (10, 20, 10));
        assert_eq!(t.cache_write_5m, 10);
    }
}
