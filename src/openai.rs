//! Usage metering for the OpenAI-shaped dialects: Chat Completions and
//! the Responses API, as served by xAI and Azure.
//!
//! Token counts are mapped onto [`Tokens`] the way the Anthropic sniffer
//! reports them: `input` excludes cached prompt tokens, which are counted
//! in `cache_read`. The upstream usage object is kept whole in
//! [`Metered::usage`].

use bytes::Bytes;
use serde_json::{Map, Value};

use crate::usage::{Metered, Tokens, find_event_boundary};

/// What `prepare_chat_body` did to a Chat Completions request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageChunk {
    /// The client asked for the usage chunk itself; pass it through.
    Forward,
    /// clavem asked on the client's behalf; drop it from the stream.
    Swallow,
}

/// Makes a streaming Chat Completions request report usage.
///
/// A streamed response only carries token usage when the request has
/// `stream_options.include_usage`. If the client did not set it, it is
/// added here and the extra chunk is removed again on the way back.
/// Returns `None` when the body needs no change: not JSON, not an
/// object, not a streaming request, or already asking for usage. clavem
/// is not a validator, so a body it cannot read goes upstream untouched.
pub fn prepare_chat_body(body: &Bytes) -> Option<(Bytes, UsageChunk)> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let obj = v.as_object()?;
    if obj.get("stream").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    match obj.get("stream_options") {
        None => {
            // Splice the field in before the closing brace, so every byte
            // the client sent reaches the upstream as it was.
            let end = body.iter().rposition(|b| *b == b'}')?;
            let mut out = Vec::with_capacity(body.len() + 48);
            out.extend_from_slice(&body[..end]);
            out.extend_from_slice(br#","stream_options":{"include_usage":true}"#);
            out.extend_from_slice(&body[end..]);
            Some((Bytes::from(out), UsageChunk::Swallow))
        }
        Some(Value::Object(opts)) if opts.get("include_usage") == Some(&Value::Bool(true)) => None,
        _ => {
            // `stream_options` is present but does not ask for usage.
            // Rare enough to pay for a re-serialisation.
            let mut obj = obj.clone();
            let mut opts = match obj.remove("stream_options") {
                Some(Value::Object(o)) => o,
                _ => Map::new(),
            };
            opts.insert("include_usage".into(), Value::Bool(true));
            obj.insert("stream_options".into(), Value::Object(opts));
            let out = serde_json::to_vec(&Value::Object(obj)).ok()?;
            Some((Bytes::from(out), UsageChunk::Swallow))
        }
    }
}

fn u(v: &Value, pointer: &str) -> u64 {
    v.pointer(pointer).and_then(Value::as_u64).unwrap_or(0)
}

/// Chat Completions usage. `prompt_tokens` includes cached tokens. Where
/// `total_tokens` exceeds prompt plus completion, the difference is
/// output the upstream counts apart (reasoning, on some), so output is
/// taken as total minus prompt.
fn chat_tokens(usage: &Value) -> Tokens {
    let prompt = u(usage, "/prompt_tokens");
    let cached = u(usage, "/prompt_tokens_details/cached_tokens").min(prompt);
    let completion = u(usage, "/completion_tokens");
    let total = u(usage, "/total_tokens");
    Tokens {
        input: prompt - cached,
        output: completion.max(total.saturating_sub(prompt)),
        cache_read: cached,
        ..Tokens::default()
    }
}

/// Responses API usage. `input_tokens` includes cached tokens.
fn responses_tokens(usage: &Value) -> Tokens {
    let input = u(usage, "/input_tokens");
    let cached = u(usage, "/input_tokens_details/cached_tokens").min(input);
    Tokens {
        input: input - cached,
        output: u(usage, "/output_tokens"),
        cache_read: cached,
        ..Tokens::default()
    }
}

/// The `event:` name and the `data:` payload of one SSE event.
fn event_fields(raw: &[u8]) -> (Option<&str>, Option<&str>) {
    let Ok(s) = std::str::from_utf8(raw) else {
        return (None, None);
    };
    let mut event = None;
    let mut data = None;
    for line in s.lines() {
        if let Some(v) = line.strip_prefix("event:") {
            event = Some(v.trim());
        } else if let Some(v) = line.strip_prefix("data:") {
            data = Some(v.trim());
        }
    }
    (event, data)
}

/// Sniffs a Chat Completions response, streamed or not.
pub struct ChatSniffer {
    is_sse: bool,
    usage_chunk: UsageChunk,
    leftover: Vec<u8>,
    json_buf: Vec<u8>,
    model: Option<String>,
    usage: Option<Value>,
    /// Chunks that carried content, a floor for output tokens when the
    /// stream ends before any usage arrives.
    deltas: u64,
}

impl ChatSniffer {
    pub fn new(content_type: &str, usage_chunk: UsageChunk) -> Self {
        Self {
            is_sse: content_type.contains("text/event-stream"),
            usage_chunk,
            leftover: Vec::new(),
            json_buf: Vec::new(),
            model: None,
            usage: None,
            deltas: 0,
        }
    }

    /// Takes one piece of the upstream body and returns what to send to
    /// the client. In `Swallow` mode a stream is re-framed on event
    /// boundaries so the usage-only chunk can be left out.
    pub fn feed(&mut self, chunk: Bytes) -> Bytes {
        if !self.is_sse {
            self.json_buf.extend_from_slice(&chunk);
            return chunk;
        }
        self.leftover.extend_from_slice(&chunk);
        let mut out = Vec::new();
        while let Some(end) = find_event_boundary(&self.leftover) {
            let event: Vec<u8> = self.leftover.drain(..end).collect();
            if !self.process_event(&event) {
                out.extend_from_slice(&event);
            }
        }
        match self.usage_chunk {
            UsageChunk::Forward => chunk,
            UsageChunk::Swallow => Bytes::from(out),
        }
    }

    /// Whatever is still buffered when the upstream body ends.
    pub fn finish(&mut self) -> Bytes {
        match self.usage_chunk {
            UsageChunk::Swallow if self.is_sse => Bytes::from(std::mem::take(&mut self.leftover)),
            _ => Bytes::new(),
        }
    }

    /// Returns true when the event is the usage-only chunk and the client
    /// did not ask for it.
    fn process_event(&mut self, raw: &[u8]) -> bool {
        let (_, Some(data)) = event_fields(raw) else {
            return false;
        };
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            return false;
        };
        if let Some(m) = v.get("model").and_then(Value::as_str)
            && !m.is_empty()
        {
            self.model = Some(m.to_string());
        }
        let choices = v.get("choices").and_then(Value::as_array);
        let has_content = choices.is_some_and(|c| {
            c.iter().any(|ch| {
                ch.pointer("/delta/content")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
            })
        });
        if has_content {
            self.deltas += 1;
        }
        let Some(usage) = v.get("usage").filter(|u| u.is_object()) else {
            return false;
        };
        // Some upstreams put a running usage on every chunk; the last
        // one seen is the total.
        self.usage = Some(usage.clone());
        self.usage_chunk == UsageChunk::Swallow && choices.is_some_and(Vec::is_empty)
    }

    pub fn finalize(mut self) -> Option<Metered> {
        if !self.is_sse {
            let v: Value = serde_json::from_slice(&self.json_buf).ok()?;
            let model = v.get("model")?.as_str()?.to_string();
            let usage = v.get("usage").filter(|u| u.is_object())?.clone();
            return Some(Metered {
                model,
                tokens: chat_tokens(&usage),
                usage,
                partial: false,
            });
        }
        let model = self.model.take()?;
        Some(match self.usage.take() {
            Some(usage) => Metered {
                model,
                tokens: chat_tokens(&usage),
                usage,
                partial: false,
            },
            // Cut off before the usage chunk. Input is unknown; output
            // is at least one token per content chunk seen.
            None => Metered {
                model,
                tokens: Tokens {
                    output: self.deltas,
                    ..Tokens::default()
                },
                usage: Value::Object(Map::new()),
                partial: true,
            },
        })
    }
}

/// Sniffs a Responses API response, streamed or not. A stream reports
/// usage in its closing event without being asked, so nothing is
/// rewritten and nothing is withheld from the client.
pub struct ResponsesSniffer {
    is_sse: bool,
    leftover: Vec<u8>,
    json_buf: Vec<u8>,
    model: Option<String>,
    usage: Option<Value>,
    deltas: u64,
}

impl ResponsesSniffer {
    pub fn new(content_type: &str) -> Self {
        Self {
            is_sse: content_type.contains("text/event-stream"),
            leftover: Vec::new(),
            json_buf: Vec::new(),
            model: None,
            usage: None,
            deltas: 0,
        }
    }

    pub fn feed(&mut self, chunk: &Bytes) {
        if !self.is_sse {
            self.json_buf.extend_from_slice(chunk);
            return;
        }
        self.leftover.extend_from_slice(chunk);
        while let Some(end) = find_event_boundary(&self.leftover) {
            let event: Vec<u8> = self.leftover.drain(..end).collect();
            self.process_event(&event);
        }
    }

    fn process_event(&mut self, raw: &[u8]) {
        let (event, Some(data)) = event_fields(raw) else {
            return;
        };
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            return;
        };
        // The event name is also in the payload's `type`.
        let kind = event
            .or_else(|| v.get("type").and_then(Value::as_str))
            .unwrap_or("");
        if kind == "response.output_text.delta" {
            self.deltas += 1;
            return;
        }
        let Some(resp) = v.get("response") else {
            return;
        };
        if let Some(m) = resp.get("model").and_then(Value::as_str)
            && !m.is_empty()
        {
            self.model = Some(m.to_string());
        }
        if matches!(
            kind,
            "response.completed" | "response.incomplete" | "response.failed"
        ) && let Some(usage) = resp.get("usage").filter(|u| u.is_object())
        {
            self.usage = Some(usage.clone());
        }
    }

    pub fn finalize(mut self) -> Option<Metered> {
        if !self.is_sse {
            let v: Value = serde_json::from_slice(&self.json_buf).ok()?;
            let model = v.get("model")?.as_str()?.to_string();
            let usage = v.get("usage").filter(|u| u.is_object())?.clone();
            return Some(Metered {
                model,
                tokens: responses_tokens(&usage),
                usage,
                partial: false,
            });
        }
        let model = self.model.take()?;
        Some(match self.usage.take() {
            Some(usage) => Metered {
                model,
                tokens: responses_tokens(&usage),
                usage,
                partial: false,
            },
            None => Metered {
                model,
                tokens: Tokens {
                    output: self.deltas,
                    ..Tokens::default()
                },
                usage: Value::Object(Map::new()),
                partial: true,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunks(events: &[Value]) -> String {
        let mut s = String::new();
        for e in events {
            s.push_str(&format!("data: {e}\n\n"));
        }
        s.push_str("data: [DONE]\n\n");
        s
    }

    fn chat_stream() -> String {
        chunks(&[
            json!({"model": "grok-3-mini", "choices": [{"delta": {"content": "hi"}}], "usage": null}),
            json!({"model": "grok-3-mini", "choices": [{"delta": {"content": " there"}}], "usage": null}),
            json!({"model": "grok-3-mini", "choices": [], "usage": {
                "prompt_tokens": 30, "completion_tokens": 5, "total_tokens": 35,
                "prompt_tokens_details": {"cached_tokens": 10}}}),
        ])
    }

    #[test]
    fn body_without_stream_is_left_alone() {
        for body in [
            &b"{}"[..],
            br#"{"stream":false}"#,
            b"not json",
            b"[1,2]",
            b"",
        ] {
            assert!(prepare_chat_body(&Bytes::copy_from_slice(body)).is_none());
        }
    }

    #[test]
    fn streaming_body_gets_include_usage_spliced_in() {
        let body = Bytes::from_static(br#"{ "model":"m", "stream":true, "x": 1.50 }"#);
        let (out, mode) = prepare_chat_body(&body).unwrap();
        assert_eq!(mode, UsageChunk::Swallow);
        // The client's bytes are intact, number formatting included.
        assert!(out.starts_with(br#"{ "model":"m", "stream":true, "x": 1.50 "#));
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["stream_options"]["include_usage"], true);
        assert_eq!(v["model"], "m");
    }

    #[test]
    fn client_that_asked_for_usage_is_left_alone() {
        let body =
            Bytes::from_static(br#"{"stream":true,"stream_options":{"include_usage":true}}"#);
        assert!(prepare_chat_body(&body).is_none());
    }

    #[test]
    fn stream_options_without_include_usage_is_completed() {
        for body in [
            &br#"{"stream":true,"stream_options":{"include_usage":false,"other":1}}"#[..],
            br#"{"stream":true,"stream_options":{"other":1}}"#,
            br#"{"stream":true,"stream_options":null}"#,
        ] {
            let (out, mode) = prepare_chat_body(&Bytes::copy_from_slice(body)).unwrap();
            assert_eq!(mode, UsageChunk::Swallow);
            let v: Value = serde_json::from_slice(&out).unwrap();
            assert_eq!(v["stream_options"]["include_usage"], true, "{v}");
            assert_eq!(v["stream"], true);
        }
    }

    #[test]
    fn chat_json_maps_cached_and_reasoning() {
        let mut s = ChatSniffer::new("application/json", UsageChunk::Forward);
        let body = json!({"model": "grok-4", "usage": {
            "prompt_tokens": 32, "completion_tokens": 9, "total_tokens": 135,
            "prompt_tokens_details": {"cached_tokens": 2},
            "completion_tokens_details": {"reasoning_tokens": 94}}});
        let b = Bytes::from(body.to_string());
        assert_eq!(s.feed(b.clone()), b);
        let m = s.finalize().unwrap();
        assert_eq!(m.model, "grok-4");
        // Reasoning counted apart from completion still lands in output.
        assert_eq!(
            (m.tokens.input, m.tokens.cache_read, m.tokens.output),
            (30, 2, 103)
        );
        assert_eq!(m.usage["completion_tokens_details"]["reasoning_tokens"], 94);
        assert!(!m.partial);
    }

    #[test]
    fn swallow_removes_only_the_usage_chunk_and_keeps_done_last() {
        let mut s = ChatSniffer::new("text/event-stream", UsageChunk::Swallow);
        let stream = chat_stream();
        // Feed in awkward pieces to cross event boundaries.
        let mut out = Vec::new();
        for piece in stream.as_bytes().chunks(7) {
            out.extend_from_slice(&s.feed(Bytes::copy_from_slice(piece)));
        }
        out.extend_from_slice(&s.finish());
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains(" there"), "{out}");
        assert!(!out.contains("prompt_tokens"), "{out}");
        assert!(out.ends_with("data: [DONE]\n\n"), "{out}");
        assert_eq!(out.matches("data: ").count(), 3);

        let m = s.finalize().unwrap();
        assert_eq!(m.model, "grok-3-mini");
        assert_eq!(
            (m.tokens.input, m.tokens.cache_read, m.tokens.output),
            (20, 10, 5)
        );
        assert!(!m.partial);
    }

    #[test]
    fn forward_passes_the_stream_through_byte_for_byte() {
        let mut s = ChatSniffer::new("text/event-stream", UsageChunk::Forward);
        let stream = chat_stream();
        let mut out = Vec::new();
        for piece in stream.as_bytes().chunks(11) {
            out.extend_from_slice(&s.feed(Bytes::copy_from_slice(piece)));
        }
        out.extend_from_slice(&s.finish());
        assert_eq!(out, stream.as_bytes());
        assert_eq!(s.finalize().unwrap().tokens.output, 5);
    }

    #[test]
    fn running_usage_on_every_chunk_takes_the_last() {
        let mut s = ChatSniffer::new("text/event-stream", UsageChunk::Swallow);
        let stream = chunks(&[
            json!({"model": "m", "choices": [{"delta": {"content": "a"}}],
                   "usage": {"prompt_tokens": 8, "completion_tokens": 1, "total_tokens": 9}}),
            json!({"model": "m", "choices": [{"delta": {"content": "b"}}],
                   "usage": {"prompt_tokens": 8, "completion_tokens": 2, "total_tokens": 10}}),
        ]);
        let out = s.feed(Bytes::from(stream.clone()));
        // Chunks with choices are never withheld.
        assert_eq!(out, stream.as_bytes());
        let m = s.finalize().unwrap();
        assert_eq!((m.tokens.input, m.tokens.output), (8, 2));
    }

    #[test]
    fn chat_stream_cut_before_usage_is_partial() {
        let mut s = ChatSniffer::new("text/event-stream", UsageChunk::Swallow);
        s.feed(Bytes::from(
            "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\n\
             data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\n",
        ));
        let m = s.finalize().unwrap();
        assert!(m.partial);
        assert_eq!((m.tokens.input, m.tokens.output), (0, 2));
    }

    #[test]
    fn chat_stream_with_no_chunks_records_nothing() {
        let mut s = ChatSniffer::new("text/event-stream", UsageChunk::Swallow);
        s.feed(Bytes::from("data: [DONE]\n\n"));
        assert!(s.finalize().is_none());
    }

    #[test]
    fn responses_json() {
        let mut s = ResponsesSniffer::new("application/json");
        s.feed(&Bytes::from(
            json!({"model": "gpt-5", "usage": {
                "input_tokens": 50, "output_tokens": 20, "total_tokens": 70,
                "input_tokens_details": {"cached_tokens": 40},
                "output_tokens_details": {"reasoning_tokens": 12}}})
            .to_string(),
        ));
        let m = s.finalize().unwrap();
        assert_eq!(m.model, "gpt-5");
        assert_eq!(
            (m.tokens.input, m.tokens.cache_read, m.tokens.output),
            (10, 40, 20)
        );
    }

    #[test]
    fn responses_stream_reads_the_closing_event() {
        let mut s = ResponsesSniffer::new("text/event-stream");
        let stream = format!(
            "event: response.created\ndata: {}\n\n\
             event: response.output_text.delta\ndata: {}\n\n\
             event: response.completed\ndata: {}\n\n",
            json!({"type": "response.created", "response": {"model": "grok-4"}}),
            json!({"type": "response.output_text.delta", "delta": "hi"}),
            json!({"type": "response.completed", "response": {"model": "grok-4",
                "usage": {"input_tokens": 9, "output_tokens": 4, "total_tokens": 13}}}),
        );
        for piece in stream.as_bytes().chunks(13) {
            s.feed(&Bytes::copy_from_slice(piece));
        }
        let m = s.finalize().unwrap();
        assert_eq!(m.model, "grok-4");
        assert_eq!((m.tokens.input, m.tokens.output), (9, 4));
        assert!(!m.partial);
    }

    #[test]
    fn responses_stream_without_event_lines_uses_the_type_field() {
        let mut s = ResponsesSniffer::new("text/event-stream");
        s.feed(&Bytes::from(format!(
            "data: {}\n\n",
            json!({"type": "response.completed", "response": {"model": "m",
                "usage": {"input_tokens": 3, "output_tokens": 1}}})
        )));
        assert_eq!(s.finalize().unwrap().tokens.input, 3);
    }

    #[test]
    fn responses_stream_cut_before_the_end_is_partial() {
        let mut s = ResponsesSniffer::new("text/event-stream");
        s.feed(&Bytes::from(format!(
            "event: response.created\ndata: {}\n\n\
             event: response.output_text.delta\ndata: {}\n\n",
            json!({"response": {"model": "m"}}),
            json!({"delta": "a"}),
        )));
        let m = s.finalize().unwrap();
        assert!(m.partial);
        assert_eq!(m.tokens.output, 1);
    }
}
