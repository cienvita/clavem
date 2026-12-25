use std::collections::BTreeMap;

use bytes::Bytes;

#[derive(Debug, Default, Clone, Copy)]
pub struct Tokens {
    pub input: u64,
    pub output: u64,
    pub cache_create: u64,
    pub cache_read: u64,
}

impl Tokens {
    pub fn add(&mut self, other: &Tokens) {
        self.input += other.input;
        self.output += other.output;
        self.cache_create += other.cache_create;
        self.cache_read += other.cache_read;
    }
}

#[derive(Debug, Default)]
pub struct Totals {
    /// Keyed by `provider/model`, so the same model served by two provider
    /// instances stays separate.
    pub by_model: BTreeMap<String, Tokens>,
    pub grand: Tokens,
    pub requests: u64,
}

impl Totals {
    pub fn record(&mut self, provider: &str, model: &str, t: &Tokens) -> Tokens {
        self.by_model
            .entry(format!("{provider}/{model}"))
            .or_default()
            .add(t);
        self.grand.add(t);
        self.requests += 1;
        self.grand
    }

    pub fn print(&self) {
        if self.by_model.is_empty() {
            println!("clavem: no usage recorded");
            return;
        }
        println!("clavem totals ({} requests):", self.requests);
        println!(
            "  {:<40} {:>10} {:>10} {:>14} {:>12}",
            "provider/model", "input", "output", "cache_create", "cache_read"
        );
        for (model, t) in &self.by_model {
            println!(
                "  {:<40} {:>10} {:>10} {:>14} {:>12}",
                model, t.input, t.output, t.cache_create, t.cache_read
            );
        }
        println!(
            "  {:<40} {:>10} {:>10} {:>14} {:>12}",
            "TOTAL",
            self.grand.input,
            self.grand.output,
            self.grand.cache_create,
            self.grand.cache_read
        );
    }
}

/// Sniffs an Anthropic Messages API response, either streaming SSE or a single JSON.
pub struct Sniffer {
    is_sse: bool,
    leftover: Vec<u8>,
    json_buf: Vec<u8>,
    model: Option<String>,
    tokens: Tokens,
    /// Content deltas seen, used as a floor for output tokens when the
    /// stream ends before `message_delta` reports the real count.
    deltas: u64,
    saw_message_delta: bool,
}

impl Sniffer {
    pub fn new(content_type: &str) -> Self {
        let is_sse = content_type.contains("text/event-stream");
        Self {
            is_sse,
            leftover: Vec::new(),
            json_buf: Vec::new(),
            model: None,
            tokens: Tokens::default(),
            deltas: 0,
            saw_message_delta: false,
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

    pub fn finalize(mut self) -> Option<(String, Tokens)> {
        if !self.is_sse {
            let v: serde_json::Value = serde_json::from_slice(&self.json_buf).ok()?;
            let model = v.get("model")?.as_str()?.to_string();
            let u = v.get("usage")?;
            let t = read_usage(u);
            return Some((model, t));
        }
        // A stream that never reached message_start carried no usage.
        let model = self.model.take()?;
        // Output tokens only arrive in message_delta. A stream cut off
        // before it (an upstream error, or the client hanging up) is
        // recorded with at least one output token per content delta seen,
        // which is a lower bound on what upstream billed.
        if !self.saw_message_delta {
            self.tokens.output = self.tokens.output.max(self.deltas);
        }
        Some((model, self.tokens))
    }

    fn process_event(&mut self, raw: &[u8]) {
        let s = match std::str::from_utf8(raw) {
            Ok(s) => s,
            Err(_) => return,
        };
        let mut event: Option<&str> = None;
        let mut data: Option<&str> = None;
        for line in s.lines() {
            if let Some(v) = line.strip_prefix("event:") {
                event = Some(v.trim());
            } else if let Some(v) = line.strip_prefix("data:") {
                data = Some(v.trim_start());
            }
        }
        let (Some(event), Some(data)) = (event, data) else {
            return;
        };
        let json: serde_json::Value = match serde_json::from_str(data) {
            Ok(v) => v,
            Err(_) => return,
        };
        match event {
            "message_start" => {
                if let Some(m) = json.pointer("/message/model").and_then(|v| v.as_str()) {
                    self.model = Some(m.to_string());
                }
                if let Some(u) = json.pointer("/message/usage") {
                    let t = read_usage(u);
                    self.tokens = t;
                }
            }
            "content_block_delta" => self.deltas += 1,
            "message_delta" => {
                self.saw_message_delta = true;
                if let Some(u) = json.pointer("/usage") {
                    let t = read_usage(u);
                    if t.input > 0 {
                        self.tokens.input = t.input;
                    }
                    if t.cache_create > 0 {
                        self.tokens.cache_create = t.cache_create;
                    }
                    if t.cache_read > 0 {
                        self.tokens.cache_read = t.cache_read;
                    }
                    self.tokens.output = t.output;
                }
            }
            _ => {}
        }
    }
}

fn read_usage(v: &serde_json::Value) -> Tokens {
    Tokens {
        input: v.get("input_tokens").and_then(|x| x.as_u64()).unwrap_or(0),
        output: v.get("output_tokens").and_then(|x| x.as_u64()).unwrap_or(0),
        cache_create: v
            .get("cache_creation_input_tokens")
            .and_then(|x| x.as_u64())
            .unwrap_or(0),
        cache_read: v
            .get("cache_read_input_tokens")
            .and_then(|x| x.as_u64())
            .unwrap_or(0),
    }
}

fn find_event_boundary(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some(i + 2);
        }
        if i + 3 < buf.len() && &buf[i..i + 4] == b"\r\n\r\n" {
            return Some(i + 4);
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn sse(events: &[(&str, Value)]) -> Bytes {
        let mut s = String::new();
        for (e, d) in events {
            s.push_str(&format!("event: {e}\ndata: {d}\n\n"));
        }
        Bytes::from(s)
    }

    #[test]
    fn stream_cut_before_message_delta_counts_deltas() {
        let mut s = Sniffer::new("text/event-stream");
        s.feed(&sse(&[
            (
                "message_start",
                json!({"message": {"model": "m", "usage": {"input_tokens": 12, "output_tokens": 1}}}),
            ),
            ("content_block_delta", json!({"delta": {"text": "a"}})),
            ("content_block_delta", json!({"delta": {"text": "b"}})),
            ("content_block_delta", json!({"delta": {"text": "c"}})),
        ]));
        let (model, t) = s.finalize().unwrap();
        assert_eq!(model, "m");
        assert_eq!((t.input, t.output), (12, 3));
    }

    #[test]
    fn complete_stream_uses_reported_output() {
        let mut s = Sniffer::new("text/event-stream");
        s.feed(&sse(&[
            (
                "message_start",
                json!({"message": {"model": "m", "usage": {"input_tokens": 1, "output_tokens": 1}}}),
            ),
            ("content_block_delta", json!({"delta": {"text": "a"}})),
            ("content_block_delta", json!({"delta": {"text": "b"}})),
            ("message_delta", json!({"usage": {"output_tokens": 1}})),
        ]));
        let (_, t) = s.finalize().unwrap();
        assert_eq!(t.output, 1);
    }

    #[test]
    fn stream_without_message_start_records_nothing() {
        let mut s = Sniffer::new("text/event-stream");
        s.feed(&sse(&[("ping", json!({}))]));
        assert!(s.finalize().is_none());
    }
}
