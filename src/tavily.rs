//! Usage metering for the Tavily API, which bills in credits per request
//! and reports them in the response body when the request asks.

use bytes::Bytes;
use serde_json::Value;

use crate::usage::{Metered, Tokens};

/// The endpoint a path names, for the ones that report credits. Usage is
/// recorded under this name, there being no model.
pub fn endpoint(path: &str) -> Option<&'static str> {
    match path {
        "search" => Some("search"),
        "extract" => Some("extract"),
        "crawl" => Some("crawl"),
        "map" => Some("map"),
        _ => None,
    }
}

/// Makes a request report its credits by setting `include_usage`.
/// Returns `None` when the body needs no change: not a JSON object, or
/// already asking. The response then carries a `usage` object the client
/// may not have asked for; it is left in.
pub fn prepare_body(body: &Bytes) -> Option<Bytes> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let obj = v.as_object()?;
    match obj.get("include_usage") {
        Some(Value::Bool(true)) => None,
        // Splice the field in before the closing brace, so every byte the
        // client sent reaches the upstream as it was.
        None if !obj.is_empty() => {
            let end = body.iter().rposition(|b| *b == b'}')?;
            let mut out = Vec::with_capacity(body.len() + 24);
            out.extend_from_slice(&body[..end]);
            out.extend_from_slice(br#","include_usage":true"#);
            out.extend_from_slice(&body[end..]);
            Some(Bytes::from(out))
        }
        _ => {
            let mut obj = obj.clone();
            obj.insert("include_usage".into(), Value::Bool(true));
            serde_json::to_vec(&Value::Object(obj))
                .ok()
                .map(Bytes::from)
        }
    }
}

pub struct TavilySniffer {
    endpoint: &'static str,
    buf: Vec<u8>,
}

impl TavilySniffer {
    pub fn new(endpoint: &'static str) -> Self {
        Self {
            endpoint,
            buf: Vec::new(),
        }
    }

    pub fn feed(&mut self, chunk: &Bytes) {
        self.buf.extend_from_slice(chunk);
    }

    pub fn finalize(self) -> Option<Metered> {
        let v: Value = serde_json::from_slice(&self.buf).ok()?;
        let usage = v.get("usage").filter(|u| u.is_object())?.clone();
        let credits = usage.get("credits").and_then(Value::as_u64)?;
        Some(Metered {
            model: self.endpoint.to_string(),
            tokens: Tokens {
                credits,
                ..Tokens::default()
            },
            usage,
            partial: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prepared(body: &str) -> Option<Value> {
        prepare_body(&Bytes::from(body.to_string())).map(|b| serde_json::from_slice(&b).unwrap())
    }

    #[test]
    fn asks_for_usage_unless_the_client_already_did() {
        let v = prepared(r#"{"query":"x"}"#).unwrap();
        assert_eq!(
            (v["query"].as_str(), v["include_usage"].as_bool()),
            (Some("x"), Some(true))
        );
        assert_eq!(prepared(r#"{"query":"x","include_usage":true}"#), None);
        assert_eq!(
            prepared(r#"{"query":"x","include_usage":false}"#).unwrap()["include_usage"],
            true
        );
        assert_eq!(prepared("{}").unwrap()["include_usage"], true);
        assert_eq!(prepared("[1]"), None);
        assert_eq!(prepared("not json"), None);
    }

    #[test]
    fn the_client_bytes_are_kept_when_the_field_is_added() {
        let body = Bytes::from_static(b"{ \"query\" : \"a  b\" }\n");
        let out = prepare_body(&body).unwrap();
        assert!(out.starts_with(b"{ \"query\" : \"a  b\" "), "{out:?}");
    }

    #[test]
    fn reads_credits_under_the_endpoint_name() {
        let mut s = TavilySniffer::new("search");
        s.feed(&Bytes::from_static(br#"{"results":[],"usage":{"cred"#));
        s.feed(&Bytes::from_static(br#"its":2},"request_id":"r"}"#));
        let m = s.finalize().unwrap();
        assert_eq!(
            (m.model.as_str(), m.tokens.credits, m.tokens.total()),
            ("search", 2, 0)
        );
        let mut s = TavilySniffer::new("search");
        s.feed(&Bytes::from_static(br#"{"results":[]}"#));
        assert!(s.finalize().is_none());
    }

    #[test]
    fn only_the_credit_reporting_endpoints_are_named() {
        assert_eq!(endpoint("search"), Some("search"));
        assert_eq!(endpoint("map"), Some("map"));
        assert_eq!(endpoint("research"), None);
        assert_eq!(endpoint("usage"), None);
    }
}
