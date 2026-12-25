//! Extension points for programs that embed clavem as a library.
//!
//! The proxy calls a [`Hooks`] implementation at fixed points of each
//! request. The `clavem` binary uses [`NoHooks`], which admits everything
//! and observes nothing. This interface is not stable yet.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::response::Response;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};

use crate::provider::Provider;
use crate::usage::Metered;

/// The routed request, before its body is read.
pub struct RequestHead<'a> {
    pub method: &'a Method,
    pub provider: &'a Arc<Provider>,
    /// The path after the provider prefix, without a leading slash.
    pub path: &'a str,
    pub query: Option<&'a str>,
    pub headers: &'a HeaderMap,
}

impl RequestHead<'_> {
    /// Whether clavem reads usage from the response to this request. A
    /// request that is not metered is forwarded and never reaches
    /// [`Hooks::record`], whatever it cost upstream.
    pub fn is_metered(&self) -> bool {
        crate::proxy::is_metered(self.provider, self.method, self.path)
    }
}

/// One metered upstream response.
pub struct UsageRecord {
    pub provider: Arc<Provider>,
    /// Name of the provider credential the request was sent with.
    pub credential: String,
    /// The path after the provider prefix.
    pub path: String,
    pub status: StatusCode,
    pub stream: bool,
    /// The upstream's `request-id` header, if it sent one.
    pub request_id: Option<String>,
    /// From receiving the request to the end of the response body.
    pub latency: Duration,
    pub metered: Metered,
}

/// What an embedder can decide or observe for each proxied request.
///
/// Calls for one request happen in the order the methods are declared.
/// Returning `Err` from `authenticate` or `authorize` sends that response
/// to the client and ends the request; nothing is sent upstream.
pub trait Hooks: Send + Sync + 'static {
    /// Carried from `authenticate` to the later calls for the same request.
    type Ctx: Send + Sync + 'static;

    /// Runs after routing and before the request body is read, so a
    /// request that is going to be refused is refused before clavem
    /// buffers anything for it.
    fn authenticate(
        &self,
        req: &RequestHead<'_>,
    ) -> impl Future<Output = Result<Self::Ctx, Response>> + Send;

    /// Runs once the body is buffered. Returns the name of the provider
    /// credential to send upstream; see [`Provider::first_credential`]
    /// for the usual choice. Naming a credential the provider does not
    /// have fails the request with a 500.
    fn authorize(
        &self,
        ctx: &Self::Ctx,
        req: &RequestHead<'_>,
        body: &Bytes,
    ) -> impl Future<Output = Result<String, Response>> + Send;

    /// Runs on the upstream's response headers before they go to the
    /// client, after hop-by-hop headers are removed.
    fn response_headers(&self, _ctx: &Self::Ctx, _headers: &mut HeaderMap) {}

    /// Runs once for each metered response, including one whose stream
    /// was cut short. It is called while the response body is being
    /// dropped, so it must not block and must not panic.
    fn record(&self, _ctx: Self::Ctx, _usage: UsageRecord) {}
}

/// Admits every request with the provider's usual credential.
pub struct NoHooks;

impl Hooks for NoHooks {
    type Ctx = ();

    async fn authenticate(&self, _req: &RequestHead<'_>) -> Result<(), Response> {
        Ok(())
    }

    async fn authorize(
        &self,
        _ctx: &(),
        req: &RequestHead<'_>,
        _body: &Bytes,
    ) -> Result<String, Response> {
        Ok(req.provider.first_credential().to_string())
    }
}

/// Lets an embedder keep its own handle on the hooks it gives the proxy.
impl<H: Hooks> Hooks for Arc<H> {
    type Ctx = H::Ctx;

    fn authenticate(
        &self,
        req: &RequestHead<'_>,
    ) -> impl Future<Output = Result<Self::Ctx, Response>> + Send {
        (**self).authenticate(req)
    }

    fn authorize(
        &self,
        ctx: &Self::Ctx,
        req: &RequestHead<'_>,
        body: &Bytes,
    ) -> impl Future<Output = Result<String, Response>> + Send {
        (**self).authorize(ctx, req, body)
    }

    fn response_headers(&self, ctx: &Self::Ctx, headers: &mut HeaderMap) {
        (**self).response_headers(ctx, headers)
    }

    fn record(&self, ctx: Self::Ctx, usage: UsageRecord) {
        (**self).record(ctx, usage)
    }
}
