//! Pluggable HTTP middleware for [`HyperHttpClient`](super::HyperHttpClient).
//!
//! The client sends every Venice request through a boxed tower service. An
//! [`HttpMiddleware`] wraps that service once per connection-pool entry, so it
//! can read the per-call context the client copied into the request
//! extensions (see [`CallContext`](super::CallContext)), add headers, record
//! traces, and so on.

use bytes::Bytes;
use http_body_util::{Empty, Full};
use tower::util::BoxCloneSyncService;

/// The boxed service the HTTP client sends requests through.
///
/// `B` is the request body type: [`Empty<Bytes>`] for GET, [`Full<Bytes>`]
/// for POST. Errors are boxed; the client reports them as
/// `"HTTP request failed: {error}"` (GET) or `"HTTP POST request failed: {error}"`.
pub type BoxHttpService<B> =
    BoxCloneSyncService<http::Request<B>, http::Response<hyper::body::Incoming>, tower::BoxError>;

/// Wraps the HTTP client's GET and POST services with caller-supplied behavior.
///
/// Both methods are called once per connection-pool entry when the client is
/// built, never per request.
pub trait HttpMiddleware: Send + Sync + std::fmt::Debug + 'static {
    /// Wrap the service used for GET requests (single-key reads, metadata,
    /// heartbeats, connection warmup).
    fn wrap_get(&self, inner: BoxHttpService<Empty<Bytes>>) -> BoxHttpService<Empty<Bytes>>;

    /// Wrap the service used for POST requests (batch get and compute).
    fn wrap_post(&self, inner: BoxHttpService<Full<Bytes>>) -> BoxHttpService<Full<Bytes>>;
}
