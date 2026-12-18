//! HTTP transport for Venice storage, metadata and health-check requests.
//!
//! [`HyperHttpClient`] is the [`TransportClient`] that sends requests to
//! fully-qualified `http://` / `https://` URLs over pooled HTTP/2 or HTTP/1.1
//! connections, as chosen by its [`HttpProtocol`]. Service-name addressed
//! requests (cluster discovery, metadata) go through transports created by a
//! [`ServiceTransportFactory`](crate::transport::ServiceTransportFactory).
//!
//! # Architecture
//!
//! ```text
//! TransportClient (trait)
//!   ├─ HyperHttpClient — direct HTTP/HTTPS requests via hyper
//!   └─ service transports — created per service name by a ServiceTransportFactory
//! ```
//!
//! # Java Implementation Reference
//!
//! Based on:
//! - `com.linkedin.venice.client.store.transport.TransportClient`
//! - `com.linkedin.venice.client.store.transport.D2TransportClient` (response handling)

use crate::error::{VeniceError, VeniceResult};
use crate::meta::types::INVALID_VALUE_SCHEMA_ID;
use crate::transport::types::{CompressionStrategy, TransportClientResponse};
use crate::transport::{BoxHttpService, CallContext, HttpMiddleware};
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full, LengthLimitError, Limited};
use hyper::Request;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tower::ServiceExt;
use tower::util::BoxCloneSyncService;

// Re-import TransportClient trait for implementation
use super::types::TransportClient;

/// Classify an HTTP status code, returning an error for non-success responses.
///
/// - 404 → [`VeniceError::KeyNotFound`]
/// - 429 → [`VeniceError::RateExceeded`]
/// - Other non-2xx → [`VeniceError::HttpStatus`] carrying `request_path`
/// - 2xx → `Ok(())`
///
/// Shared with service transports so every transport classifies responses the same way.
#[doc(hidden)]
pub fn check_http_status(status: hyper::StatusCode, request_path: &str) -> VeniceResult<()> {
    if status == hyper::StatusCode::NOT_FOUND {
        return Err(VeniceError::KeyNotFound);
    }
    if status == hyper::StatusCode::TOO_MANY_REQUESTS {
        return Err(VeniceError::RateExceeded);
    }
    if !status.is_success() {
        return Err(VeniceError::HttpStatus {
            status: status.as_u16(),
            request_path: request_path.to_string(),
        });
    }
    Ok(())
}

/// Extract Venice-specific response headers from an HTTP response.
///
/// Parses `X-VENICE-SCHEMA-ID` and `X-VENICE-COMPRESSION-STRATEGY` headers. A missing schema id
/// gives `INVALID_VALUE_SCHEMA_ID`, and a missing compression strategy means the body is not
/// compressed. A header that is present but does not parse fails the response: a schema id that
/// is not an integer would otherwise give a successful read with no usable schema, and a
/// compression strategy this client does not know would return still compressed bytes as a
/// successful read.
///
/// Mirrors `R2TransportClientCallback.onSuccess()` in the Java fast client, where
/// `Integer.parseInt(schemaIdHeader)` and
/// `CompressionStrategy.valueOf(Integer.parseInt(compressionHeader))` throw on such values.
#[doc(hidden)]
pub fn parse_venice_headers(
    headers: &hyper::HeaderMap,
) -> VeniceResult<(i32, CompressionStrategy)> {
    // Java: if (schemaIdHeader != null) { schemaId = Integer.parseInt(schemaIdHeader); }
    let schema_id = match headers.get("X-VENICE-SCHEMA-ID") {
        None => INVALID_VALUE_SCHEMA_ID,
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|s| s.parse::<i32>().ok())
            .ok_or_else(|| {
                VeniceError::TransportError(anyhow::anyhow!(
                    "the X-VENICE-SCHEMA-ID response header {v:?} is not a schema id"
                ))
            })?,
    };

    // Java: compressionStrategy = CompressionStrategy.valueOf(parseInt(compressionHeader))
    let compression_strategy = match headers.get("X-VENICE-COMPRESSION-STRATEGY") {
        None => CompressionStrategy::NoOp,
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|s| s.parse::<i32>().ok())
            .and_then(CompressionStrategy::from_i32)
            .ok_or_else(|| {
                VeniceError::TransportError(anyhow::anyhow!(
                    "the X-VENICE-COMPRESSION-STRATEGY response header {v:?} is not a \
                     compression strategy this client knows"
                ))
            })?,
    };

    Ok((schema_id, compression_strategy))
}

/// GET service type stored in the pool: the hyper client, boxed, optionally
/// wrapped by an [`HttpMiddleware`].
type GetService = BoxHttpService<Empty<Bytes>>;

/// POST service type stored in the pool. See [`GetService`].
type PostService = BoxHttpService<Full<Bytes>>;

/// Raise hyper's default 64 KiB flow-control windows so large responses do
/// not pause for WINDOW_UPDATE frames mid-body. Both must be raised together:
/// the stream window caps each response and the connection window is the
/// outer cap across all concurrent streams. This matches the Java R2/Netty
/// h2 path's 8 MiB effective initial stream window for the benchmark config.
const H2_INITIAL_WINDOW: u32 = 8 * 1024 * 1024;

/// Match Java R2/Netty's default `http.maxHeaderSize`.
const H2_MAX_HEADER_LIST_SIZE: u32 = 8 * 1024;

/// Rust-specific receive-frame tuning for batch_get payloads.
///
/// Java R2/Netty does not advertise a larger `SETTINGS_MAX_FRAME_SIZE`, but
/// local TLS/h2 repros over the original gdoc Small/Medium/Large batch matrix
/// show hyper/h2 is highly DATA-frame-count sensitive: the ~100 KiB Medium
/// batch response drops roughly in half when it can arrive in one frame, and
/// the ~10 MiB Large response benefits from being split into a few frames
/// rather than hundreds. This is intentionally a Rust implementation fix, not
/// a Java-parity setting.
const H2_MAX_FRAME_SIZE: u32 = 4 * 1024 * 1024;

/// Default for [`HttpClientOptions::max_response_size`], the most bytes one
/// response body may hold.
///
/// Java's fast client has no limit of its own: the R2 client the application
/// passes in (`ClientConfig.setR2Client`) applies its `http.maxResponseSize`,
/// which R2 defaults to 2 MiB. 32,000,000 bytes leaves room for large batch-get
/// and compute responses.
pub const DEFAULT_MAX_RESPONSE_SIZE: usize = 32_000_000;

/// Keep used h2 connections alive through sparse traffic gaps. Entries that
/// adaptive least-loaded selection never touches do not establish a connection
/// and therefore do not send pings.
const H2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Timeout for h2 keep-alive ping acknowledgements.
const H2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// The HTTP version a [`HyperHttpClient`] speaks.
///
/// An open-source Venice server speaks HTTP/2 only over TLS (it refuses to
/// enable HTTP/2 without SSL), so a plaintext deployment such as the
/// open-source quickstart speaks HTTP/1.1. [`Auto`](Self::Auto) reaches both;
/// [`Http2`](Self::Http2) needs a server that speaks HTTP/2 on every
/// connection, plaintext ones included.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum HttpProtocol {
    /// HTTP/2 only. Over TLS the client offers ALPN `h2`; over plaintext it
    /// speaks HTTP/2 with prior knowledge (h2c). A server that does not speak
    /// HTTP/2 cannot be reached.
    Http2,
    /// HTTP/1.1 only. Over TLS no ALPN protocol is offered, so the server
    /// answers in HTTP/1.1.
    Http1,
    /// HTTP/2 when a TLS server negotiates it, HTTP/1.1 otherwise. Over TLS
    /// the client offers ALPN `h2` and `http/1.1` and uses what the server
    /// selects, HTTP/1.1 if it selects nothing; over plaintext it speaks
    /// HTTP/1.1.
    #[default]
    Auto,
}

/// Default for [`HttpClientOptions::http1_max_idle_connections_per_host`].
///
/// HTTP/1.1 carries one request at a time per connection, so a pool entry
/// opens a connection for every request that finds no idle one, and keeps
/// each connection once its request completes, including ones opened for a
/// request that was served by a connection freed in the meantime. Without a
/// cap a burst therefore leaves more connections open than it ever used at
/// once. 32 idle connections let an entry carry 32 concurrent requests to a
/// server without reconnecting, and with the default four GET and four POST
/// entries keep at most 256 idle connections per server, about the 200
/// connections per host that Java's R2 client pools over HTTP/1.1
/// (`HttpClientFactory.DEFAULT_POOL_SIZE`).
///
/// It does not apply to [`HttpProtocol::Http2`], which shares one connection
/// per server and pool entry.
pub const DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST: usize = 32;

/// Build the HTTPS connector used by GET and POST clients, offering the ALPN
/// protocols `protocol` calls for.
fn build_https_connector(
    mut tls_config: rustls::ClientConfig,
    protocol: HttpProtocol,
) -> hyper_rustls::HttpsConnector<HttpConnector> {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    // The Java SUT bench path uses R2/Netty, whose HttpClientFactory defaults
    // http.tcpNoDelay=true. Keep Rust aligned so small writes are not coalesced.
    http.set_nodelay(true);
    // hyper-rustls sets ALPN from the protocols enabled below, and panics if
    // the configuration already lists some.
    tls_config.alpn_protocols.clear();
    let builder = HttpsConnectorBuilder::new()
        .with_tls_config(tls_config)
        .https_or_http();
    match protocol {
        HttpProtocol::Http2 => builder.enable_http2().wrap_connector(http),
        HttpProtocol::Http1 => builder.enable_http1().wrap_connector(http),
        HttpProtocol::Auto => builder.enable_all_versions().wrap_connector(http),
    }
}

/// One pool entry: a hyper client plus the number of requests currently in
/// flight on it. The in-flight count drives [`least_loaded_index`] — see
/// that function for why this replaces plain round-robin.
struct PoolEntry<C> {
    client: C,
    in_flight: AtomicUsize,
}

/// Pick the index of the pool entry with the fewest in-flight requests,
/// breaking ties toward the lowest index.
///
/// Replaces round-robin (which always cycles through every entry
/// regardless of demand) with demand-driven selection:
///
/// - Under sparse/sequential traffic, every entry's count returns to 0
///   between requests, so index 0 wins every tie — entries 1..N are never
///   selected, so their connections are never established. A round-robin
///   selector would touch all N entries even for one request every few
///   seconds, paying N independent TCP+TLS+H2 handshakes for a pool that
///   never carries enough concurrency to benefit from having more than one
///   connection (see `designs/batch-get-perf-tuning.md`'s "does N=4 cost
///   anything for non-concurrent traffic?" entry).
/// - Under genuine concurrent load, an entry with requests already in
///   flight gets passed over for an idle one, so the pool naturally
///   spreads across as many entries as the actual concurrency calls for —
///   up to all N under enough sustained load, same as round-robin would,
///   but never more than the traffic shape actually needs.
///
/// O(N) scan; N is capped at [`MAX_HYPER_CLIENT_POOL_SIZE`] (32), so this is
/// a handful of relaxed atomic loads per request, not a contended data
/// structure.
fn least_loaded_index<C>(pool: &[PoolEntry<C>]) -> usize {
    pool.iter()
        .enumerate()
        .min_by_key(|(_, entry)| entry.in_flight.load(Ordering::Relaxed))
        .map(|(i, _)| i)
        .expect("pool is non-empty — validated 1..=MAX_HYPER_CLIENT_POOL_SIZE at construction")
}

/// Atomically pick and acquire the least-loaded pool entry.
///
/// The compare-exchange closes a race in a plain "scan then increment" selector:
/// when many request tasks start at once, they can all observe the same all-zero
/// snapshot and stampede onto entry 0. Retrying when the chosen counter changed
/// makes the burst spread 0,1,2,3 while preserving the sparse-traffic behavior
/// where all-zero ties reuse entry 0 instead of warming the whole pool.
fn acquire_least_loaded_client<C: Clone>(pool: &[PoolEntry<C>]) -> (C, InFlightGuard<'_>) {
    loop {
        let index = least_loaded_index(pool);
        let entry = &pool[index];
        let observed = entry.in_flight.load(Ordering::Relaxed);
        if entry
            .in_flight
            .compare_exchange(observed, observed + 1, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return (
                entry.client.clone(),
                InFlightGuard {
                    counter: &entry.in_flight,
                },
            );
        }
        std::hint::spin_loop();
    }
}

/// RAII in-flight tracker: increments on acquire, decrements on drop.
/// Held across the full request — including the `tokio::time::timeout`
/// wrapper — so a timed-out or errored request still releases its slot;
/// `Drop` runs on cancellation exactly like it does on a normal return.
struct InFlightGuard<'a> {
    counter: &'a AtomicUsize,
}

impl<'a> InFlightGuard<'a> {
    #[cfg(test)]
    fn acquire(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self { counter }
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Acquire `entry` itself, counting the request in flight on it.
fn acquire_client<C: Clone>(entry: &PoolEntry<C>) -> (C, InFlightGuard<'_>) {
    entry.in_flight.fetch_add(1, Ordering::Relaxed);
    (
        entry.client.clone(),
        InFlightGuard {
            counter: &entry.in_flight,
        },
    )
}

/// Which entry of a pool a request goes through.
#[derive(Clone, Copy, Debug)]
enum PoolEntryChoice {
    /// The entry with the fewest requests in flight, as for every read.
    LeastLoaded,
    /// The first entry, which reads use whenever no entry is busy.
    First,
}

/// Default number of parallel hyper Clients backing single-get (HTTP GET). Each
/// hyper-util `Client` multiplexes all of its requests onto a single h2
/// connection per host, with one tokio task driving that connection. Under
/// load the connection task becomes a serialization bottleneck — TLS decrypt,
/// h2 frame parse, and stream wakes all run on it — and the request task can
/// wait many ms before being polled even though response HEADERS are ready.
///
/// Holding `N` independent `Client`s spreads the work across `N` connection
/// tasks so the per-connection backlog is `1/N` of the total request rate.
/// Adaptive least-loaded selection spreads only when there is real concurrent
/// demand, while sparse traffic reuses the first warm connection.
///
/// `N = 4` is the empirical default for single-get; tune via
/// [`ClientConfig::get_client_pool_size`](crate::config::ClientConfig::get_client_pool_size).
///
/// Over HTTP/1.1 (see [`HttpProtocol`]) an entry is still one independent
/// hyper `Client`, but its connection pool holds one connection per request in
/// flight to a server, since HTTP/1.1 carries one request at a time per
/// connection. Requests spread across entries the same way; each entry keeps
/// up to [`HttpClientOptions::http1_max_idle_connections_per_host`] idle
/// connections per server between requests and closes the rest.
pub const DEFAULT_GET_CLIENT_POOL_SIZE: usize = 4;

/// Default number of parallel hyper Clients backing batch-get (HTTP POST).
///
/// Previously pinned to `1` on the theory that batch-get fans out 10 h2
/// streams per request (10 keys → 10 routes), so spreading across
/// connections would fragment multiplexing. `designs/batch-get-perf-tuning.md`'s
/// 2026-06-25 topology correction established that the benchmark store has
/// `partitionCount = 1`, so batch-get is actually **one** h2 stream per
/// logical request — the same shape as GET. Request-rate-bound workloads
/// benefit from spreading, not concentration, so POST should use the same
/// fix as GET. Re-tested locally under the corrected topology and the
/// original gdoc Small/Medium/Large response-size matrix (TLS, warmup,
/// alternating order — see that doc's 2026-06-30 entries): `N = 4`
/// materially beats `N = 1` for Small and Medium, stays close to best for
/// Large, and avoids overfitting to a noisy single-size run.
///
/// `N = 4` matches [`DEFAULT_GET_CLIENT_POOL_SIZE`] — POST and GET are no
/// longer opposite optima now that the stream-count premise is corrected.
///
/// Trade-off worth knowing: under real concurrent load, extra pool entries
/// establish extra TCP+TLS+H2 connections. Under sparse/sequential traffic,
/// adaptive least-loaded selection keeps reusing the first warm entry instead
/// of round-robin warming all entries, and h2 keep-alive keeps used
/// connections from being reaped through idle gaps.
/// Tune via [`ClientConfig::post_client_pool_size`](crate::config::ClientConfig::post_client_pool_size).
///
/// Over HTTP/1.1 an entry holds one connection per request in flight to a
/// server, as described for [`DEFAULT_GET_CLIENT_POOL_SIZE`].
pub const DEFAULT_POST_CLIENT_POOL_SIZE: usize = 4;

/// Soft cap on configurable GET/POST pool sizes. Each pool entry owns its own
/// hyper connection pool and tokio connection task, so a misconfigured value
/// like `1000` would silently allocate that many tasks. `32` is ~8× the
/// validated default and well past the point of diminishing returns on
/// connection-task contention; configured values above this are rejected at
/// startup to catch typos. Raise here if real tuning ever needs more.
pub const MAX_HYPER_CLIENT_POOL_SIZE: usize = 32;

/// HTTP client used for Venice storage reads, health checks and connection warmup.
///
/// Concrete [`TransportClient`] backed by a pool of hyper clients speaking the
/// configured [`HttpProtocol`], with TLS via rustls. Handles fully-qualified
/// `http://` and `https://` URLs; `https://` requires a TLS configuration.
/// Service-name addressed requests go through transports created by a
/// [`ServiceTransportFactory`](crate::transport::ServiceTransportFactory).
///
/// Every request carries the per-call [`CallContext`] in its extensions and
/// passes through the optional [`HttpMiddleware`].
///
/// Each response body is read into memory and may hold at most
/// [`HttpClientOptions::max_response_size`] bytes, 32,000,000 by default; a
/// larger one fails its request with [`VeniceError::TransportError`].
///
/// [`warm_up`](TransportClient::warm_up) opens a replica's connections in the
/// first GET and POST pool entries, the ones reads use whenever no entry is
/// busy.
pub struct HyperHttpClient {
    /// Pool of independent GET clients. Each entry has its own hyper
    /// connection pool and connection task; a request picks the
    /// least-loaded entry via [`least_loaded_index`] and clones it (Arc
    /// bump).
    get_clients: Vec<PoolEntry<GetService>>,
    /// Pool of independent POST clients. Same shape as `get_clients`. Two
    /// pools are needed because hyper's `Client` is generic over the body
    /// type (`Empty<Bytes>` for GET vs `Full<Bytes>` for POST).
    post_clients: Vec<PoolEntry<PostService>>,
    /// Per-request timeout applied to both GET and POST via `tokio::time::timeout`.
    ///
    /// Equivalent to Java's R2 `http.requestTimeout`. Enforced by wrapping the
    /// `oneshot().await` + response-read sequence so a hung server cannot block
    /// callers indefinitely.
    request_timeout: Duration,
    /// The HTTP version the pooled clients speak.
    protocol: HttpProtocol,
    /// Whether the caller supplied a TLS configuration. Without one,
    /// `https://` requests fail before connecting (see [`Self::require_tls`]).
    tls_configured: bool,
    /// The most bytes one response body may hold
    /// ([`HttpClientOptions::max_response_size`]).
    max_response_size: usize,
}

/// Options for [`HyperHttpClient::with_options`].
///
/// Start from [`HttpClientOptions::default`] and set the fields that differ:
///
/// ```
/// use venice_client::transport::{HttpClientOptions, HttpProtocol, HyperHttpClient};
///
/// let mut options = HttpClientOptions::default();
/// options.protocol = HttpProtocol::Http1;
/// let client = HyperHttpClient::with_options(options)?;
/// assert_eq!(client.protocol(), HttpProtocol::Http1);
/// # Ok::<(), venice_client::VeniceError>(())
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct HttpClientOptions {
    /// TLS configuration for `https://` requests: certificates, roots and
    /// client authentication. Its ALPN protocols are replaced by the ones
    /// [`protocol`](Self::protocol) calls for. Without one, `https://`
    /// requests fail with an error naming this option; plain `http://` works.
    pub tls_config: Option<rustls::ClientConfig>,
    /// Per-request timeout for GET and POST. Must be greater than zero.
    /// Default
    /// [`DEFAULT_REQUEST_TIMEOUT`](crate::config::client_config::DEFAULT_REQUEST_TIMEOUT).
    pub request_timeout: Duration,
    /// Number of GET clients. Default [`DEFAULT_GET_CLIENT_POOL_SIZE`].
    pub get_pool_size: usize,
    /// Number of POST clients. Default [`DEFAULT_POST_CLIENT_POOL_SIZE`].
    pub post_pool_size: usize,
    /// The HTTP version to speak. Default [`HttpProtocol::Auto`].
    pub protocol: HttpProtocol,
    /// Most idle HTTP/1.1 connections each pool entry keeps per server; the
    /// rest are closed once their request completes. Must be at least 1.
    /// Default [`DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST`].
    ///
    /// Keep it at or above the number of requests an entry carries to one
    /// server at once: below that, connections closed after one request are
    /// needed again at once, and every such request opens a new connection.
    ///
    /// Not applied with [`HttpProtocol::Http2`], where each entry shares one
    /// connection per server; under [`HttpProtocol::Auto`] it covers the
    /// connections that end up on HTTP/1.1.
    pub http1_max_idle_connections_per_host: usize,
    /// The most bytes one response body may hold. Each body is read into
    /// memory before it is decoded, so this bounds what a single response can
    /// allocate; a larger body fails its request with a transport error. Must
    /// be greater than zero. Default [`DEFAULT_MAX_RESPONSE_SIZE`].
    ///
    /// Java takes this limit from the R2 client the application passes in, its
    /// `http.maxResponseSize`.
    pub max_response_size: usize,
    /// Middleware wrapping every pooled GET and POST service.
    pub middleware: Option<Arc<dyn HttpMiddleware>>,
}

impl Default for HttpClientOptions {
    fn default() -> Self {
        Self {
            tls_config: None,
            request_timeout: crate::config::client_config::DEFAULT_REQUEST_TIMEOUT,
            get_pool_size: DEFAULT_GET_CLIENT_POOL_SIZE,
            post_pool_size: DEFAULT_POST_CLIENT_POOL_SIZE,
            protocol: HttpProtocol::default(),
            http1_max_idle_connections_per_host: DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST,
            max_response_size: DEFAULT_MAX_RESPONSE_SIZE,
            middleware: None,
        }
    }
}

impl std::fmt::Debug for HttpClientOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpClientOptions")
            .field("tls_config", &self.tls_config.is_some())
            .field("request_timeout", &self.request_timeout)
            .field("get_pool_size", &self.get_pool_size)
            .field("post_pool_size", &self.post_pool_size)
            .field("protocol", &self.protocol)
            .field("max_response_size", &self.max_response_size)
            .field(
                "http1_max_idle_connections_per_host",
                &self.http1_max_idle_connections_per_host,
            )
            .field("middleware", &self.middleware.is_some())
            .finish()
    }
}

/// Build one hyper client speaking `protocol`, with the shared h2 tuning,
/// boxed for the pool.
fn build_pool_service<B>(
    tls_config: rustls::ClientConfig,
    protocol: HttpProtocol,
    http1_max_idle_connections_per_host: usize,
) -> BoxHttpService<B>
where
    B: hyper::body::Body + Send + Unpin + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let https = build_https_connector(tls_config, protocol);
    let mut builder = Client::builder(TokioExecutor::new());
    // The h2 settings take effect only on connections that speak HTTP/2.
    builder
        .timer(TokioTimer::new())
        .http2_initial_stream_window_size(H2_INITIAL_WINDOW)
        .http2_initial_connection_window_size(H2_INITIAL_WINDOW)
        .http2_max_header_list_size(H2_MAX_HEADER_LIST_SIZE)
        .http2_max_frame_size(H2_MAX_FRAME_SIZE)
        .http2_keep_alive_interval(H2_KEEP_ALIVE_INTERVAL)
        .http2_keep_alive_timeout(H2_KEEP_ALIVE_TIMEOUT)
        .http2_keep_alive_while_idle(true);
    match protocol {
        HttpProtocol::Http2 => {
            builder.http2_only(true);
        }
        // hyper-util opens a new connection whenever no idle one is free and
        // by default keeps every one of them once its request completes. A
        // shared HTTP/2 connection counts as one, so the cap leaves it alone.
        HttpProtocol::Http1 | HttpProtocol::Auto => {
            builder.pool_max_idle_per_host(http1_max_idle_connections_per_host);
        }
    }
    let client = builder.build::<_, B>(https);
    BoxCloneSyncService::new(
        client.map_err(|e: hyper_util::client::legacy::Error| -> tower::BoxError { Box::new(e) }),
    )
}

impl HyperHttpClient {
    /// Build a parallel pool of hyper clients (GET + POST) as `options`
    /// describe, using `tls_config` for `https://` connections.
    ///
    /// Two separate clients are needed because hyper's `Client` is generic over
    /// the body type (`Empty<Bytes>` for GET vs `Full<Bytes>` for POST), and the
    /// middleware carries that type through — there's no single client that
    /// can accept both. Each connector is also consumed by `Client::builder().build()`,
    /// so TLS config is cloned once per pool entry (cheap — it's just config
    /// data, not connections).
    ///
    /// `get_pool_size` and `post_pool_size` size the GET and POST pools
    /// respectively. Each pool entry has its own hyper connection pool, which
    /// under HTTP/2 means one independent h2 connection per host per entry. Both
    /// GET and POST are request-rate-bound (one h2 stream per logical request —
    /// see [`DEFAULT_POST_CLIENT_POOL_SIZE`] for why POST used to be treated
    /// differently) and benefit from spreading across connection tasks. Defaults are
    /// [`DEFAULT_GET_CLIENT_POOL_SIZE`] and [`DEFAULT_POST_CLIENT_POOL_SIZE`].
    fn build_client(
        tls_config: rustls::ClientConfig,
        tls_configured: bool,
        options: &HttpClientOptions,
    ) -> Self {
        // Least-loaded selection (see `least_loaded_index`) means a pool
        // entry that the traffic shape doesn't need stays untouched
        // indefinitely — no requests, so no PING traffic of its own to keep
        // it alive once it's used at least once. For whichever entries *are*
        // in use, keep pinging through idle gaps so a load balancer or NAT
        // doesn't reap the connection between sparse requests, which would
        // otherwise turn into a repeated handshake tax instead of a one-time
        // one. 30s keeps well inside typical cloud idle-connection timeouts
        // (commonly 60s+); H2_KEEP_ALIVE_TIMEOUT is tight enough to detect
        // a truly dead peer without false-closing on transient latency.
        let middleware = options.middleware.as_deref();
        let protocol = options.protocol;
        let max_idle = options.http1_max_idle_connections_per_host;

        let get_clients: Vec<PoolEntry<GetService>> = (0..options.get_pool_size)
            .map(|_| {
                let service =
                    build_pool_service::<Empty<Bytes>>(tls_config.clone(), protocol, max_idle);
                let client = match middleware {
                    Some(middleware) => middleware.wrap_get(service),
                    None => service,
                };
                PoolEntry {
                    client,
                    in_flight: AtomicUsize::new(0),
                }
            })
            .collect();

        let post_clients: Vec<PoolEntry<PostService>> = (0..options.post_pool_size)
            .map(|_| {
                let service =
                    build_pool_service::<Full<Bytes>>(tls_config.clone(), protocol, max_idle);
                let client = match middleware {
                    Some(middleware) => middleware.wrap_post(service),
                    None => service,
                };
                PoolEntry {
                    client,
                    in_flight: AtomicUsize::new(0),
                }
            })
            .collect();

        Self {
            get_clients,
            post_clients,
            request_timeout: options.request_timeout,
            protocol,
            tls_configured,
            max_response_size: options.max_response_size,
        }
    }

    /// Pick a GET client, returning a clone (a boxed-service clone over hyper's
    /// shared pool — cheap) plus the already-acquired in-flight guard.
    #[inline]
    fn next_get_client(&self, choice: PoolEntryChoice) -> (GetService, InFlightGuard<'_>) {
        match choice {
            PoolEntryChoice::LeastLoaded => acquire_least_loaded_client(&self.get_clients),
            PoolEntryChoice::First => acquire_client(&self.get_clients[0]),
        }
    }

    /// Pick a POST client. Same shape as [`Self::next_get_client`].
    #[inline]
    fn next_post_client(&self, choice: PoolEntryChoice) -> (PostService, InFlightGuard<'_>) {
        match choice {
            PoolEntryChoice::LeastLoaded => acquire_least_loaded_client(&self.post_clients),
            PoolEntryChoice::First => acquire_client(&self.post_clients[0]),
        }
    }

    /// Create a `HyperHttpClient` from `options`.
    ///
    /// See [`DEFAULT_GET_CLIENT_POOL_SIZE`] / [`DEFAULT_POST_CLIENT_POOL_SIZE`]
    /// for the default pool-size rationale and [`HttpProtocol`] for the
    /// protocols.
    ///
    /// # Errors
    /// Returns [`VeniceError::TransportError`] if either pool size is outside
    /// `1..=`[`MAX_HYPER_CLIENT_POOL_SIZE`] (an empty pool would make client
    /// selection impossible; an oversized pool is almost always a config typo),
    /// `http1_max_idle_connections_per_host` is 0, `request_timeout` is zero
    /// (every request would fail at once with [`VeniceError::Timeout`]), or
    /// `max_response_size` is zero (every response with a body would fail).
    pub fn with_options(options: HttpClientOptions) -> VeniceResult<Self> {
        let (get_pool_size, post_pool_size) = (options.get_pool_size, options.post_pool_size);
        let allowed = 1..=MAX_HYPER_CLIENT_POOL_SIZE;
        if !allowed.contains(&get_pool_size) || !allowed.contains(&post_pool_size) {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "HyperHttpClient pool sizes must be in 1..={MAX_HYPER_CLIENT_POOL_SIZE} (got get={get_pool_size}, post={post_pool_size})"
            )));
        }
        // hyper-util turns connection pooling off entirely at 0, HTTP/2
        // connection sharing included.
        if options.http1_max_idle_connections_per_host == 0 {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "http1_max_idle_connections_per_host must be at least 1"
            )));
        }
        if options.request_timeout.is_zero() {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "request_timeout must be greater than zero"
            )));
        }
        // A zero limit would fail every response that has a body.
        if options.max_response_size == 0 {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "max_response_size must be greater than zero"
            )));
        }
        let tls_configured = options.tls_config.is_some();
        let tls_config = match &options.tls_config {
            Some(tls_config) => tls_config.clone(),
            None => default_tls_config()?,
        };
        Ok(Self::build_client(tls_config, tls_configured, &options))
    }

    /// Create an HTTP/2-only ([`HttpProtocol::Http2`]) `HyperHttpClient` with
    /// the given TLS configuration, per-request timeout, and GET/POST pool
    /// sizes. [`with_options`](Self::with_options) chooses the protocol and the
    /// remaining settings.
    ///
    /// The caller resolves certificates and client authentication into
    /// `tls_config`.
    ///
    /// # Errors
    /// Returns [`VeniceError::TransportError`] if either pool size is outside
    /// `1..=`[`MAX_HYPER_CLIENT_POOL_SIZE`] or `request_timeout` is zero.
    pub fn new(
        tls_config: rustls::ClientConfig,
        request_timeout: Duration,
        get_pool_size: usize,
        post_pool_size: usize,
    ) -> VeniceResult<Self> {
        Self::new_with_middleware(
            tls_config,
            request_timeout,
            get_pool_size,
            post_pool_size,
            None,
        )
    }

    /// Like [`new`](Self::new), but every pooled GET and POST service is
    /// wrapped by `middleware` (see [`HttpMiddleware`]).
    pub fn new_with_middleware(
        tls_config: rustls::ClientConfig,
        request_timeout: Duration,
        get_pool_size: usize,
        post_pool_size: usize,
        middleware: Option<Arc<dyn HttpMiddleware>>,
    ) -> VeniceResult<Self> {
        Self::with_options(HttpClientOptions {
            tls_config: Some(tls_config),
            request_timeout,
            get_pool_size,
            post_pool_size,
            protocol: HttpProtocol::Http2,
            middleware,
            ..HttpClientOptions::default()
        })
    }

    /// Create a plain HTTP/2 client with no TLS configuration — for unit tests only.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn new_insecure() -> Self {
        // Unit tests don't exercise the timeout path; pick a value that won't
        // interfere with fast in-process test flows.
        Self::new_insecure_with_timeout(Duration::from_secs(30))
    }

    /// Test-only constructor with a configurable per-request timeout.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn new_insecure_with_timeout(request_timeout: Duration) -> Self {
        Self::with_options(HttpClientOptions {
            request_timeout,
            protocol: HttpProtocol::Http2,
            ..HttpClientOptions::default()
        })
        .expect("default HTTP client options are valid")
    }

    /// The HTTP version this client speaks.
    pub fn protocol(&self) -> HttpProtocol {
        self.protocol
    }

    /// Fail an `https://` request up front when there is no TLS configuration
    /// to make it with, rather than with a certificate error from the handshake.
    fn require_tls(&self, uri: &hyper::Uri) -> VeniceResult<()> {
        if self.tls_configured || uri.scheme() != Some(&hyper::http::uri::Scheme::HTTPS) {
            return Ok(());
        }
        Err(VeniceError::ConfigError(format!(
            "cannot send a request to https://{}: the HTTP client has no TLS configuration. \
             Set one with ClientConfigBuilder::tls_config (or HttpClientOptions::tls_config).",
            uri.authority().map_or("", |authority| authority.as_str())
        )))
    }
}

/// The *ring* crypto provider, which this crate builds its TLS configurations
/// with (rustls is compiled with the `ring` feature only).
///
/// rustls 0.23.48 deprecates `rustls::crypto::ring::default_provider` because
/// ring has no post-quantum key exchange. The provider still works, so the
/// deprecation is allowed here rather than at every call site.
#[allow(deprecated)]
pub(crate) fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// TLS configuration the HTTP client's connectors are built with when the
/// caller supplies none: an empty root store and no client authentication.
/// [`HyperHttpClient::require_tls`] keeps `https://` requests from reaching it.
fn default_tls_config() -> VeniceResult<rustls::ClientConfig> {
    Ok(
        rustls::ClientConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| VeniceError::TransportError(anyhow::anyhow!("TLS config: {e}")))?
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth(),
    )
}

/// Check status, parse Venice headers, and read the body from an HTTP response.
///
/// Validate response status, parse Venice headers, and collect the body into
/// a single refcounted [`Bytes`]. Shared by both GET and POST paths in
/// `HyperHttpClient`.
async fn collect_response_body_with_limit(
    response: hyper::Response<hyper::body::Incoming>,
    request_target: &str,
    max_response_body_size: usize,
) -> VeniceResult<CollectedBody> {
    check_http_status(response.status(), request_target)?;
    let (schema_id, compression_strategy) = parse_venice_headers(response.headers())?;

    let body_bytes = Limited::new(response.into_body(), max_response_body_size)
        .collect()
        .await
        .map_err(|e| {
            if e.downcast_ref::<LengthLimitError>().is_some() {
                VeniceError::TransportError(anyhow::anyhow!(
                    "Response body for {} exceeded maxResponseSize {} bytes",
                    request_target,
                    max_response_body_size
                ))
            } else {
                VeniceError::TransportError(anyhow::anyhow!("Failed to read response body: {}", e))
            }
        })?
        .to_bytes();

    Ok(CollectedBody {
        schema_id,
        compression_strategy,
        body_bytes,
    })
}

/// Output of [`collect_response_body_with_limit`] — parsed Venice metadata plus body bytes.
struct CollectedBody {
    schema_id: i32,
    compression_strategy: CompressionStrategy,
    body_bytes: Bytes,
}

/// `TransportClient` implementation for `HyperHttpClient`
///
/// Performs HTTP GET/POST requests and wraps responses in a
/// `TransportClientResponse`. Parses `X-VENICE-SCHEMA-ID` and
/// `X-VENICE-COMPRESSION-STRATEGY` headers via [`parse_venice_headers`].
///
/// # Errors
///
/// - [`VeniceError::KeyNotFound`] for a 404, [`VeniceError::RateExceeded`] for a 429, and
///   [`VeniceError::HttpStatus`] for any other non-2xx status (see [`check_http_status`]).
/// - [`VeniceError::Timeout`] if the request does not complete within the client's
///   `request_timeout`.
/// - [`VeniceError::ConfigError`] for an `https://` URL when the client has no TLS configuration.
/// - [`VeniceError::TransportError`] if the URL cannot be parsed, the request cannot be built,
///   the network request fails, the response body cannot be read or exceeds the size limit, or a
///   Venice response header does not parse (see [`parse_venice_headers`]).
#[async_trait]
impl TransportClient for HyperHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.get_with_context(request_path, &CallContext::empty())
            .await
    }

    async fn get_with_context(
        &self,
        request_path: &str,
        ctx: &CallContext,
    ) -> VeniceResult<TransportClientResponse> {
        self.send_get(request_path, ctx, PoolEntryChoice::LeastLoaded)
            .await
    }

    async fn post(
        &self,
        request_path: &str,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post_with_context(request_path, &CallContext::empty(), headers, body)
            .await
    }

    async fn post_with_context(
        &self,
        request_path: &str,
        ctx: &CallContext,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.send_post(
            request_path,
            ctx,
            headers,
            body,
            PoolEntryChoice::LeastLoaded,
        )
        .await
    }

    /// Sends `GET {replica}/health` and `POST {replica}/health` through the first entry of the
    /// GET pool and of the POST pool, the entries reads use whenever no entry is busy, so the
    /// first single get and the first batch get to the replica find a connection open. Servers
    /// answer a health check sent with either method. Sent through [`get`](Self::get), the health
    /// checks of the replicas warmed at once would spread over the GET pool and leave the POST
    /// pool cold.
    async fn warm_up(&self, replica: &str) -> VeniceResult<()> {
        let url = format!("{replica}/health");
        let context = CallContext::empty();
        let (get, post) = tokio::join!(
            self.send_get(&url, &context, PoolEntryChoice::First),
            self.send_post(
                &url,
                &context,
                HashMap::new(),
                Vec::new(),
                PoolEntryChoice::First
            ),
        );
        get?;
        post?;
        Ok(())
    }

    fn supports_https(&self) -> bool {
        self.tls_configured
    }
}

impl HyperHttpClient {
    async fn send_get(
        &self,
        request_path: &str,
        ctx: &CallContext,
        choice: PoolEntryChoice,
    ) -> VeniceResult<TransportClientResponse> {
        let uri = request_path
            .parse::<hyper::Uri>()
            .map_err(|e| VeniceError::TransportError(anyhow::anyhow!("Invalid GET URL: {e}")))?;
        self.require_tls(&uri)?;

        // Storage GET paths contain the encoded key; keep only the replica in diagnostics.
        let authority = uri.authority().cloned();
        let replica = authority.as_ref().map_or("unknown replica", |a| a.as_str());
        log::debug!("GET request to {replica}");

        let mut request = Request::builder()
            .method(hyper::Method::GET)
            .uri(uri)
            .body(Empty::new())
            .map_err(|e| {
                VeniceError::TransportError(anyhow::anyhow!("Failed to build request: {}", e))
            })?;
        ctx.apply_to(&mut request);

        // Pick and acquire an entry in the parallel client pool. The in-flight
        // guard is held across the timeout below so a timed-out request still
        // releases its slot.
        let (client, _in_flight_guard) = self.next_get_client(choice);

        let fut = async {
            // oneshot() succeeds for all HTTP status codes (200, 400, 403, 404, 503, etc.)
            let response = client.oneshot(request).await.map_err(|e| {
                VeniceError::TransportError(anyhow::anyhow!("HTTP request failed: {}", e))
            })?;
            let collected =
                collect_response_body_with_limit(response, replica, self.max_response_size).await?;
            Ok(TransportClientResponse::new(
                collected.schema_id,
                collected.compression_strategy,
                collected.body_bytes,
            ))
        };
        tokio::time::timeout(self.request_timeout, fut)
            .await
            .map_err(|_| VeniceError::Timeout)?
    }

    async fn send_post(
        &self,
        request_path: &str,
        ctx: &CallContext,
        headers: HashMap<String, String>,
        body: Vec<u8>,
        choice: PoolEntryChoice,
    ) -> VeniceResult<TransportClientResponse> {
        let uri = request_path.parse::<hyper::Uri>().map_err(|e| {
            VeniceError::TransportError(anyhow::anyhow!("Invalid URL '{}': {}", request_path, e))
        })?;
        self.require_tls(&uri)?;

        log::debug!("POST request uri: {}", uri);

        let mut builder = Request::builder()
            .method(hyper::Method::POST)
            .uri(uri)
            .header("Content-Type", "application/octet-stream");

        for (key, value) in &headers {
            builder = builder.header(key.as_str(), value.as_str());
        }

        let mut request = builder.body(Full::new(Bytes::from(body))).map_err(|e| {
            VeniceError::TransportError(anyhow::anyhow!("Failed to build request: {}", e))
        })?;
        ctx.apply_to(&mut request);

        // Pick an entry in the parallel client pool. See `send_get`.
        let (client, _in_flight_guard) = self.next_post_client(choice);

        let fut = async {
            // oneshot() succeeds for all HTTP status codes (200, 400, 403, 404, 503, etc.)
            let response = client.oneshot(request).await.map_err(|e| {
                VeniceError::TransportError(anyhow::anyhow!("HTTP POST request failed: {}", e))
            })?;
            let collected =
                collect_response_body_with_limit(response, request_path, self.max_response_size)
                    .await?;
            Ok(TransportClientResponse::new(
                collected.schema_id,
                collected.compression_strategy,
                collected.body_bytes,
            ))
        };
        tokio::time::timeout(self.request_timeout, fut)
            .await
            .map_err(|_| VeniceError::Timeout)?
    }
}

#[cfg(test)]
#[path = "transport_client_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "http_protocol_tests.rs"]
mod http_protocol_tests;
