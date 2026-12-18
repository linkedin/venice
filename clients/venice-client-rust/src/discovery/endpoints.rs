//! Hosts of a service, weighted host selection, and the transport that uses them.

use crate::error::{VeniceError, VeniceResult};
use crate::transport::{CallContext, TransportClient, TransportClientResponse};
use arc_swap::ArcSwap;
use async_trait::async_trait;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// One host of a service: an absolute base URL (scheme, host, port and the service's path prefix)
/// and its relative share of traffic.
#[derive(Debug, Clone, PartialEq)]
pub struct Endpoint {
    base_url: String,
    weight: f64,
}

impl Endpoint {
    /// Creates an endpoint. Trailing `/` characters on `base_url` are dropped.
    pub fn new(base_url: impl Into<String>, weight: f64) -> Self {
        let mut base_url = base_url.into();
        while base_url.ends_with('/') {
            base_url.pop();
        }
        Self { base_url, weight }
    }

    /// Base URL without a trailing `/`, e.g. `http://venice-router:7777`.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Relative share of traffic.
    pub fn weight(&self) -> f64 {
        self.weight
    }

    /// Absolute URL of `request_path` (e.g. `/metadata/my_store`) on this host.
    pub fn url_for(&self, request_path: &str) -> String {
        let path = request_path.trim_start_matches('/');
        if path.is_empty() {
            self.base_url.clone()
        } else {
            format!("{}/{}", self.base_url, path)
        }
    }
}

/// The hosts of one service, with weighted selection.
#[derive(Debug, Clone, Default)]
pub struct EndpointSet {
    endpoints: Vec<Endpoint>,
    /// Running total of weights, parallel to `endpoints`.
    cumulative: Vec<f64>,
    requires_tls: bool,
}

impl EndpointSet {
    /// Builds a set, dropping endpoints whose weight is not a positive finite number.
    pub fn new(endpoints: impl IntoIterator<Item = Endpoint>) -> Self {
        let mut kept = Vec::new();
        let mut cumulative = Vec::new();
        let mut total = 0.0;
        for endpoint in endpoints {
            if endpoint.weight.is_finite() && endpoint.weight > 0.0 {
                total += endpoint.weight;
                cumulative.push(total);
                kept.push(endpoint);
            }
        }
        Self {
            endpoints: kept,
            cumulative,
            requires_tls: false,
        }
    }

    #[cfg(any(feature = "zookeeper", test))]
    pub(crate) fn tls_mismatch() -> Self {
        Self {
            requires_tls: true,
            ..Self::default()
        }
    }

    pub(crate) fn requires_tls(&self) -> bool {
        self.requires_tls
    }

    /// The hosts, in a stable order.
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }

    /// Number of hosts.
    pub fn len(&self) -> usize {
        self.endpoints.len()
    }

    /// Whether the set has no hosts.
    pub fn is_empty(&self) -> bool {
        self.endpoints.is_empty()
    }

    /// Index of the host for the `ticket`-th request.
    ///
    /// Consecutive tickets land on hosts in proportion to their weights. Tickets are mapped to
    /// `[0, 1)` with Fibonacci hashing, a low-discrepancy sequence, so the split is even without
    /// a random number generator or shared mutable state.
    pub(crate) fn pick(&self, ticket: u64) -> Option<usize> {
        let total = *self.cumulative.last()?;
        const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;
        let unit = (ticket.wrapping_mul(GOLDEN) >> 11) as f64 / (1u64 << 53) as f64;
        let point = unit * total;
        let index = self.cumulative.partition_point(|&c| c <= point);
        Some(index.min(self.endpoints.len() - 1))
    }
}

/// Aborts a background task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// [`TransportClient`] for a named service.
///
/// Sends each request to one of the service's current hosts through an HTTP transport that takes
/// absolute URLs. If a host cannot be reached (connection error or timeout), the request moves to
/// another host, up to [`Self::DEFAULT_MAX_ATTEMPTS`] hosts in total. HTTP error responses are
/// returned as they are, without trying another host. Failover does not change a host's
/// selection weight for future requests.
pub struct ServiceTransportClient {
    service_name: String,
    endpoints: Arc<ArcSwap<EndpointSet>>,
    http_client: Arc<dyn TransportClient>,
    next_ticket: AtomicU64,
    max_attempts: usize,
    _background: Option<AbortOnDrop>,
}

impl ServiceTransportClient {
    /// Most hosts a single request is sent to.
    pub const DEFAULT_MAX_ATTEMPTS: usize = 3;

    /// Creates a transport over a host list that others may replace at any time.
    pub fn new(
        service_name: impl Into<String>,
        endpoints: Arc<ArcSwap<EndpointSet>>,
        http_client: Arc<dyn TransportClient>,
    ) -> Self {
        Self {
            service_name: service_name.into(),
            endpoints,
            http_client,
            // A random start, so that clients sharing a host list, such as after a coordinated
            // restart, do not all send their first request to the same host.
            next_ticket: AtomicU64::new(crate::meta::load_controller::next_rng_seed()),
            max_attempts: Self::DEFAULT_MAX_ATTEMPTS,
            _background: None,
        }
    }

    /// Ties a background task, such as one that keeps the host list current, to this transport:
    /// the task is aborted when the transport is dropped.
    pub fn with_background_task(mut self, task: tokio::task::JoinHandle<()>) -> Self {
        self._background = Some(AbortOnDrop(task));
        self
    }

    /// Sets the most hosts a single request is sent to. Values below 1 are treated as 1.
    pub fn with_max_attempts(mut self, max_attempts: usize) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    /// Name of the service this transport sends to.
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// The current hosts.
    pub fn endpoints(&self) -> Arc<EndpointSet> {
        self.endpoints.load_full()
    }

    async fn send_get(
        &self,
        request_path: &str,
        ctx: &CallContext,
    ) -> VeniceResult<TransportClientResponse> {
        let set = self.endpoints.load_full();
        let Some(first) = set.pick(self.next_ticket.fetch_add(1, Ordering::Relaxed)) else {
            if set.requires_tls() {
                return Err(VeniceError::ConfigError(format!(
                    "D2 service '{}' has only HTTPS hosts, but the HTTP client has no TLS configuration",
                    self.service_name
                )));
            }
            return Err(VeniceError::ServiceDiscovery(format!(
                "no hosts available for service '{}'",
                self.service_name
            )));
        };
        let attempts = self.max_attempts.min(set.len());
        let mut attempt = 0;
        loop {
            let endpoint = &set.endpoints()[(first + attempt) % set.len()];
            let url = endpoint.url_for(request_path);
            let result = self.http_client.get_with_context(&url, ctx).await;
            attempt += 1;
            match result {
                Err(e) if attempt < attempts && is_unreachable(&e) => {
                    log::warn!(
                        "GET {url} for service '{}' failed, trying another host: {e}",
                        self.service_name
                    );
                }
                other => return other,
            }
        }
    }
}

/// Whether `error` means the host could not be reached, as opposed to the host answering with an
/// error.
fn is_unreachable(error: &VeniceError) -> bool {
    matches!(error, VeniceError::TransportError(_) | VeniceError::Timeout)
}

impl fmt::Debug for ServiceTransportClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceTransportClient")
            .field("service_name", &self.service_name)
            .field("endpoints", &self.endpoints.load().endpoints())
            .field("max_attempts", &self.max_attempts)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TransportClient for ServiceTransportClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.send_get(request_path, &CallContext::default()).await
    }

    async fn get_with_context(
        &self,
        request_path: &str,
        ctx: &CallContext,
    ) -> VeniceResult<TransportClientResponse> {
        self.send_get(request_path, ctx).await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::compression::CompressionStrategy;
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// Builds the error a stubbed host returns.
    pub(crate) type MakeError = fn() -> VeniceError;

    /// HTTP transport stub: records requested URLs and fails for hosts listed in `failures`.
    #[derive(Default)]
    pub(crate) struct RecordingHttp {
        pub(crate) urls: Mutex<Vec<String>>,
        pub(crate) failures: HashMap<String, MakeError>,
    }

    impl RecordingHttp {
        pub(crate) fn failing(failures: &[(&str, MakeError)]) -> Self {
            Self {
                urls: Mutex::default(),
                failures: failures.iter().map(|(h, f)| (h.to_string(), *f)).collect(),
            }
        }

        pub(crate) fn urls(&self) -> Vec<String> {
            self.urls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl TransportClient for RecordingHttp {
        async fn get(&self, url: &str) -> VeniceResult<TransportClientResponse> {
            self.urls.lock().unwrap().push(url.to_string());
            if let Some((_, error)) = self.failures.iter().find(|(h, _)| url.starts_with(*h)) {
                return Err(error());
            }
            Ok(TransportClientResponse::new(
                1,
                CompressionStrategy::NoOp,
                Bytes::from(url.to_string()),
            ))
        }
    }

    fn transport(endpoints: Vec<Endpoint>, http: Arc<RecordingHttp>) -> ServiceTransportClient {
        ServiceTransportClient::new(
            "svc",
            Arc::new(ArcSwap::from_pointee(EndpointSet::new(endpoints))),
            http,
        )
    }

    fn unreachable() -> VeniceError {
        VeniceError::TransportError(anyhow::anyhow!("connection refused"))
    }

    #[test]
    fn url_for_joins_base_and_path_with_one_slash() {
        let endpoint = Endpoint::new("http://h:1/prefix/", 1.0);
        assert_eq!(endpoint.base_url(), "http://h:1/prefix");
        assert_eq!(
            endpoint.url_for("/metadata/s"),
            "http://h:1/prefix/metadata/s"
        );
        assert_eq!(
            endpoint.url_for("metadata/s?x=1"),
            "http://h:1/prefix/metadata/s?x=1"
        );
        assert_eq!(endpoint.url_for(""), "http://h:1/prefix");
    }

    #[test]
    fn set_drops_hosts_without_positive_finite_weight() {
        let set = EndpointSet::new([
            Endpoint::new("http://a:1", 1.0),
            Endpoint::new("http://b:1", 0.0),
            Endpoint::new("http://c:1", -2.0),
            Endpoint::new("http://d:1", f64::NAN),
            Endpoint::new("http://e:1", f64::INFINITY),
        ]);
        let urls: Vec<_> = set.endpoints().iter().map(Endpoint::base_url).collect();
        assert_eq!(urls, ["http://a:1"]);
        assert!(EndpointSet::default().pick(0).is_none());
    }

    #[test]
    fn pick_splits_traffic_by_weight() {
        let set = EndpointSet::new([
            Endpoint::new("http://a:1", 1.0),
            Endpoint::new("http://b:1", 2.5),
            Endpoint::new("http://c:1", 0.5),
        ]);
        let mut counts = [0usize; 3];
        for ticket in 0..40_000 {
            counts[set.pick(ticket).unwrap()] += 1;
        }
        // Expected shares 25%, 62.5%, 12.5% of 40,000.
        for (count, expected) in counts.iter().zip([10_000.0, 25_000.0, 5_000.0]) {
            assert!(
                (*count as f64 - expected).abs() <= expected * 0.01,
                "counts {counts:?}"
            );
        }
    }

    #[test]
    fn pick_spreads_equal_weights_evenly_over_a_short_run() {
        let set = EndpointSet::new((0..4).map(|i| Endpoint::new(format!("http://h{i}:1"), 1.0)));
        let mut counts = [0usize; 4];
        for ticket in 0..400 {
            counts[set.pick(ticket).unwrap()] += 1;
        }
        assert!(
            counts.iter().all(|c| (95..=105).contains(c)),
            "counts {counts:?}"
        );
    }

    #[tokio::test]
    async fn get_sends_the_request_path_to_a_host() {
        let http = Arc::new(RecordingHttp::default());
        let client = transport(vec![Endpoint::new("http://a:1", 1.0)], http.clone());
        let response = client.get("/discover_cluster/my_store").await.unwrap();
        assert_eq!(
            response.body.as_ref(),
            b"http://a:1/discover_cluster/my_store"
        );
        assert_eq!(http.urls(), ["http://a:1/discover_cluster/my_store"]);
    }

    #[tokio::test]
    async fn unreachable_host_moves_the_request_to_another_host() {
        let http = Arc::new(RecordingHttp::failing(&[("http://a:1", unreachable)]));
        let client = transport(
            vec![
                Endpoint::new("http://a:1", 1.0),
                Endpoint::new("http://b:1", 1.0),
            ],
            http.clone(),
        );
        for _ in 0..10 {
            let response = client.get("/metadata/s").await.unwrap();
            assert_eq!(response.body.as_ref(), b"http://b:1/metadata/s");
        }
        let urls = http.urls();
        assert!(
            urls.contains(&"http://a:1/metadata/s".to_string()),
            "{urls:?}"
        );
    }

    #[tokio::test]
    async fn timeout_also_moves_the_request() {
        let http = Arc::new(RecordingHttp::failing(&[("http://a:1", || {
            VeniceError::Timeout
        })]));
        let client = transport(
            vec![
                Endpoint::new("http://a:1", 1.0),
                Endpoint::new("http://b:1", 1.0),
            ],
            http,
        );
        for _ in 0..10 {
            assert!(client.get("/metadata/s").await.is_ok());
        }
    }

    #[tokio::test]
    async fn http_error_response_is_returned_without_trying_another_host() {
        let http = Arc::new(RecordingHttp::failing(&[
            ("http://a:1", || VeniceError::HttpStatus {
                status: 503,
                request_path: "x".into(),
            }),
            ("http://b:1", || VeniceError::HttpStatus {
                status: 503,
                request_path: "x".into(),
            }),
        ]));
        let client = transport(
            vec![
                Endpoint::new("http://a:1", 1.0),
                Endpoint::new("http://b:1", 1.0),
            ],
            http.clone(),
        );
        let error = client.get("/metadata/s").await.unwrap_err();
        assert!(matches!(error, VeniceError::HttpStatus { status: 503, .. }));
        assert_eq!(http.urls().len(), 1);
    }

    #[tokio::test]
    async fn attempts_stop_at_max_attempts_and_return_the_last_error() {
        let hosts = ["http://a:1", "http://b:1", "http://c:1", "http://d:1"];
        let failures: Vec<(&str, MakeError)> = hosts
            .iter()
            .map(|h| (*h, unreachable as MakeError))
            .collect();
        let http = Arc::new(RecordingHttp::failing(&failures));
        let client = transport(
            hosts.iter().map(|h| Endpoint::new(*h, 1.0)).collect(),
            http.clone(),
        )
        .with_max_attempts(2);
        let error = client.get("/metadata/s").await.unwrap_err();
        assert!(matches!(error, VeniceError::TransportError(_)));
        let urls = http.urls();
        assert_eq!(urls.len(), 2, "{urls:?}");
        assert_ne!(urls[0], urls[1]);
    }

    #[tokio::test]
    async fn empty_host_list_is_a_service_discovery_error() {
        let http = Arc::new(RecordingHttp::default());
        let client = transport(vec![], http.clone());
        let error = client.get("/metadata/s").await.unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("'svc'")),
            "{error}"
        );
        assert!(http.urls().is_empty());
    }

    /// Transports over the same host list start on different hosts.
    #[tokio::test]
    async fn new_transports_do_not_all_start_on_the_same_host() {
        let hosts: Vec<_> = (0..4)
            .map(|i| Endpoint::new(format!("http://h{i}:1"), 1.0))
            .collect();
        let http = Arc::new(RecordingHttp::default());
        for _ in 0..32 {
            transport(hosts.clone(), http.clone())
                .get("/x")
                .await
                .unwrap();
        }
        let first_hosts: std::collections::HashSet<_> = http.urls().into_iter().collect();
        assert!(first_hosts.len() > 1, "{first_hosts:?}");
    }

    #[tokio::test]
    async fn replaced_host_list_is_used_by_the_next_request() {
        let http = Arc::new(RecordingHttp::default());
        let shared = Arc::new(ArcSwap::from_pointee(EndpointSet::new([Endpoint::new(
            "http://a:1",
            1.0,
        )])));
        let client = ServiceTransportClient::new("svc", shared.clone(), http.clone());
        client.get("/x").await.unwrap();
        shared.store(Arc::new(EndpointSet::new([Endpoint::new(
            "http://b:1",
            1.0,
        )])));
        client.get("/x").await.unwrap();
        assert_eq!(http.urls(), ["http://a:1/x", "http://b:1/x"]);
    }

    #[tokio::test]
    async fn dropping_the_transport_stops_its_background_task() {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _tx = tx;
            std::future::pending::<()>().await;
        });
        let client =
            transport(vec![], Arc::new(RecordingHttp::default())).with_background_task(task);
        drop(client);
        // The sender is dropped when the aborted task is torn down.
        assert!(rx.await.is_err());
    }
}
