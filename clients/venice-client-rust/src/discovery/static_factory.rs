//! [`ServiceTransportFactory`] with a fixed list of hosts per service.

use super::{ServiceTransportFactory, validate_service_name};
use crate::discovery::{Endpoint, EndpointSet, ServiceTransportClient};
use crate::error::{VeniceError, VeniceResult};
use crate::transport::TransportClient;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

/// [`ServiceTransportFactory`] with a fixed list of hosts per service.
///
/// Useful for tests and for deployments that put a load balancer in front of the routers and
/// servers. List every service the client calls: the cluster discovery service, and the server
/// service that the discovery response names for each cluster the client reads from.
///
/// ```
/// # use venice_client::discovery::StaticServiceTransportFactory;
/// let discovery = StaticServiceTransportFactory::new()
///     .with_service("venice-discovery", ["http://router-1:7777", "http://router-2:7777"])
///     .with_service("venice-server-cluster0-d2", ["http://server-1:7000"]);
/// ```
#[derive(Debug, Clone, Default)]
pub struct StaticServiceTransportFactory {
    services: HashMap<String, Arc<EndpointSet>>,
}

impl StaticServiceTransportFactory {
    /// Creates a factory that knows no services.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a service whose hosts all get the same share of traffic. Each base URL is a scheme,
    /// host and port, optionally followed by a path prefix.
    pub fn with_service<I, S>(self, service_name: impl Into<String>, base_urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.with_weighted_service(
            service_name,
            base_urls.into_iter().map(|url| Endpoint::new(url, 1.0)),
        )
    }

    /// Adds a service with per-host weights.
    pub fn with_weighted_service(
        mut self,
        service_name: impl Into<String>,
        endpoints: impl IntoIterator<Item = Endpoint>,
    ) -> Self {
        self.services
            .insert(service_name.into(), Arc::new(EndpointSet::new(endpoints)));
        self
    }
}

#[async_trait]
impl ServiceTransportFactory for StaticServiceTransportFactory {
    async fn create(
        &self,
        service_name: &str,
        http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<dyn TransportClient>> {
        validate_service_name(service_name)?;
        let endpoints = self.services.get(service_name).ok_or_else(|| {
            VeniceError::ServiceDiscovery(format!(
                "service '{service_name}' is not configured in StaticServiceTransportFactory"
            ))
        })?;
        if endpoints.is_empty() {
            return Err(VeniceError::ServiceDiscovery(format!(
                "service '{service_name}' has no hosts with a positive weight"
            )));
        }
        Ok(Arc::new(ServiceTransportClient::new(
            service_name,
            Arc::new(ArcSwap::new(endpoints.clone())),
            http_client,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::endpoints::tests::RecordingHttp;

    #[tokio::test]
    async fn configured_service_sends_to_its_hosts() {
        let factory = StaticServiceTransportFactory::new()
            .with_service("venice-discovery", ["http://router:7777/"])
            .with_service("other", ["http://other:1"]);
        let http = Arc::new(RecordingHttp::default());
        let transport = factory
            .create("venice-discovery", http.clone())
            .await
            .unwrap();
        transport.get("/discover_cluster/s").await.unwrap();
        assert_eq!(http.urls(), ["http://router:7777/discover_cluster/s"]);
    }

    #[tokio::test]
    async fn unknown_service_is_an_error() {
        let factory = StaticServiceTransportFactory::new().with_service("a", ["http://a:1"]);
        let Err(error) = factory
            .create("b", Arc::new(RecordingHttp::default()))
            .await
        else {
            panic!("expected an error");
        };
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("'b'")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn service_without_usable_hosts_is_an_error() {
        let factory = StaticServiceTransportFactory::new()
            .with_weighted_service("a", [Endpoint::new("http://a:1", 0.0)])
            .with_service("b", Vec::<String>::new());
        for name in ["a", "b"] {
            let result = factory
                .create(name, Arc::new(RecordingHttp::default()))
                .await;
            assert!(
                matches!(result, Err(VeniceError::ServiceDiscovery(_))),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn invalid_service_name_is_an_error() {
        let factory = StaticServiceTransportFactory::new();
        for name in ["", "a/b"] {
            let result = factory
                .create(name, Arc::new(RecordingHttp::default()))
                .await;
            assert!(
                matches!(result, Err(VeniceError::ServiceDiscovery(_))),
                "{name:?}"
            );
        }
    }
}
