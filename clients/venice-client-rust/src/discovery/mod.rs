//! Service discovery: turning a service name into hosts the client can call.
//!
//! Before it can read a store, the fast client calls two named services:
//!
//! 1. The cluster discovery service (`venice-discovery` by default), which routers announce. It
//!    answers which Venice cluster serves a store and the name of that cluster's server service.
//! 2. That server service, which storage nodes announce. The client fetches store metadata
//!    (partition routing, schemas, compression dictionaries) from it.
//!
//! A [`ServiceTransportFactory`] turns such a name into a
//! [`TransportClient`](crate::transport::TransportClient) that sends each request to one host of
//! the service. Two implementations ship with this crate:
//!
//! - [`StaticServiceTransportFactory`]: a fixed list of hosts per service.
//! - `ZkD2ServiceTransportFactory` (feature `zookeeper`): reads the D2 registry in ZooKeeper, where
//!   Venice routers and servers announce themselves when `router.d2.announce.enabled` and
//!   `server.d2.announce.enabled` are set.

#[cfg(any(feature = "zookeeper", test))]
mod d2;
mod endpoints;
mod static_factory;
#[cfg(feature = "zookeeper")]
mod zookeeper;

pub use endpoints::{Endpoint, EndpointSet, ServiceTransportClient};
pub use static_factory::StaticServiceTransportFactory;
#[cfg(feature = "zookeeper")]
pub use zookeeper::{ZkD2Config, ZkD2ServiceTransportFactory};

use crate::error::{VeniceError, VeniceResult};

pub use crate::transport::ServiceTransportFactory;

/// Rejects names that cannot be a D2 service name (empty, or containing `/`).
pub(crate) fn validate_service_name(service_name: &str) -> VeniceResult<()> {
    if service_name.is_empty() || service_name.contains('/') {
        return Err(VeniceError::ServiceDiscovery(format!(
            "invalid service name '{service_name}'"
        )));
    }
    Ok(())
}
