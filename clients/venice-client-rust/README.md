# venice-client

An async Rust client for [Venice](https://venicedb.org), a derived data platform. It is a port of the Venice fast
client: it reads store metadata from the Venice servers and sends each request straight to a server that holds the key's
partition, without going through a router.

The API is not stable yet.

## Features

- Single-key get, batch get and streaming batch get, with Avro key and value schemas and schema evolution
- Values as Avro values, through a reader schema as any serde type (streaming too), or as bytes with their schema id for
  a decoder of your own
- Read compute: projections, dot product, cosine similarity, Hadamard product and count, run on the servers
- Background metadata refresh, partition-aware routing (least-loaded, or by Helix group with least-loaded or round-robin
  group selection) and instance health tracking
- Stores with custom partitioners, through factories registered by class name
- Listeners for current-version switches and store configuration changes
- Long-tail retry with a retry budget and the thresholds a cluster advertises, and client-side load control per replica
  (529) and per store (429)
- NO_OP, GZIP and ZSTD_WITH_DICT compression
- HTTP/2 or HTTP/1.1 over plaintext or TLS (`rustls`)
- OpenTelemetry metrics, named as in the Java client (`venice.fast_client.call_count`, ...)

## Usage

The crate is published to LinkedIn's JFrog Artifactory, like Venice's Java artifacts, and not to crates.io. Add the
registry to `.cargo/config.toml`:

```toml
[registries.venice]
index = "sparse+https://linkedin.jfrog.io/artifactory/api/cargo/venice-cargo/index/"
```

and depend on the crate from it:

```toml
[dependencies]
venice-client = { version = "0.1", registry = "venice", features = ["zookeeper"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The client finds a store's cluster through two named services: the cluster discovery service (`venice-discovery`), which
the routers announce, and the server service of each cluster, which the storage nodes announce. With the `zookeeper`
feature it reads them from the D2 registry in ZooKeeper. Venice components announce themselves there when
`router.d2.announce.enabled` and `server.d2.announce.enabled` are set, as in the Docker quickstart.

```rust,no_run
use std::sync::Arc;

use venice_client::client::{AvroFastClient, VeniceKey};
use venice_client::config::ClientConfig;
use venice_client::discovery::{ZkD2Config, ZkD2ServiceTransportFactory};
use venice_client::transport::NoContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let discovery = ZkD2ServiceTransportFactory::connect(ZkD2Config::new("localhost:2181")).await?;
    let config = ClientConfig::builder()
        .store_name("test-store")
        .service_transport_factory(Arc::new(discovery))
        .build()?;
    let client = AvroFastClient::new(config).await?;
    client.start().await?;

    // Values are Avro values (`apache_avro::types::Value`) decoded with the store's schemas;
    // `get_typed` reads them into a serde type through a reader schema instead.
    let value = client.get(&VeniceKey::new("1".to_string()), &NoContext).await?;
    println!("{value:?}");

    client.close().await?;
    Ok(())
}
```

Without ZooKeeper, `discovery::StaticServiceTransportFactory` takes a fixed list of hosts per service, for example the
routers and storage nodes behind a load balancer. Any other registry can be plugged in by implementing
`transport::ServiceTransportFactory`.

`examples/read_store.rs` reads keys from a store:

```text
cargo run --example read_store --features zookeeper -- localhost:2181 test-store 1 2 3
```

### HTTP and TLS

`ClientConfigBuilder::http_protocol` chooses the HTTP version. The default, `HttpProtocol::Auto`, uses HTTP/2 when a TLS
server negotiates it and HTTP/1.1 otherwise. A Venice server enables HTTP/2 only over TLS, so plaintext connections use
HTTP/1.1. `https://` hosts need a `rustls` configuration (`ClientConfigBuilder::tls_config`) with the roots to trust
and, if the servers require it, a client certificate. Without one, ZooKeeper discovery passes over the `https` scheme,
as D2 does when SSL is not enabled. Reads always go to the servers' HTTP API; the client has no gRPC transport.
`ClientConfigBuilder::http_client` takes an HTTP client of your own, and `http_middleware` wraps the requests of the one
the builder makes.

### Metrics

The client records OpenTelemetry metrics through the global meter provider. Names follow the Java client:
`venice.fast_client.*` in snake_case by default, or camelCase or PascalCase with
`ClientConfigBuilder::metric_naming_format` (`config::MetricNamingFormat`). As in Java, the per-replica `route.*`
metrics are off by default; `ClientConfigBuilder::disable_route_metrics(false)` turns them on. Units (`MILLISECOND`,
`NUMBER`) and the meter name (`venice.fast_client`) follow Java too. The `metrics` module documentation lists every
metric and the histogram views to configure.

## Development

```text
cargo test --all-features
./scripts/check-protocol-schemas.sh   # embedded protocol schemas match their sources in this repository
```

Tests that need ZooKeeper run when `VENICE_TEST_ZOOKEEPER` names one. The end-to-end test needs a running cluster:
`scripts/standalone-cluster.sh` builds one from this repository, pushes three test stores and writes the variables the
test reads.

```text
export VENICE_E2E_DIR=/tmp/venice-e2e
./scripts/standalone-cluster.sh start
source "$VENICE_E2E_DIR/env" && cargo test --all-features --test e2e
./scripts/standalone-cluster.sh stop
```

## License

BSD 2-Clause, as the rest of Venice. See [LICENSE](LICENSE).
