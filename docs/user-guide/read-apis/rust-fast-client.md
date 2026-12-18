# Rust Fast Client

The Rust Fast Client is a Rust implementation of the [Fast Client](fast-client.md): it keeps the store's metadata, sends
each request directly to a server that holds the key's partition, and speaks the same protocol, so it needs no server
change. It is published as `venice-client` from `clients/venice-client-rust` to LinkedIn's JFrog Artifactory, where
Venice's Java artifacts are published too, and described in [VIP-7](../../contributing/proposals/vip-7.md).

Its API is not stable yet.

## Usage

### Dependency

The crate is not published on crates.io and therefore requires adding an extra registry definition, as Venice's Java
artifacts require an extra repository. Add the registry to `.cargo/config.toml`:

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

### Creating a Client

The client finds a store's cluster through two named services: the cluster discovery service (`venice-discovery`), which
routers announce, and the server service of each cluster, which servers announce. With the `zookeeper` feature it reads
them from the D2 registry in ZooKeeper. Routers and servers announce themselves there when `router.d2.announce.enabled`
and `server.d2.announce.enabled` are set, and routers name each cluster's server service, the servers'
`server.d2.service.name`, in `cluster.to.server.d2`. The single-datacenter Docker quickstart sets all three.

The store also needs storage-node read quota enabled, for example with the admin tool's `--update-store` and
`--storage-node-read-quota-enabled true`. Servers refuse metadata requests for a store without it, and `start()` then
fails with a configuration error.

```rust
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

    let value = client.get(&VeniceKey::new("1".to_string()), &NoContext).await?;
    println!("{value:?}");

    client.close().await?;
    Ok(())
}
```

Values are `apache_avro::types::Value`s, decoded with the schema each value was written with. As in the Java client,
logical types are not converted: a `timestamp-millis` field reads as a `Long` and a `uuid` as a `String`. `batch_get`
returns the keys that were found with their values.

When serializing a map as a composite key, the client rejects any integer that does not fit its declared Avro `int`
field, including nested fields, rather than truncating it and reading a different key. Avro map entries inside a key are
written in the same order as Java map entries with `String` keys, regardless of the order the caller supplied them.

Without ZooKeeper, `discovery::StaticServiceTransportFactory` takes a fixed list of hosts per service, for example
routers and servers behind load balancers. Other registries can be plugged in by implementing
`transport::ServiceTransportFactory`.

### Reading Values into Rust Types

`get_typed` and `batch_get_typed` read values into a type that implements serde's `Deserialize`, as Java's
specific-record client reads them into a generated class. The caller passes a reader schema, and each value is resolved
from the schema it was written with to that one by the Avro rules, so the reader schema can leave out fields, add fields
that have defaults and widen types such as `int` to `long`. A conversion the rules do not allow, such as a `long` read
as an `int`, fails the read when a value needs it. Logical types are not applied on either side, so a `timestamp-millis`
field reads into an `i64` whether or not the reader schema declares the logical type. Unlike in Java, aliases are not
applied, and enum and fixed names are not compared. A `bytes` field needs `#[serde(with = "serde_bytes")]`, since serde
reads a plain `Vec<u8>` as an array. The crate re-exports `apache_avro`, so the schema needs no separate dependency:

```rust
#[derive(serde::Deserialize)]
struct Entity {
    #[serde(with = "serde_bytes")]
    content: Vec<u8>,
    version: i32,
}

// ENTITY_SCHEMA: the store's value schema, or the version of it this reader was written for.
let reader_schema = venice_client::apache_avro::Schema::parse_str(ENTITY_SCHEMA)?;
let entity: Option<Entity> = client.get_typed(&VeniceKey::new("1".to_string()), &reader_schema, &NoContext).await?;
```

`stream_batch_get_typed_with_receiver` delivers the values as each route completes. With long-tail retry, a key arrives
as soon as either attempt answers it, and only once. `stream_batch_get_typed` collects them into the values found, the
keys the store does not have, and `is_full_response`.

Values are decoded inside the route that fetched them, as in Java, so a value that cannot be decoded or read into the
type fails its route. With long-tail retry enabled, the route's keys are asked for again. When they still cannot be
read, or without retry, `get_typed` and `batch_get_typed` fail. The streaming reads allow partial success, as Java's do:
a route that fails leaves its keys without an answer, and the read still ends normally. Compare the keys that arrived
with the keys you asked for, or check `is_full_response`. Of the failed routes, a stream reports only those the servers
reject for read quota, as a single `RateExceeded` item along with the keys the other routes answered.
`stream_batch_get_typed` fails only when the request fails as a whole, for example when the store-level load controller
sheds it.

#### Keeping Partial Results at a Deadline

Put the deadline around receiving, not around the future that collects the entire response. Use
`stream_batch_get_entities_with_receiver`, `stream_batch_get_typed_with_receiver`, or `streaming_execute_with_receiver`
for compute. A `Some(value)` is a hit, `None` in an item is a confirmed miss, and any key without an item is still
unanswered. The two collections survive when the deadline fires:

```rust
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use venice_client::VeniceError;
use venice_client::transport::NoContext;

let mut stream = client.stream_batch_get_entities_with_receiver(keys, &NoContext).await?;
let deadline = tokio::time::sleep(Duration::from_millis(50));
tokio::pin!(deadline);
let mut found = HashMap::new();
let mut missing = HashSet::new();

loop {
    let item = tokio::select! {
        biased;
        _ = &mut deadline => break,
        item = stream.rx.recv() => item,
    };
    match item {
        Some(Ok((key, Some(value)))) => { found.insert(key, value); }
        Some(Ok((key, None))) => { missing.insert(key); }
        Some(Err(error)) => return Err(error),
        None => {
            tokio::select! {
                biased;
                _ = &mut deadline => {}
                status = &mut stream.task => {
                    status.map_err(|e| VeniceError::ClientException(e.to_string()))?;
                }
            }
            break;
        }
    }
}
```

After the deadline, use the collections without waiting for the producer task. Dropping the receiver does not cancel
HTTP work already in flight.

### Decoding Values Yourself

The entity reads, `get_entity`, `batch_get_entities` and their streaming counterparts, return each value's bytes with
the id of the schema it was written with. They go through the same routing, retry and load control as `get`, so they are
where a decoder of your own plugs in, as Java's `ClientConfig.setValueDeserializerFactory` does: look the writer schema
up with `client.metadata().get_value_schema(id)` and build one decoder per schema id.

### Read Compute

`compute()` builds a read compute request, which the servers run on each value:

```rust
let keys = HashSet::from([VeniceKey::new("member1".to_string()), VeniceKey::new("member2".to_string())]);
let results = client
    .compute()
    .project(["name"])
    .dot_product("embedding", vec![0.1, 0.2, 0.3], "score")
    .execute(keys, &NoContext)
    .await?;
for (key, result) in &results {
    println!("{}: {} {}", key.inner(), result.get_string("name")?, result.get_float("score")?);
}
```

`project` returns value fields as they are stored. `dot_product`, `cosine_similarity` and `hadamard_product` run on a
field that holds an array of floats, and `count` on an array or a map, each writing its result into a new field. As in
Java, the client checks the request against the store's latest value schema, and builds the result schema from it,
before sending anything. A projected field that schema does not have fails the request, unless
`projection_field_validation_enabled(false)` is set in the client config, as Java's
`setProjectionFieldValidationEnabled` allows, in which case the field is left out of the request and its results. A
result field is null when the value's field is null. When a server cannot compute it, for example because a vector's
length differs from the stored one, `ComputeResult::get` returns the server's error for that field.
`streaming_execute_with_receiver` delivers each key's result as its route completes, or under long-tail retry as soon as
either attempt answers it, and `streaming_execute` collects them with the keys the store does not have. Both allow
partial success as the streaming batch gets do, so a route whose server reports an error in its response leaves its keys
out.

When a caller needs the schemas for a particular request, call `prepare()` on the builder. The prepared request exposes
`source_value_schema()` and `result_schema()` as Avro JSON and `value_schema_id()` as the source schema ID. Its
`execute`, `streaming_execute` and `streaming_execute_with_receiver` use those same schemas even if the client's
metadata refreshes between preparation and execution.

The store needs read compute enabled, for example with the admin tool's `--update-store` and
`--read-computation-enabled true`.

### Following Store Changes

`register_version_switch_listener` and `register_store_config_change_listener` tell a listener when a metadata refresh
switches the store's current version, and when it sees a change in the store-level configuration: the batch-get limit,
the external storage read mode and the storage mode of the version being served. They are Java's
`StoreVersionSwitchListener` and `StoreConfigChangeListener`. Register them before `start()` to be told about the first
refresh, which reports the previous version as `-1` and no previous configuration:

```rust
client.register_version_switch_listener(Arc::new(|previous: i32, new: i32| {
    println!("serving version {new} after {previous}");
}));
client.start().await?;
```

A listener runs once the refresh has committed the change, so the client already serves it, on the task doing the
refresh. Listeners run one after another and should return quickly. One that panics is logged, and the others still run.

## Configuration

`ClientConfig::builder()` mirrors the Java client's settings: routing strategy, long-tail retry, instance health
tracking, metadata refresh interval and request timeouts, with the same defaults. Requests go to the least-loaded
replica, and long-tail retry is on: a single get is retried after 1 ms, and a batch get or compute after a threshold
that grows with the number of keys. As in Java, any of the three `long_tail_retry_enabled_for_*` flags turns retry on
for all three operations, so turning one of them off does nothing while another is on. A single get that the application
stops waiting for, for example with a timeout, sends no retry if it has not sent one yet, where Java's still does. Once
it has sent one, it runs on to completion like a batch get or compute, retry included, as in Java.

Servers can advertise batch-get and compute retry thresholds for their cluster, set with
`server.fast.client.multi.key.long.tail.retry.thresholds.ms`. As in Java, the client then uses those in place of its
default range, unless the application sets a fixed batch-get threshold with `long_tail_retry_threshold_for_batch_get` or
a range of its own with `long_tail_range_based_retry_threshold_for_batch_get` or
`long_tail_range_based_retry_threshold_for_compute`. A change to that server setting can therefore change when the
client retries.

`client_routing_strategy_type(ClientRoutingStrategyType::HelixAssisted)` routes each request to a Helix group instead,
choosing for every read a group whose recent batch-get and compute latency is low and avoiding the original request's
group on a retry, or rotating through the groups with `least_loaded_routing_strategy_for_helix_group_routing(false)`.
The Java client's latency-adaptive group selection is not supported.

Two load controllers, both off by default, react to overload in the client. `load_controller_enabled` sends fewer
requests to a replica that answers with 529. `store_load_controller_enabled` sheds a share of reads while the store's
reads fail with 429 for exceeding its read quota; a shed read fails with `VeniceError::RateExceeded` without reaching a
server. As in Java, it counts only reads that fail, so a streaming read, which completes with the keys its other routes
answered, does not count when some of its routes get a 429.

Stores use Venice's default partitioner unless they were created with another one. For a store whose metadata names
another partitioner class, register a factory under that class name with `partitioner_factory`. The client calls it with
the partitioner parameters from the store's metadata and routes keys with the partitioner it returns, where Java loads
the class by name. Without a factory for the class, `start()` fails with a configuration error.

The builder rejects settings the client does not support: VSON stores, and a non-empty `har_clusters`, with which the
Java client switches to Helix-assisted routing for those clusters. As in Java, it also rejects a retry budget outside 0
to 1, a single-get retry threshold of zero while single-get retry is on, and a retry range that does not parse.

By default the client uses HTTP/2 when a TLS server negotiates it and HTTP/1.1 otherwise. Servers accept HTTP/2 only
with SSL enabled, so a plaintext deployment such as the quickstart is read over HTTP/1.1. `http_protocol` can require
either version. For `https://` hosts, pass a `rustls::ClientConfig` with `tls_config`, including a client certificate
for mutual TLS. Routers and servers announce `http://` URIs to D2, so for TLS the hosts have to be announced as
`https://` by other means, under services that list `https` in `prioritizedSchemes`, or listed with
`StaticServiceTransportFactory`. Without a TLS configuration, ZooKeeper discovery passes over the `https` scheme, as D2
does when SSL is not enabled: of a service that lists `https` and then `http`, the client uses the `http` hosts, and a
metadata service with only usable `https` hosts makes `start()` return a configuration error. A service that genuinely
has no usable hosts remains retryable.

Reads go to the servers' HTTP API through the client's `HyperHttpClient`, and so do the client's other requests to the
replicas: heartbeats, connection warmup and dictionary fetches. The built-in HTTP transport omits the path and query
from GET errors and debug logs so the encoded key does not appear there. An application can pass a client of its own
with `http_client`, or have every request of the one the builder makes go through an `HttpMiddleware`, for example to
add headers or record traces. Neither replaces HTTP: the client has no gRPC transport for reads, as Java's `setUseGrpc`
provides, and takes no other transport for them, as a caller-supplied R2 client does in Java. A
`ServiceTransportFactory` supplies the transports for cluster discovery and the store's metadata, and can replace those
entirely.

Built-in D2 failover tries another host for the current request when a host cannot be reached. Unlike Java D2's
`degraderV3`, it does not lower a registered host's share of future first attempts based on its errors or latency. Use a
`ServiceTransportFactory` with health-aware selection if discovery and metadata traffic need that behavior.

The client's background work runs on tasks it spawns on the Tokio runtime that `start()` runs on, where Java takes a
`metadataRefreshExecutor`: the metadata refresh, every `metadata_refresh_interval` (60 seconds by default), the replica
heartbeats, every `heartbeat_interval`, and connection warmup. With long-tail retry, the retry budget is refilled by a
task that the first read starts on its own runtime. `close()` stops the refresh, the heartbeat rounds, the warmups and
the budget refill; a heartbeat already sent ends on its own within `heartbeat_request_timeout`. With
`ZkD2ServiceTransportFactory`, the ZooKeeper session runs on the runtime that called `connect()`, and each transport the
factory creates watches ZooKeeper from a task on the runtime that created it: the one the client is created on for the
cluster discovery service, and the one `start()` runs on for the server service. If the session's runtime stops, the
factory opens a new session at its next read; if a transport's runtime stops, that transport keeps its last hosts. A
read decodes its values on the runtime it runs on, where Java takes a `deserializationExecutor`: a single get on the
calling task, or with long-tail retry on the task the client runs each attempt on, and each batch-get and compute route
on Tokio's blocking pool, which the runtime builder's `max_blocking_threads` sizes.

`execution_context_provider` sets up the application's own context, such as a tracing span or thread-local values,
around that decoding, as Java's `ExecutionContextProvider` does. The client captures the context once per read, on the
task that called the read, and decodes each of the read's values under it, including the `Deserialize` implementation of
a typed read. Routing and the HTTP exchange do not run under it. An `HttpMiddleware` reads the context value passed to
the read instead, which the client attaches to each HTTP request it sends for the read. The background work belongs to
no read and runs under no captured context. Java also runs its streaming callbacks under the captured context. A Rust
stream hands its items over a channel that the caller reads on its own task, so no code of the caller's runs there.

## Metrics

The client records the Java Fast Client's OpenTelemetry metrics with Java's names, units, dimensions and dimension
values. It uses the global meter provider by default. Set `meter_provider` on the builder to use separate readers or
exporters for a client. `meter_name` only sets the instrumentation scope. Names are snake case
(`venice.fast_client.call_count`) by default; `metric_naming_format` switches them to camel or Pascal case. As in Java,
times are in `MILLISECOND` and everything else is in `NUMBER`, the meter is named `venice.fast_client`, in the same case
as the metrics, unless `meter_name` sets another name, and `venice.cluster.name` is `unknown_cluster` until the client
discovers the store's cluster.

As in Java, the per-replica `route.*` metrics, a series for every server the client reads from, are off by default.
`disable_route_metrics(false)` turns them on.

The output differs from Java's in four ways:

- `venice.fast_client.transport_time`, the time a request spends in the HTTP transport, has no Java counterpart.
- `route.call_time` times each route from its own request to its response. Java times every route of a read from the
  read's first request until the read completes, so its route times are close to the read's latency.
- Java's `request.timeout.*` metrics, which Java records when the application's wait for a read times out, are not
  recorded.
- A single get that its retry answers is recorded with the value it returned, as a 200 with one response key. Java
  records it as a 404 with none, because it counts the keys of the original attempt, which had not answered.

The client sets no histogram aggregation. On a meter provider without views, the SDK's default buckets (0, 5, 10, 25 ms
and up) put every read faster than 5 ms in one bucket. Java aggregates its latency and key-count histograms as base-2
exponential histograms (scale 5, at most 370 buckets) and its other histograms as minimum, maximum, count and sum only.
The `venice_client::metrics` module documentation lists both groups and shows the views that do the same.
