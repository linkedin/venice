# VIP-7: Rust Fast Client

- **Status**: _Under Discussion_
- **Author(s)**: _Leo Li_
- **Pull Request**: [PR 3181](https://github.com/linkedin/venice/pull/3181)
- **Release**: _N/A_

## Introduction

The [Fast Client](../../user-guide/read-apis/fast-client.md) reads directly from Venice servers, without the router hop,
but it is only available on the JVM. LinkedIn has built a Rust implementation of the Fast Client that speaks the same
wire protocol and needs no server change. LinkedIn services use it, and LinkedIn's Python and Go clients are built on
it.

This VIP proposes to contribute the client to this repository under `clients/venice-client-rust` and to publish it as
`venice-client` to LinkedIn's JFrog Artifactory, where Venice's Java artifacts are published. The published crate covers
everything an open source deployment needs: discovery through the D2 registry in ZooKeeper that routers and servers
already announce into, TLS with any `rustls` configuration, and OpenTelemetry metrics named like the Java client's.
LinkedIn-specific integrations stay in a thin internal wrapper that depends on the published crate, so there is a single
implementation to maintain.

## Problem Statement

Applications that do not run on the JVM can read Venice only through the thin client and the routers, which adds a
network hop and a component to every read, or by running a JVM next to the application.

A non-JVM Fast Client is acceptable only if:

1. It uses the existing server and router endpoints and protocols, with no server change.
2. It works with an open source Venice deployment as documented, including the Docker quickstart.
3. It has no dependency on LinkedIn-internal libraries or services.
4. LinkedIn runs the published code, not a fork, so that fixes and features reach both.

## Scope

1. **What is in scope?**

   - The Fast Client read path, at parity with the Java Fast Client: single get, batch get (streaming), read compute,
     routing strategies (including Helix group aware routing), long-tail retry, instance health tracking, metadata
     fetching and refresh, schema evolution, and response decompression including ZSTD dictionaries.
   - Service discovery through the D2 registry in ZooKeeper, and through static host lists.
   - OpenTelemetry metrics.
   - A Rust CI workflow in this repository and publishing to LinkedIn's JFrog Artifactory.

2. **What is out of scope?**

   - Writes, Da Vinci and the thin client.
   - Python and Go bindings. They are built on this crate at LinkedIn and could follow in a later VIP.
   - Any change to servers, routers or controllers.

## Project Justification

1. **New use cases.** Rust services can read Venice directly, with the latency profile of the Fast Client and without a
   JVM. The same crate is the basis for bindings in other languages.
2. **Performance.** Reads skip the router hop and run without garbage collection pauses.
3. **Maintainability.** The client lives next to the protocol definitions it implements, so protocol changes and client
   changes can be reviewed together. LinkedIn maintains one implementation instead of an internal fork.
4. **Leverage.** The implementation is already written, tested and used by services at LinkedIn.

## Functional Specification

### Public API

The crate exposes the same concepts as the Java Fast Client. The sketch below shows the intended shape; exact names are
settled in the pull request that adds the crate.

```rust
use std::sync::Arc;
use venice_client::client::{AvroFastClient, VeniceKey};
use venice_client::config::ClientConfig;
use venice_client::discovery::{ZkD2Config, ZkD2ServiceTransportFactory};
use venice_client::transport::NoContext;

// Discovery: the ZooKeeper that routers and servers announce into.
let discovery = ZkD2ServiceTransportFactory::connect(ZkD2Config::new("zookeeper:2181")).await?;

let config = ClientConfig::builder()
    .store_name("my_store")
    .service_transport_factory(Arc::new(discovery))
    // Optional: any rustls::ClientConfig, e.g. with a client certificate for mutual TLS.
    .tls_config(rustls_config)
    .build()?;

let client = AvroFastClient::new(config).await?;
client.start().await?;

let value = client.get(&VeniceKey::new(key), &NoContext).await?; // Option<apache_avro::types::Value>
let values = client.batch_get(keys, &NoContext).await?;          // the keys that were found, with their values
client.close().await?;
```

Values are decoded with the schema they were written with, which the server reports with each value, as the Java Fast
Client does. Every call also takes a context value that the client attaches to each HTTP request it sends for that call,
so that HTTP middleware (tracing, request headers) can read it; `NoContext` when there is none.

### Configuration

Client settings mirror the Java `ClientConfig`: routing strategy, long-tail retry thresholds, instance health
thresholds, metadata refresh interval, request timeouts, and so on, with the same defaults.

By default the client uses HTTP/2 when it negotiates it over TLS and HTTP/1.1 otherwise. Storage nodes accept HTTP/2
only with SSL enabled, routers only when `router.http2.inbound.enabled` is set, and the quickstart cluster uses neither.
Applications can also require HTTP/2 or HTTP/1.1.

### Service discovery

The client calls two named services: the cluster discovery service (`venice-discovery` by default, announced by routers)
and the server service that the discovery response names for the store's cluster. A `ServiceTransportFactory` turns a
service name into hosts. Two implementations ship with the crate:

- `ZkD2ServiceTransportFactory` (cargo feature `zookeeper`) reads `/d2/services/<service>` and the hosts announced under
  `/d2/uris/<cluster>`, as written by `D2ConfigUtils` in routers and servers when `router.d2.announce.enabled` and
  `server.d2.announce.enabled` are set. It honors the service's path, prioritized schemes, banned hosts and host
  weights, and follows changes through ZooKeeper watches.
- `StaticServiceTransportFactory` takes fixed host lists, for tests or for deployments behind load balancers.

Applications with their own service discovery implement the trait.

### Errors

All operations return `Result<T, VeniceError>`. A missing key is `Ok(None)` for single gets and an absent entry for
batch gets, not an error. Errors distinguish configuration problems, service discovery failures, routing failures,
timeouts, rate limiting by the server, and transport errors.

### Metrics

The client records the metrics of the Java Fast Client's OpenTelemetry integration, with the same names and dimensions,
on the global OpenTelemetry meter provider; the application chooses the exporter. Names are snake case by default, as in
Java, and can be switched to camel or Pascal case like `VeniceOpenTelemetryMetricNamingFormat`. The crate starts on
`opentelemetry` 0.24, the version LinkedIn's services use; an application must install its meter provider through that
version for the metrics to reach it. Following newer `opentelemetry` releases is a follow-up.

## Proposed Design

### Repository layout

```
clients/venice-client-rust/
  Cargo.toml            crate `venice-client`
  src/                  client, routing, metadata, transport, discovery, metrics
  resources/schema/     protocol schemas used by the client (copies, see below)
  tests/, testdata/     end-to-end test and discovery fixtures
  examples/             reading a store
  scripts/              schema check, and a single-node cluster for the end-to-end test
```

The crate is not part of the Gradle build. Its CI workflow runs when files under `clients/venice-client-rust/` or the
protocol schemas under `internal/` change, and once a day on `main` to catch server changes that break the client. The
existing Java workflows keep running on every pull request, because they report the checks that `main` requires;
skipping their jobs for Rust-only changes is a possible follow-up, done at the job level so that the required checks
still report.

Protocol schemas (`MetadataResponseRecord`, `MultiGetResponseRecordV1`, the compute request and response records, and so
on) are embedded in the crate, because a published crate cannot reference files outside its directory. A CI check
compares every embedded copy with its source under `internal/` and fails on any difference, so the client cannot drift
from the protocol.

### Compatibility

Every embedded schema version is selected by the schema id the server reports, as the Java client does. A server newer
than the client can report a `MetadataResponseRecord` version the client does not embed; the client then reads it with
the newest version it has. That is only correct while each new version adds fields at the end of the top-level record,
as versions 5 and 6 do, so the same CI check verifies that every version under `internal/` newer than the embedded ones
has that shape. A version that does not fails CI, and the protocol change lands together with the client change.

### What stays at LinkedIn

LinkedIn's internal wrapper adds, on top of the published crate:

- service discovery through LinkedIn's internal control plane, implemented as a `ServiceTransportFactory`;
- workload identity and certificates, passed as a `rustls::ClientConfig`;
- request context propagation, attached to requests through the crate's request extensions and HTTP middleware hooks;
- integration with LinkedIn's schema registry, which converts values to protobuf for LinkedIn's applications.

The crate exposes these extension points as public, documented traits, so other users can plug in the equivalents from
their own environment.

### Versioning and publishing

The crate is versioned independently of Venice releases, with semantic versioning starting at `0.1.0`. It is published
to `venice-cargo`, a public Cargo repository on LinkedIn's JFrog Artifactory (`linkedin.jfrog.io`), where Venice's Java
artifacts are published too. Users add the registry to their Cargo configuration and depend on the crate from it, as
Java users add the JFrog Maven repository. A maintainer publishes a release by running a GitHub Actions workflow by
hand, which checks that the version in `Cargo.toml` is not in the registry yet, runs the tests and publishes with the
JFrog credentials that the Java release uses. Releases are not triggered by tags, because every tag pushed to this
repository starts the Java release build. Cargo records the commit of each published version.

Because the crate is not on crates.io, crates published on crates.io cannot depend on it, and docs.rs does not build its
documentation. The Rust page in the read APIs documentation covers usage.

### Alternatives considered

1. **A separate repository.** Simpler CI, but protocol changes and client changes could no longer be reviewed together,
   and the client would drift from the protocol unnoticed. Rejected.
2. **No registry support.** The client would still need the addresses of the servers that serve store metadata, which
   the Java Fast Client also finds through D2. Requiring every user to list them by hand would make the client harder to
   operate than the Java one. ZooKeeper support is an optional cargo feature, and the static factory covers deployments
   without ZooKeeper.
3. **Bindings to the Java client (JNI).** Brings the JVM back into the process, which is what non-JVM users want to
   avoid. Rejected.
4. **Publishing LinkedIn's crate as is.** It depends on LinkedIn-internal libraries for identity, service discovery,
   schema registry and request context, so it cannot build outside LinkedIn. Rejected in favor of the core and wrapper
   split described above.
5. **Publishing on crates.io.** The default registry for Rust crates, with documentation on docs.rs, and the only
   registry that crates on crates.io can depend on. It would need a crates.io account owned by LinkedIn, while JFrog
   already hosts LinkedIn's open source build artifacts, including Venice's Java artifacts. Rejected in favor of JFrog.

### Security

TLS is provided by `rustls` and configured by the application; mutual TLS is supported by passing a client certificate.
The client does not implement access control; servers enforce it as they do for the Java client. Dependencies are
checked by `cargo deny` (licenses and advisories) in CI.

## Development Milestones

1. VIP accepted.
2. Add the crate under `clients/venice-client-rust` with its CI workflow, including the end-to-end test against
   `venice-standalone` built from the same commit, and a Rust page in the read APIs documentation; not yet published.
3. Publish `0.1.0` to LinkedIn's JFrog Artifactory. LinkedIn's internal wrapper switches to the published crate.
4. (Later, separate VIP) Python and Go bindings.

## Test Plan

1. **Unit tests** for routing, retry, metadata handling, decoding, compression and discovery, carried over from the
   existing implementation.
2. **Integration tests** for ZooKeeper discovery against a real ZooKeeper (a service container in CI), using records in
   the exact format that rest.li writes.
3. **Protocol tests**: the schema drift check described above, and decoding of responses produced by the Java server
   code.
4. **End-to-end tests** against `venice-standalone` built from the same commit, with ZooKeeper and Kafka: push an
   uncompressed store and a `ZSTD_WITH_DICT` store with VPJ, then read them with single gets, batch gets and streaming
   batch gets and compare every value with what was pushed. Building the servers from the same commit, not a released
   image, is what catches a protocol change before it ships.
5. **Validation at LinkedIn**, where the internal wrapper runs on the published crate.

## References

- [Fast Client](../../user-guide/read-apis/fast-client.md)
- [VIP-3: Rust Server Read Path](vip-3.md)
- [Cargo: Registries](https://doc.rust-lang.org/cargo/reference/registries.html)
- [JFrog Artifactory: Cargo Repositories](https://docs.jfrog.com/artifactory/docs/cargo-repositories)
