//! [`HttpProtocol`] against in-process servers: which HTTP version each
//! protocol setting speaks to plaintext HTTP/1.1, plaintext HTTP/2 (h2c) and
//! TLS servers, the `https://`-without-TLS error, and the HTTP/1.1 idle
//! connection cap.

use super::*;
use crate::config::client_config::ClientConfig;
use crate::config::client_config_builder::ConfigError;
use hyper::Version;
use hyper::body::Incoming;
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::convert::Infallible;
use std::sync::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

const ALPN_H2_AND_HTTP1: &[&[u8]] = &[b"h2", b"http/1.1"];

/// What an in-process test server speaks.
#[derive(Clone, Copy, Debug)]
enum Speaks {
    /// Plaintext HTTP/1.1 only.
    Http1,
    /// Plaintext HTTP/2 with prior knowledge (h2c) only.
    H2c,
    /// TLS offering these ALPN protocols: HTTP/2 when the handshake selects
    /// `h2`, HTTP/1.1 otherwise.
    Tls(&'static [&'static [u8]]),
}

/// A running test server and what it has seen.
struct TestServer {
    port: u16,
    /// HTTP version of every request it answered, in order.
    versions: Arc<Mutex<Vec<Version>>>,
    /// Connections open now.
    open: Arc<AtomicUsize>,
    /// Most connections that were open at once.
    peak: Arc<AtomicUsize>,
    /// The CA that issued its certificate, for [`Speaks::Tls`].
    ca: Option<CertificateDer<'static>>,
}

impl TestServer {
    fn url(&self, scheme: &str, path: &str) -> String {
        format!("{scheme}://127.0.0.1:{}{path}", self.port)
    }

    fn versions(&self) -> Vec<Version> {
        self.versions.lock().unwrap().clone()
    }

    fn open(&self) -> usize {
        self.open.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    /// A client TLS configuration that trusts this server's CA.
    fn client_tls_config(&self) -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.ca.clone().expect("a TLS server")).unwrap();
        rustls::ClientConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth()
    }
}

/// A CA and a certificate for 127.0.0.1 that it signed, generated per test.
struct TestCertificates {
    ca: CertificateDer<'static>,
    server: CertificateDer<'static>,
    server_key: PrivatePkcs8KeyDer<'static>,
}

impl TestCertificates {
    fn generate() -> Self {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "test CA");
        let ca = ca_params.self_signed(&ca_key).unwrap();

        let server_key = rcgen::KeyPair::generate().unwrap();
        let mut server_params =
            rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
        server_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "test server");
        let server = server_params.signed_by(&server_key, &ca, &ca_key).unwrap();

        Self {
            ca: ca.der().clone(),
            server: server.der().clone(),
            server_key: PrivatePkcs8KeyDer::from(server_key.serialize_der()),
        }
    }

    fn server_config(&self, alpn: &[&[u8]]) -> rustls::ServerConfig {
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![self.server.clone()],
                PrivateKeyDer::Pkcs8(self.server_key.clone_key()),
            )
            .unwrap();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        config
    }
}

/// Spawn a server that answers every request with `200 ok` after
/// `handler_delay`, counting its connections.
async fn spawn_server(speaks: Speaks, handler_delay: Duration) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (acceptor, ca) = match speaks {
        Speaks::Tls(alpn) => {
            let certificates = TestCertificates::generate();
            let acceptor = TlsAcceptor::from(Arc::new(certificates.server_config(alpn)));
            (Some(acceptor), Some(certificates.ca))
        }
        Speaks::Http1 | Speaks::H2c => (None, None),
    };
    let server = TestServer {
        port,
        versions: Arc::new(Mutex::new(Vec::new())),
        open: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
        ca,
    };
    let (versions, open, peak) = (
        Arc::clone(&server.versions),
        Arc::clone(&server.open),
        Arc::clone(&server.peak),
    );
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let now_open = open.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now_open, Ordering::SeqCst);
            let (versions, open, acceptor) =
                (Arc::clone(&versions), Arc::clone(&open), acceptor.clone());
            tokio::spawn(async move {
                serve_connection(stream, speaks, acceptor, versions, handler_delay).await;
                open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    server
}

/// Serve one connection until the client closes it.
async fn serve_connection(
    stream: TcpStream,
    speaks: Speaks,
    acceptor: Option<TlsAcceptor>,
    versions: Arc<Mutex<Vec<Version>>>,
    handler_delay: Duration,
) {
    let service = service_fn(move |request: hyper::Request<Incoming>| {
        let versions = Arc::clone(&versions);
        async move {
            versions.lock().unwrap().push(request.version());
            let _ = request.into_body().collect().await;
            tokio::time::sleep(handler_delay).await;
            Ok::<_, Infallible>(hyper::Response::new(Full::new(Bytes::from_static(b"ok"))))
        }
    });
    match speaks {
        Speaks::Http1 => {
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        }
        Speaks::H2c => {
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), service)
                .await;
        }
        Speaks::Tls(_) => {
            // A failed handshake (no common ALPN protocol, untrusted
            // certificate) just ends the connection.
            let Ok(tls) = acceptor.expect("TLS acceptor").accept(stream).await else {
                return;
            };
            let negotiated_h2 = tls.get_ref().1.alpn_protocol() == Some(&b"h2"[..]);
            let io = TokioIo::new(tls);
            if negotiated_h2 {
                let _ = http2::Builder::new(TokioExecutor::new())
                    .serve_connection(io, service)
                    .await;
            } else {
                let _ = http1::Builder::new().serve_connection(io, service).await;
            }
        }
    }
}

fn client(protocol: HttpProtocol, tls_config: Option<rustls::ClientConfig>) -> HyperHttpClient {
    HyperHttpClient::with_options(HttpClientOptions {
        tls_config,
        request_timeout: Duration::from_secs(10),
        protocol,
        ..HttpClientOptions::default()
    })
    .expect("valid HTTP client options")
}

/// Send a GET and a POST to `server` over `scheme`.
async fn get_and_post(
    client: &HyperHttpClient,
    server: &TestServer,
    scheme: &str,
) -> VeniceResult<()> {
    let get = client.get(&server.url(scheme, "/get")).await?;
    assert_eq!(get.body.as_ref(), b"ok");
    let post = client
        .post(
            &server.url(scheme, "/post"),
            HashMap::new(),
            b"keys".to_vec(),
        )
        .await?;
    assert_eq!(post.body.as_ref(), b"ok");
    Ok(())
}

// ========== Plaintext servers ==========

/// The open-source quickstart runs Venice in plaintext, where it speaks
/// HTTP/1.1 only.
#[tokio::test]
async fn test_auto_and_http1_reach_a_plaintext_http1_server() {
    for protocol in [HttpProtocol::Auto, HttpProtocol::Http1] {
        let server = spawn_server(Speaks::Http1, Duration::ZERO).await;
        get_and_post(&client(protocol, None), &server, "http")
            .await
            .unwrap_or_else(|e| panic!("{protocol:?}: {e}"));
        assert_eq!(
            server.versions(),
            [Version::HTTP_11, Version::HTTP_11],
            "{protocol:?}"
        );
    }
}

#[tokio::test]
async fn test_http2_reaches_a_plaintext_h2c_server() {
    let server = spawn_server(Speaks::H2c, Duration::ZERO).await;
    get_and_post(&client(HttpProtocol::Http2, None), &server, "http")
        .await
        .unwrap();
    assert_eq!(server.versions(), [Version::HTTP_2, Version::HTTP_2]);
}

// ========== TLS servers ==========

#[tokio::test]
async fn test_tls_server_offering_h2_and_http1() {
    for (protocol, expected) in [
        (HttpProtocol::Auto, Version::HTTP_2),
        (HttpProtocol::Http1, Version::HTTP_11),
        (HttpProtocol::Http2, Version::HTTP_2),
    ] {
        let server = spawn_server(Speaks::Tls(ALPN_H2_AND_HTTP1), Duration::ZERO).await;
        let client = client(protocol, Some(server.client_tls_config()));
        get_and_post(&client, &server, "https")
            .await
            .unwrap_or_else(|e| panic!("{protocol:?}: {e}"));
        assert_eq!(server.versions(), [expected, expected], "{protocol:?}");
    }
}

/// hyper-rustls refuses a TLS configuration that already lists ALPN
/// protocols; the client replaces them with the ones its protocol calls for.
#[tokio::test]
async fn test_caller_alpn_protocols_are_replaced() {
    let server = spawn_server(Speaks::Tls(ALPN_H2_AND_HTTP1), Duration::ZERO).await;
    let mut tls_config = server.client_tls_config();
    tls_config.alpn_protocols = vec![b"spdy/3".to_vec()];

    let preset = tls_config.clone();
    let direct = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        HttpsConnectorBuilder::new().with_tls_config(preset)
    }));
    assert!(
        direct.is_err(),
        "hyper-rustls panics on preset ALPN protocols"
    );

    client(HttpProtocol::Auto, Some(tls_config))
        .get(&server.url("https", "/get"))
        .await
        .unwrap();
    assert_eq!(server.versions(), [Version::HTTP_2]);
}

// ========== https:// without a TLS configuration ==========

#[tokio::test]
async fn test_https_without_tls_config_fails_before_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = client(HttpProtocol::Auto, None);
    let url = format!("https://127.0.0.1:{port}/storage/store/a2V5");

    let get = client.get(&url).await;
    let post = client.post(&url, HashMap::new(), b"keys".to_vec()).await;
    for result in [get, post] {
        match result {
            Err(VeniceError::ConfigError(message)) => {
                assert!(
                    message.contains("ClientConfigBuilder::tls_config"),
                    "the error names the fix: {message}"
                );
                assert!(
                    message.contains(&format!("https://127.0.0.1:{port}")),
                    "{message}"
                );
                assert!(
                    !message.contains("a2V5"),
                    "the path carries keys and stays out of the error: {message}"
                );
            }
            other => panic!("expected ConfigError, got {other:?}"),
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "no connection was attempted"
    );
}

#[test]
fn test_idle_cap_of_zero_is_rejected() {
    let result = ClientConfig::test_builder()
        .http1_max_idle_connections_per_host(0)
        .build();
    assert!(
        matches!(result, Err(ConfigError::InvalidConfig(ref message))
            if message.contains("http1_max_idle_connections_per_host")),
        "got {result:?}"
    );

    let options = HttpClientOptions {
        http1_max_idle_connections_per_host: 0,
        ..HttpClientOptions::default()
    };
    assert!(matches!(
        HyperHttpClient::with_options(options),
        Err(VeniceError::TransportError(_))
    ));
}

// ========== HTTP/1.1 idle connection cap ==========

const POOL_SIZE: usize = 2;
const IDLE_CAP: usize = 2;
const BURST: usize = 32;

/// Send `BURST` concurrent GETs to `server` through `client`.
async fn send_burst(client: &Arc<HyperHttpClient>, server: &TestServer) {
    let tasks: Vec<_> = (0..BURST)
        .map(|_| {
            let client = Arc::clone(client);
            let url = server.url("http", "/get");
            tokio::spawn(async move { client.get(&url).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
}

/// A client built with `protocol`, `POOL_SIZE` GET pool entries and `idle_cap`.
fn client_with_idle_cap(protocol: HttpProtocol, idle_cap: usize) -> Arc<HyperHttpClient> {
    let config = ClientConfig::test_builder()
        .http_protocol(protocol)
        .get_client_pool_size(POOL_SIZE)
        .http1_max_idle_connections_per_host(idle_cap)
        .build()
        .unwrap();
    Arc::clone(&config.http_client)
}

/// Over HTTP/1.1 every concurrent request needs its own connection. Once a
/// burst is over, each pool entry keeps at most the idle cap of them.
#[tokio::test]
async fn test_http1_idle_connections_are_capped_per_pool_entry() {
    for protocol in [HttpProtocol::Http1, HttpProtocol::Auto] {
        let server = spawn_server(Speaks::Http1, Duration::from_millis(50)).await;
        // Kept to the end: dropping the client closes all its connections.
        let client = client_with_idle_cap(protocol, IDLE_CAP);
        send_burst(&client, &server).await;
        assert!(
            server.peak() > IDLE_CAP * POOL_SIZE,
            "{protocol:?}: the burst held {} connections at once",
            server.peak()
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while server.open() > IDLE_CAP * POOL_SIZE && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            server.open() <= IDLE_CAP * POOL_SIZE,
            "{protocol:?}: {} connections still open, at most {} expected",
            server.open(),
            IDLE_CAP * POOL_SIZE
        );
        assert!(
            server.open() > 0,
            "{protocol:?}: the client keeps idle connections"
        );
        drop(client);
    }
}

// ========== Connection warmup ==========

/// `warm_up` opens, for each replica, the connection of the first GET entry and of the first POST
/// entry, the ones reads use whenever no entry is busy. Replicas warmed at once all get theirs, and
/// the first single get and batch get to each replica then open no new connection.
#[tokio::test]
async fn test_warm_up_opens_the_connections_sparse_reads_use() {
    for (speaks, protocol) in [
        (Speaks::H2c, HttpProtocol::Http2),
        (Speaks::Http1, HttpProtocol::Http1),
    ] {
        let mut servers = Vec::new();
        for _ in 0..4 {
            servers.push(spawn_server(speaks, Duration::ZERO).await);
        }
        let client = Arc::new(client(protocol, None));
        // All at once, as connection warmup sends them.
        let warmups: Vec<_> = servers
            .iter()
            .map(|server| {
                let (client, replica) = (Arc::clone(&client), server.url("http", ""));
                tokio::spawn(async move { client.warm_up(&replica).await })
            })
            .collect();
        for warmup in warmups {
            warmup.await.unwrap().unwrap();
        }
        let open: Vec<usize> = servers.iter().map(TestServer::open).collect();
        assert_eq!(
            open,
            vec![2; 4],
            "{protocol:?}: a GET and a POST connection each"
        );

        for server in &servers {
            get_and_post(&client, server, "http").await.unwrap();
        }
        let open: Vec<usize> = servers.iter().map(TestServer::open).collect();
        assert_eq!(open, vec![2; 4], "{protocol:?}: the reads reused them");
    }
}
