use super::*;
use http_body_util::Full;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

/// Spawn a one-shot HTTP/2 (h2c) test server that returns `status` and `body` for a single
/// connection. Returns the port the server is bound to.
async fn spawn_test_server(status: u16, body: &'static [u8]) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let io = hyper_util::rt::TokioIo::new(stream);
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                io,
                service_fn(
                    move |_req: hyper::Request<hyper::body::Incoming>| async move {
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(status)
                                .body(Full::new(Bytes::copy_from_slice(body)))
                                .unwrap(),
                        )
                    },
                ),
            )
            .await
            .ok();
    });
    port
}

#[tokio::test]
async fn test_hyper_http_client_invalid_url() {
    let client = HyperHttpClient::new_insecure();
    let result = client.get("not a valid url").await;
    assert!(matches!(result, Err(VeniceError::TransportError(_))));
}

#[tokio::test]
async fn test_hyper_http_client_empty_url() {
    let client = HyperHttpClient::new_insecure();
    let result = client.get("").await;
    assert!(matches!(result, Err(VeniceError::TransportError(_))));
}

#[tokio::test]
async fn test_hyper_http_client_connection_refused() {
    let client = HyperHttpClient::new_insecure();
    let result = client.get("http://localhost:0/test").await;
    assert!(
        matches!(result, Err(VeniceError::TransportError(_))),
        "expected TransportError, got: {result:?}"
    );
}

#[tokio::test]
async fn test_hyper_http_client_success_200() {
    let port = spawn_test_server(200, b"hello world").await;
    let client = HyperHttpClient::new_insecure();
    let result = client.get(&format!("http://127.0.0.1:{port}/test")).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().body.as_ref(), b"hello world");
}

#[tokio::test]
async fn test_hyper_http_client_empty_body_200() {
    let port = spawn_test_server(200, b"").await;
    let client = HyperHttpClient::new_insecure();
    let result = client.get(&format!("http://127.0.0.1:{port}/")).await;
    assert!(result.is_ok());
    assert!(result.unwrap().body.is_empty());
}

#[tokio::test]
async fn test_hyper_http_client_not_found_404() {
    let port = spawn_test_server(404, b"not found").await;
    let client = HyperHttpClient::new_insecure();
    let result = client
        .get(&format!("http://127.0.0.1:{port}/missing"))
        .await;
    assert!(
        matches!(result, Err(VeniceError::KeyNotFound)),
        "expected KeyNotFound for 404, got: {result:?}"
    );
}

#[tokio::test]
async fn test_hyper_http_client_server_error_500_reports_only_replica() {
    let port = spawn_test_server(500, b"internal server error").await;
    let client = HyperHttpClient::new_insecure();
    let replica = format!("127.0.0.1:{port}");
    let error = client
        .get(&format!(
            "http://{replica}/storage/test_v1/0/dGVzdA==?f=b64"
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, VeniceError::HttpStatus { status: 500, request_path } if request_path == &replica),
        "expected the status and replica without the request path"
    );
}

/// Per-request timeout surfaces as `VeniceError::Timeout`. The test server
/// accepts the TCP connection but never sends a response, so the hyper client
/// hangs until `request_timeout` elapses.
#[tokio::test]
async fn test_hyper_http_client_request_timeout_surfaces() {
    // Hanging server: accept one connection then sleep forever (no h2 handshake).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    let client = HyperHttpClient::new_insecure_with_timeout(std::time::Duration::from_millis(100));
    let result = client.get(&format!("http://127.0.0.1:{port}/hang")).await;
    assert!(
        matches!(result, Err(VeniceError::Timeout)),
        "expected Timeout, got: {result:?}"
    );
}

/// `collect_response_body_with_limit` must surface a `BodyExt::collect` failure as
/// [`VeniceError::TransportError`] with a "Failed to read response body"
/// message. Covers the error-mapping closure on the body-collection path.
///
/// The test server sends valid 200 HEADERS, then errors on the first body
/// frame poll. hyper resets the stream and the client sees HEADERS arrive
/// successfully (so `oneshot.await` returns Ok), then `BodyExt::collect`
/// returns Err — the path we're verifying.
#[tokio::test]
async fn test_hyper_http_client_body_collect_error_surfaces_as_transport_error() {
    use hyper::body::{Body, Frame};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// Body that streams via a channel: one good DATA frame followed by an
    /// error on the next poll. The channel ensures the first frame is
    /// produced asynchronously, giving HEADERS time to arrive at the client
    /// (so `oneshot.await` resolves Ok) before the error frame is polled —
    /// the failure then surfaces inside `BodyExt::collect`, the path under
    /// test.
    struct ChannelBody {
        rx: tokio::sync::mpsc::UnboundedReceiver<Result<Frame<Bytes>, std::io::Error>>,
    }
    impl Body for ChannelBody {
        type Data = Bytes;
        type Error = std::io::Error;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            self.rx.poll_recv(cx)
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let io = hyper_util::rt::TokioIo::new(stream);
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                io,
                service_fn(|_req: hyper::Request<hyper::body::Incoming>| async move {
                    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                    // Drive the body asynchronously so HEADERS land before the
                    // error frame is sent.
                    tokio::spawn(async move {
                        tx.send(Ok(Frame::data(Bytes::from_static(b"hi")))).ok();
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        tx.send(Err(std::io::Error::other("simulated body read failure")))
                            .ok();
                    });
                    Ok::<_, std::convert::Infallible>(
                        hyper::Response::builder()
                            .status(200)
                            .body(ChannelBody { rx })
                            .unwrap(),
                    )
                }),
            )
            .await
            .ok();
    });

    let client = HyperHttpClient::new_insecure();
    let result = client.get(&format!("http://127.0.0.1:{port}/test")).await;
    match result {
        Err(VeniceError::TransportError(e)) => {
            let msg = format!("{e}");
            assert!(
                msg.contains("Failed to read response body"),
                "error message should mention body read failure, got: {msg}"
            );
        }
        other => panic!("expected TransportError on body collect failure, got: {other:?}"),
    }
}

/// The transport caps each response body (`max_response_size`) while reading it, instead of
/// buffering an unbounded payload, as Java's R2 client does with its `http.maxResponseSize`.
#[tokio::test]
async fn test_collect_response_body_enforces_max_response_size() {
    let port = spawn_test_server(200, b"four").await;
    let _ = ring_provider().install_default();
    let tls_config = rustls::ClientConfig::builder()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    let client = Client::builder(TokioExecutor::new())
        .timer(TokioTimer::new())
        .http2_only(true)
        .build::<_, Empty<Bytes>>(build_https_connector(tls_config, HttpProtocol::Http2));
    let uri: hyper::Uri = format!("http://127.0.0.1:{port}/limited").parse().unwrap();
    let response = client
        .request(
            Request::builder()
                .method(hyper::Method::GET)
                .uri(uri)
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();

    let result = collect_response_body_with_limit(response, "/limited", 3).await;
    match result {
        Err(VeniceError::TransportError(e)) => {
            assert!(
                format!("{e}").contains("exceeded maxResponseSize"),
                "expected maxResponseSize message, got {e}"
            );
        }
        Ok(_) => panic!("expected maxResponseSize transport error, got success"),
        Err(e) => panic!("expected maxResponseSize transport error, got {e}"),
    }
}

// ========== check_http_status tests ==========

#[test]
fn test_check_http_status_200_ok() {
    assert!(check_http_status(hyper::StatusCode::OK, "/path").is_ok());
}

#[test]
fn test_check_http_status_204_succeeds() {
    assert!(check_http_status(hyper::StatusCode::NO_CONTENT, "/path").is_ok());
}

#[test]
fn test_check_http_status_404_returns_key_not_found() {
    let result = check_http_status(hyper::StatusCode::NOT_FOUND, "/path");
    assert!(matches!(result, Err(VeniceError::KeyNotFound)));
}

#[test]
fn test_check_http_status_429_returns_rate_exceeded() {
    let result = check_http_status(hyper::StatusCode::TOO_MANY_REQUESTS, "/path");
    assert!(matches!(result, Err(VeniceError::RateExceeded)));
}

/// Every non-success status other than the two with dedicated variants keeps its code, so the
/// health monitor and route metrics see what the server actually said.
#[test]
fn test_check_http_status_preserves_generic_error_statuses() {
    for code in [500u16, 502, 503] {
        let result = check_http_status(hyper::StatusCode::from_u16(code).unwrap(), "/path");
        assert!(
            matches!(result, Err(VeniceError::HttpStatus { status, .. }) if status == code),
            "status {code} must be preserved, got {result:?}"
        );
    }
}

/// The server's explicit overload status must reach the health monitor: the load controller
/// keys off it, so flattening it into a generic transport error would make shedding inert.
#[test]
fn test_check_http_status_preserves_server_overload_status() {
    let result = check_http_status(hyper::StatusCode::from_u16(529).unwrap(), "/path");
    assert!(matches!(
        result,
        Err(VeniceError::HttpStatus { status: 529, .. })
    ));
}

// ========== parse_venice_headers tests ==========

use hyper::header::HeaderMap;

#[test]
fn test_parse_venice_headers_both_present() {
    let mut headers = HeaderMap::new();
    headers.insert("X-VENICE-SCHEMA-ID", "5".parse().unwrap());
    headers.insert("X-VENICE-COMPRESSION-STRATEGY", "2".parse().unwrap());

    let (schema_id, compression) = parse_venice_headers(&headers).unwrap();
    assert_eq!(schema_id, 5);
    assert_eq!(compression, CompressionStrategy::Zstd);
}

#[test]
fn test_parse_venice_headers_missing_defaults() {
    let headers = HeaderMap::new();

    let (schema_id, compression) = parse_venice_headers(&headers).unwrap();
    assert_eq!(schema_id, INVALID_VALUE_SCHEMA_ID);
    assert_eq!(compression, CompressionStrategy::NoOp);
}

/// A schema id header that is present but not an integer fails the response, as Java's
/// `Integer.parseInt(schemaIdHeader)` throws (R2TransportClient), instead of giving a successful
/// read with schema id -1. An absent header still gives -1 (see the test above).
#[test]
fn test_parse_venice_headers_unparseable_schema_id_fails() {
    for value in ["not-a-number", "1.5", "99999999999"] {
        let mut headers = HeaderMap::new();
        headers.insert("X-VENICE-SCHEMA-ID", value.parse().unwrap());
        let err = parse_venice_headers(&headers).expect_err(value);
        assert!(
            matches!(err, VeniceError::TransportError(ref e) if e.to_string().contains("X-VENICE-SCHEMA-ID")),
            "{value}: {err:?}"
        );
    }
}

/// A compression strategy header that is present but not a strategy this client knows fails
/// the response instead of being read as uncompressed.
#[test]
fn test_parse_venice_headers_unknown_compression_fails() {
    for value in ["bad", "99"] {
        let mut headers = HeaderMap::new();
        headers.insert("X-VENICE-COMPRESSION-STRATEGY", value.parse().unwrap());
        let err = parse_venice_headers(&headers).expect_err(value);
        assert!(
            matches!(err, VeniceError::TransportError(ref e) if e.to_string().contains("X-VENICE-COMPRESSION-STRATEGY")),
            "{value}: {err:?}"
        );
    }
}

#[test]
fn test_parse_venice_headers_all_compression_variants() {
    for (value, expected) in [
        (0, CompressionStrategy::NoOp),
        (1, CompressionStrategy::Gzip),
        (2, CompressionStrategy::Zstd),
        (3, CompressionStrategy::ZstdWithDict),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-VENICE-COMPRESSION-STRATEGY",
            value.to_string().parse().unwrap(),
        );
        let (_, compression) = parse_venice_headers(&headers).unwrap();
        assert_eq!(
            compression, expected,
            "compression value {value} should map to {expected:?}"
        );
    }
}

// ========== HyperHttpClient::new / new tests ==========

/// `new` with the default TLS configuration (no trusted roots, no client
/// certificate) must succeed: it needs nothing on disk.
#[test]
fn test_hyper_http_client_new_default_tls_config_succeeds() {
    let result = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        DEFAULT_GET_CLIENT_POOL_SIZE,
        DEFAULT_POST_CLIENT_POOL_SIZE,
    );
    assert!(result.is_ok(), "new(default_tls_config()) should succeed");
}

/// A client built via `new(default_tls_config())` must be able to make a
/// successful HTTP/2 request to a plain h2c server (the connector is configured
/// with `.https_or_http()` so TLS is not required for `http://` URLs).
#[tokio::test]
async fn test_hyper_http_client_new_can_make_http_request() {
    let port = spawn_test_server(200, b"tls-options-ok").await;
    let client = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        DEFAULT_GET_CLIENT_POOL_SIZE,
        DEFAULT_POST_CLIENT_POOL_SIZE,
    )
    .expect("client build failed");
    let result = client.get(&format!("http://127.0.0.1:{port}/test")).await;
    assert!(result.is_ok(), "expected Ok, got: {result:?}");
    assert_eq!(result.unwrap().body.as_ref(), b"tls-options-ok");
}

// ========== Parallel client pool tests ==========

/// Custom GET/POST pool sizes passed to `new` must flow all the way through
/// `build_client` and end up as the actual `Vec` lengths. Pick values that
/// differ from each other and from both defaults so a regression that
/// silently substitutes a default or swaps the two arguments fails this
/// test.
#[test]
fn test_hyper_http_client_new_honors_custom_pool_sizes() {
    let client = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        8,
        2,
    )
    .expect("client build failed");
    assert_eq!(client.get_clients.len(), 8, "GET pool should size to 8");
    assert_eq!(client.post_clients.len(), 2, "POST pool should size to 2");
}

/// Pool sizes must be in `1..=MAX_HYPER_CLIENT_POOL_SIZE`. Zero would
/// leave no selectable client on the first request; values past
/// the cap are almost always a config typo and would silently allocate that
/// many connection tasks. Both bounds are enforced at construction so the
/// misconfiguration fails fast at startup, not on the hot path.
#[test]
fn test_hyper_http_client_new_rejects_out_of_range_pool_sizes() {
    let zero_get = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        0,
        DEFAULT_POST_CLIENT_POOL_SIZE,
    );
    assert!(zero_get.is_err(), "get_pool_size=0 should be rejected");

    let zero_post = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        DEFAULT_GET_CLIENT_POOL_SIZE,
        0,
    );
    assert!(zero_post.is_err(), "post_pool_size=0 should be rejected");

    let huge_get = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        MAX_HYPER_CLIENT_POOL_SIZE + 1,
        DEFAULT_POST_CLIENT_POOL_SIZE,
    );
    assert!(
        huge_get.is_err(),
        "get_pool_size > MAX_HYPER_CLIENT_POOL_SIZE should be rejected"
    );

    let huge_post = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        DEFAULT_GET_CLIENT_POOL_SIZE,
        MAX_HYPER_CLIENT_POOL_SIZE + 1,
    );
    assert!(
        huge_post.is_err(),
        "post_pool_size > MAX_HYPER_CLIENT_POOL_SIZE should be rejected"
    );

    // The cap itself is a valid value — `..=MAX`, not `..MAX`. Only one
    // side at MAX is needed to prove inclusive bound semantics; the
    // validation code is symmetric and the MAX+1 cases above already cover
    // both sides. Keeping the other side at `1` halves the allocated
    // hyper-client / connection-task count for this test.
    let at_cap = HyperHttpClient::new(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        MAX_HYPER_CLIENT_POOL_SIZE,
        1,
    );
    assert!(
        at_cap.is_ok(),
        "pool size equal to MAX_HYPER_CLIENT_POOL_SIZE should be accepted"
    );
}

/// `max_response_size` caps the bodies the client reads, and zero, which would fail every
/// response with a body, is rejected at construction.
#[tokio::test]
async fn test_hyper_http_client_applies_its_max_response_size() {
    let port = spawn_test_server(200, b"four").await;
    let client = HyperHttpClient::with_options(HttpClientOptions {
        protocol: HttpProtocol::Http2,
        max_response_size: 3,
        ..HttpClientOptions::default()
    })
    .expect("client build failed");
    match client
        .get(&format!("http://127.0.0.1:{port}/limited"))
        .await
    {
        Err(VeniceError::TransportError(e)) => assert!(
            format!("{e}").contains("exceeded maxResponseSize"),
            "expected the size limit, got {e}"
        ),
        other => panic!("expected the size limit to fail the request, got {other:?}"),
    }

    let options = HttpClientOptions {
        max_response_size: 0,
        ..HttpClientOptions::default()
    };
    assert!(
        matches!(HyperHttpClient::with_options(options), Err(VeniceError::TransportError(ref e)) if e.to_string().contains("max_response_size")),
        "a zero max_response_size must be rejected"
    );
}

/// A zero request timeout would fail every request at once with `Timeout`, so it is rejected at
/// construction like the pool sizes.
#[test]
fn test_hyper_http_client_rejects_a_zero_request_timeout() {
    let options = HttpClientOptions {
        request_timeout: std::time::Duration::ZERO,
        ..HttpClientOptions::default()
    };
    assert!(
        matches!(HyperHttpClient::with_options(options), Err(VeniceError::TransportError(ref e)) if e.to_string().contains("request_timeout")),
        "a zero request_timeout must be rejected"
    );
}

/// The transport must build a parallel pool of GET clients sized to
/// [`DEFAULT_GET_CLIENT_POOL_SIZE`] and a parallel pool of POST clients sized
/// to [`DEFAULT_POST_CLIENT_POOL_SIZE`] — both default to spreading across
/// connection tasks (see that constant's doc comment for why POST used to
/// default differently). Verifying both pools catches regressions where one
/// of the two builders is changed without the other.
#[test]
fn test_hyper_http_client_pool_size_matches_constant() {
    let client = HyperHttpClient::new_insecure();
    assert_eq!(
        client.get_clients.len(),
        DEFAULT_GET_CLIENT_POOL_SIZE,
        "GET pool should be sized to DEFAULT_GET_CLIENT_POOL_SIZE"
    );
    assert_eq!(
        client.post_clients.len(),
        DEFAULT_POST_CLIENT_POOL_SIZE,
        "POST pool should be sized to DEFAULT_POST_CLIENT_POOL_SIZE"
    );
}

// ========== least_loaded_index tests ==========
//
// Replaced round-robin (`next_client_index`) with demand-driven selection:
// see `least_loaded_index`'s doc comment in transport_client.rs for why.
// `PoolEntry<()>` is used directly here — `least_loaded_index` only reads
// `in_flight`, never `client`, so a dummy unit-type client keeps these tests
// independent of any real connection setup.

/// All entries equally loaded (the common case: nothing in flight) must
/// break the tie toward the lowest index — this is what makes sparse,
/// non-concurrent traffic always reuse the same entry instead of cycling
/// through the whole pool the way round-robin would.
#[test]
fn test_least_loaded_index_ties_broken_to_lowest_index() {
    let pool: Vec<PoolEntry<()>> = (0..4)
        .map(|_| PoolEntry {
            client: (),
            in_flight: AtomicUsize::new(0),
        })
        .collect();
    assert_eq!(least_loaded_index(&pool), 0);
}

/// A genuinely busy entry must be passed over for an idle one, regardless
/// of index order — this is the half of the mechanism that lets the pool
/// spread under real concurrent load.
#[test]
fn test_least_loaded_index_picks_idle_entry_over_busy_one() {
    let counts = [3, 0, 1, 2];
    let pool: Vec<PoolEntry<()>> = counts
        .iter()
        .map(|&c| PoolEntry {
            client: (),
            in_flight: AtomicUsize::new(c),
        })
        .collect();
    assert_eq!(
        least_loaded_index(&pool),
        1,
        "index 1 has the fewest in-flight requests (0)"
    );
}

/// A single-entry pool always returns index 0 regardless of load — the
/// degenerate case where there's nothing to balance across.
#[test]
fn test_least_loaded_index_single_entry_pool() {
    let pool = vec![PoolEntry {
        client: (),
        in_flight: AtomicUsize::new(5),
    }];
    assert_eq!(least_loaded_index(&pool), 0);
}

/// `InFlightGuard::acquire` increments on construction and decrements on
/// drop — the RAII mechanism the real request path relies on to keep
/// counts accurate across success, error, and timeout/cancellation alike.
#[test]
fn test_in_flight_guard_increments_and_decrements() {
    let counter = AtomicUsize::new(0);
    {
        let _guard = InFlightGuard::acquire(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        {
            let _guard2 = InFlightGuard::acquire(&counter);
            assert_eq!(counter.load(Ordering::Relaxed), 2);
        }
        assert_eq!(
            counter.load(Ordering::Relaxed),
            1,
            "dropping one guard should release only its own slot"
        );
    }
    assert_eq!(counter.load(Ordering::Relaxed), 0);
}

/// Selection and acquisition must be atomic: while earlier guards are still
/// alive, later acquires should move to the next idle entry instead of
/// stampeding onto index 0 from the same all-zero snapshot. Once guards are
/// dropped, sparse traffic should again reuse index 0.
#[test]
fn test_acquire_least_loaded_client_spreads_outstanding_requests() {
    let pool: Vec<PoolEntry<usize>> = (0..4)
        .map(|i| PoolEntry {
            client: i,
            in_flight: AtomicUsize::new(0),
        })
        .collect();

    let mut selected = Vec::new();
    let mut guards = Vec::new();
    for _ in 0..4 {
        let (client_index, guard) = acquire_least_loaded_client(&pool);
        selected.push(client_index);
        guards.push(guard);
    }

    assert_eq!(
        selected,
        vec![0, 1, 2, 3],
        "outstanding acquires should spread across idle pool entries"
    );
    drop(guards);

    let (client_index, _guard) = acquire_least_loaded_client(&pool);
    assert_eq!(
        client_index, 0,
        "after all guards drop, all-zero ties should reuse the first entry"
    );
}

// ========== HTTP request header verification tests ==========

/// Spawn a one-shot HTTP/2 (h2c) test server that captures request headers
/// and returns them via a shared `Arc<Mutex<>>`.
async fn spawn_header_capturing_server() -> (u16, Arc<Mutex<Option<HeaderMap>>>) {
    let captured_headers: Arc<Mutex<Option<HeaderMap>>> = Arc::new(Mutex::new(None));
    let headers_clone = captured_headers.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let io = hyper_util::rt::TokioIo::new(stream);
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                io,
                service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let headers_ref = headers_clone.clone();
                    async move {
                        *headers_ref.lock().unwrap() = Some(req.headers().clone());
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(200)
                                .body(Full::new(Bytes::from_static(b"ok")))
                                .unwrap(),
                        )
                    }
                }),
            )
            .await
            .ok();
    });
    (port, captured_headers)
}

// ========== post / post_with_context tests ==========

#[tokio::test]
async fn test_post_success_200() {
    let port = spawn_test_server(200, b"post-ok").await;
    let client = HyperHttpClient::new_insecure();
    let mut headers = HashMap::new();
    headers.insert("X-VENICE-KEY-COUNT".to_string(), "3".to_string());
    let result = client
        .post(
            &format!("http://127.0.0.1:{port}/storage/store_v1"),
            headers,
            b"request-body".to_vec(),
        )
        .await;
    assert!(result.is_ok(), "expected Ok, got: {result:?}");
    assert_eq!(result.unwrap().body.as_ref(), b"post-ok");
}

#[tokio::test]
async fn test_post_not_found_404() {
    let port = spawn_test_server(404, b"not found").await;
    let client = HyperHttpClient::new_insecure();
    let result = client
        .post(
            &format!("http://127.0.0.1:{port}/storage/store_v1"),
            HashMap::new(),
            vec![],
        )
        .await;
    assert!(
        matches!(result, Err(VeniceError::KeyNotFound)),
        "expected KeyNotFound for 404, got: {result:?}"
    );
}

#[tokio::test]
async fn test_post_server_error_500() {
    let port = spawn_test_server(500, b"error").await;
    let client = HyperHttpClient::new_insecure();
    let result = client
        .post(
            &format!("http://127.0.0.1:{port}/storage/store_v1"),
            HashMap::new(),
            vec![],
        )
        .await;
    assert!(matches!(
        result,
        Err(VeniceError::HttpStatus { status: 500, .. })
    ));
}

#[tokio::test]
async fn test_post_invalid_url() {
    let client = HyperHttpClient::new_insecure();
    let result = client.post("not a valid url", HashMap::new(), vec![]).await;
    assert!(matches!(result, Err(VeniceError::TransportError(_))));
}

#[tokio::test]
async fn test_post_connection_refused() {
    let client = HyperHttpClient::new_insecure();
    let result = client
        .post(
            // TCP port 0 is reserved and cannot be assigned to a listening server, avoiding
            // a race where another parallel test reuses a released ephemeral port.
            "http://localhost:0/test",
            HashMap::new(),
            vec![],
        )
        .await;
    assert!(
        matches!(result, Err(VeniceError::TransportError(_))),
        "expected TransportError, got: {result:?}"
    );
}

/// Verify that POST forwards custom headers to the server.
#[tokio::test]
async fn test_post_sends_custom_headers() {
    let (port, captured_headers) = spawn_header_capturing_server().await;
    let client = HyperHttpClient::new_insecure();
    let mut headers = HashMap::new();
    headers.insert("X-VENICE-API-VERSION".to_string(), "1".to_string());
    headers.insert("X-VENICE-KEY-COUNT".to_string(), "5".to_string());

    let result = client
        .post(
            &format!("http://127.0.0.1:{port}/storage/store_v1"),
            headers,
            b"body".to_vec(),
        )
        .await;
    assert!(result.is_ok(), "expected Ok, got: {result:?}");

    let headers = captured_headers.lock().unwrap();
    let headers = headers.as_ref().expect("headers should have been captured");
    assert_eq!(
        headers
            .get("x-venice-api-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "1"
    );
    assert_eq!(
        headers.get("x-venice-key-count").unwrap().to_str().unwrap(),
        "5"
    );
    assert_eq!(
        headers.get("content-type").unwrap().to_str().unwrap(),
        "application/octet-stream"
    );
}

// ========== Per-call context and HTTP middleware ==========

#[derive(Clone, Debug, PartialEq)]
struct TraceId(u64);

type Seen = Arc<Mutex<Vec<Option<TraceId>>>>;

/// Middleware recording, per request, the [`TraceId`] the request carried in
/// its extensions.
#[derive(Debug, Default)]
struct RecordingMiddleware {
    seen_get: Seen,
    seen_post: Seen,
}

fn recording<B: Send + 'static>(inner: BoxHttpService<B>, seen: Seen) -> BoxHttpService<B> {
    BoxCloneSyncService::new(
        tower::ServiceBuilder::new()
            .map_request(move |request: hyper::Request<B>| {
                seen.lock()
                    .unwrap()
                    .push(request.extensions().get::<TraceId>().cloned());
                request
            })
            .service(inner),
    )
}

impl HttpMiddleware for RecordingMiddleware {
    fn wrap_get(&self, inner: BoxHttpService<Empty<Bytes>>) -> BoxHttpService<Empty<Bytes>> {
        recording(inner, Arc::clone(&self.seen_get))
    }

    fn wrap_post(&self, inner: BoxHttpService<Full<Bytes>>) -> BoxHttpService<Full<Bytes>> {
        recording(inner, Arc::clone(&self.seen_post))
    }
}

/// A client with one GET and one POST connection, both wrapped by `middleware`.
fn client_with_middleware(middleware: &Arc<RecordingMiddleware>) -> HyperHttpClient {
    HyperHttpClient::new_with_middleware(
        default_tls_config().unwrap(),
        std::time::Duration::from_secs(10),
        1,
        1,
        Some(Arc::clone(middleware) as Arc<dyn HttpMiddleware>),
    )
    .expect("client build failed")
}

#[tokio::test]
async fn test_call_context_reaches_the_middleware_on_get_and_post() {
    let get_port = spawn_test_server(200, b"get-ok").await;
    let post_port = spawn_test_server(200, b"post-ok").await;
    let middleware = Arc::new(RecordingMiddleware::default());
    let client = client_with_middleware(&middleware);
    let ctx = CallContext::new(&TraceId(7));

    let get = client
        .get_with_context(&format!("http://127.0.0.1:{get_port}/a"), &ctx)
        .await
        .expect("GET succeeds");
    let post = client
        .post_with_context(
            &format!("http://127.0.0.1:{post_port}/b"),
            &ctx,
            HashMap::new(),
            b"body".to_vec(),
        )
        .await
        .expect("POST succeeds");

    // The requests went through to the server after the middleware saw them.
    assert_eq!(get.body.as_ref(), b"get-ok");
    assert_eq!(post.body.as_ref(), b"post-ok");
    assert_eq!(*middleware.seen_get.lock().unwrap(), vec![Some(TraceId(7))]);
    assert_eq!(
        *middleware.seen_post.lock().unwrap(),
        vec![Some(TraceId(7))]
    );
}

#[tokio::test]
async fn test_requests_without_a_context_carry_no_extension() {
    let get_port = spawn_test_server(200, b"ok").await;
    let post_port = spawn_test_server(200, b"ok").await;
    let middleware = Arc::new(RecordingMiddleware::default());
    let client = client_with_middleware(&middleware);
    let get_url = format!("http://127.0.0.1:{get_port}/a");

    client.get(&get_url).await.expect("GET succeeds");
    client
        .get_with_context(&get_url, &CallContext::new(&crate::transport::NoContext))
        .await
        .expect("GET succeeds");
    client
        .post(
            &format!("http://127.0.0.1:{post_port}/b"),
            HashMap::new(),
            vec![],
        )
        .await
        .expect("POST succeeds");

    assert_eq!(*middleware.seen_get.lock().unwrap(), vec![None, None]);
    assert_eq!(*middleware.seen_post.lock().unwrap(), vec![None]);
}
