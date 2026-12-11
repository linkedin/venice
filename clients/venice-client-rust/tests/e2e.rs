//! End-to-end test against a running Venice cluster that announces its routers and servers to D2.
//!
//! It runs only when `VENICE_TEST_E2E_ZOOKEEPER` is set; otherwise it returns without checking
//! anything. `scripts/standalone-cluster.sh start` brings up such a cluster from this repository
//! and writes the variables to `$VENICE_E2E_DIR/env`:
//!
//! - `VENICE_TEST_E2E_ZOOKEEPER`: the ZooKeeper that the routers and servers announce D2 into.
//! - `VENICE_TEST_E2E_STORES`: comma-separated stores holding the quickstart sample data, string
//!   keys `"1"`..`"100"` with string values `"val1"`..`"val100"`.
//!
//! ```text
//! source "$VENICE_E2E_DIR/env" && cargo test --features zookeeper --test e2e
//! ```
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use apache_avro::Schema;
use apache_avro::types::Value;
use venice_client::client::{AvroFastClient, VeniceKey};
use venice_client::config::ClientConfig;
use venice_client::discovery::{ZkD2Config, ZkD2ServiceTransportFactory};
use venice_client::transport::NoContext;

/// Number of records in each store.
const RECORDS: usize = 100;

fn key(i: usize) -> VeniceKey<String> {
    VeniceKey::new(i.to_string())
}

fn expected(i: usize) -> Option<Value> {
    (1..=RECORDS)
        .contains(&i)
        .then(|| Value::String(format!("val{i}")))
}

async fn connect(zookeeper: &str, store: &str) -> AvroFastClient {
    let discovery = ZkD2ServiceTransportFactory::connect(ZkD2Config::new(zookeeper))
        .await
        .expect("connect to ZooKeeper");
    let config = ClientConfig::builder()
        .store_name(store)
        .service_transport_factory(Arc::new(discovery))
        .build()
        .expect("client config");
    let client = AvroFastClient::new(config).await.expect("create client");
    client.start().await.expect("start client");
    client
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_each_store_through_zookeeper_d2() {
    let Ok(zookeeper) = std::env::var("VENICE_TEST_E2E_ZOOKEEPER") else {
        eprintln!("VENICE_TEST_E2E_ZOOKEEPER is not set; skipping the end-to-end test");
        return;
    };
    let stores = std::env::var("VENICE_TEST_E2E_STORES").expect("VENICE_TEST_E2E_STORES");
    let _ = env_logger::builder().is_test(true).try_init();

    for store in stores.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let client = Arc::new(connect(&zookeeper, store).await);

        for i in [1, 50, RECORDS, RECORDS + 1] {
            let value = client.get(&key(i), &NoContext).await.expect("get");
            assert_eq!(value, expected(i), "{store}: get {i}");
        }
        let missing = VeniceKey::new("no-such-key".to_string());
        assert_eq!(
            client.get(&missing, &NoContext).await.expect("get"),
            None,
            "{store}: get a missing key"
        );

        // Every record, plus keys that do not exist.
        let keys: HashSet<_> = (1..=RECORDS + 10).map(key).collect();
        let found = client.batch_get(keys, &NoContext).await.expect("batch get");
        assert_eq!(found.len(), RECORDS, "{store}: batch get");
        for (k, value) in &found {
            let i: usize = k.inner().parse().expect("numeric key");
            assert_eq!(Some(value.clone()), expected(i), "{store}: batch get {i}");
        }

        let keys: HashSet<_> = [1, 2, 3, RECORDS + 1].into_iter().map(key).collect();
        let streamed = client
            .stream_batch_get_entities(keys, &NoContext)
            .await
            .expect("streaming batch get");
        assert!(streamed.is_full_response, "{store}: streaming batch get");
        assert_eq!(
            streamed.non_existing_keys,
            vec![key(RECORDS + 1)],
            "{store}"
        );
        assert_eq!(streamed.value_map.len(), 3, "{store}: streaming batch get");
        for (k, entity) in &streamed.value_map {
            let i: usize = k.inner().parse().expect("numeric key");
            let value = apache_avro::from_avro_datum(
                &Schema::String,
                &mut entity.avro_value.as_ref(),
                None,
            )
            .expect("string value");
            assert_eq!(Some(value), expected(i), "{store}: streaming batch get {i}");
        }

        // Concurrent single gets, enough to open several connections per server.
        let next = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let (client, next) = (client.clone(), next.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    if n >= 2_000 {
                        return;
                    }
                    let i = n % (RECORDS + 20) + 1;
                    let value = client.get(&key(i), &NoContext).await.expect("get");
                    assert_eq!(value, expected(i), "get {i}");
                }
            }));
        }
        for task in tasks {
            task.await.expect("get task");
        }

        client.close().await.expect("close client");
    }
}
