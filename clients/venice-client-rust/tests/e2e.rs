//! End-to-end test against a running Venice cluster that announces its routers and servers to D2.
//!
//! It runs only when `VENICE_TEST_E2E_ZOOKEEPER` is set; otherwise it returns without checking
//! anything. `scripts/standalone-cluster.sh start` brings up such a cluster from this repository
//! and writes the variables to `$VENICE_E2E_DIR/env`:
//!
//! - `VENICE_TEST_E2E_ZOOKEEPER`: the ZooKeeper that the routers and servers announce D2 into.
//! - `VENICE_TEST_E2E_STORES`: comma-separated stores holding the quickstart sample data, string
//!   keys `"1"`..`"100"` with string values `"val1"`..`"val100"`.
//! - `VENICE_TEST_E2E_COMPUTE_STORE`: a store with read compute enabled holding the members
//!   `scripts/ComputeStoreData.java` writes, keys `"member1"`..`"member20"`.
//!
//! ```text
//! source "$VENICE_E2E_DIR/env" && cargo test --features zookeeper --test e2e
//! ```
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use apache_avro::Schema;
use apache_avro::types::Value;
use venice_client::client::{AvroFastClient, ComputeValue, VeniceKey};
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

/// Number of members in the compute store, as `scripts/ComputeStoreData.java` writes them.
const MEMBERS: usize = 20;

/// Read compute against the members `scripts/ComputeStoreData.java` pushes, each built from its
/// number `i`. The server parses the result schema the client builds and checks each projected
/// field against the value schema, so this is where the result schema has to be exact: `name`
/// carries `avro.java.string`, `joined` a logical type, and `work` only refers to the record that
/// `home` defines.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn computes_on_the_servers_through_zookeeper_d2() {
    let (Ok(zookeeper), Ok(store)) = (
        std::env::var("VENICE_TEST_E2E_ZOOKEEPER"),
        std::env::var("VENICE_TEST_E2E_COMPUTE_STORE"),
    ) else {
        eprintln!("VENICE_TEST_E2E_COMPUTE_STORE is not set; skipping the compute end-to-end test");
        return;
    };
    let _ = env_logger::builder().is_test(true).try_init();
    let client = connect(&zookeeper, &store).await;
    let member = |i: usize| VeniceKey::new(format!("member{i}"));
    let keys: HashSet<_> = (1..=MEMBERS + 2).map(member).collect();
    let request = client
        .compute()
        .project(["name", "joined", "work"])
        .dot_product("embedding", vec![1.0, 0.0, 2.0], "dot")
        .cosine_similarity("embedding", vec![1.0, 1.0, 1.0], "cosine")
        .hadamard_product("embedding", vec![2.0, 2.0, 2.0], "product")
        .dot_product("nullable_embedding", vec![2.0, 3.0], "nullable_dot")
        .dot_product("embedding", vec![1.0], "short_dot")
        .count("tags", "tag_count");

    let results = request
        .execute(keys.clone(), &NoContext)
        .await
        .expect("compute");
    assert_eq!(results.len(), MEMBERS, "the two missing keys are left out");
    for i in 1..=MEMBERS {
        let result = &results[&member(i)];
        let f = i as f32;
        assert_eq!(
            result.get_string("name").expect("name"),
            format!("member {i}")
        );
        assert_eq!(result.get_int("joined").expect("joined"), 19_000 + i as i32);
        let work = if i % 2 == 1 {
            ComputeValue::Record(vec![
                (
                    "city".to_string(),
                    ComputeValue::String(format!("office {i}")),
                ),
                ("kind".to_string(), ComputeValue::Enum("WORK".to_string())),
            ])
        } else {
            ComputeValue::Null
        };
        assert_eq!(result.get("work").expect("work"), &work, "member{i}");
        assert_eq!(result.get_float("dot").expect("dot"), 3.0 * f + 4.0);
        let norm = (f * f + (f + 1.0).powi(2) + (f + 2.0).powi(2)).sqrt() * 3f32.sqrt();
        let cosine = result.get_float("cosine").expect("cosine");
        assert!(
            (cosine - (3.0 * f + 3.0) / norm).abs() < 1e-5,
            "member{i}: {cosine}"
        );
        assert_eq!(
            result.get_float_array("product").expect("product"),
            vec![2.0 * f, 2.0 * f + 2.0, 2.0 * f + 4.0]
        );
        if i % 3 == 0 {
            assert_eq!(
                result.get("nullable_dot").expect("nullable_dot"),
                &ComputeValue::Null
            );
        } else {
            assert_eq!(
                result.get_float("nullable_dot").expect("nullable_dot"),
                2.0 + 3.0 * f
            );
        }
        let err = result
            .get_float("short_dot")
            .expect_err("the vectors differ in length");
        assert!(
            err.to_string()
                .contains("size of dot product parameter is: 1"),
            "member{i}: {err}"
        );
        assert_eq!(
            result.get_int("tag_count").expect("tag_count"),
            (i % 4) as i32
        );
    }

    let streamed = request
        .streaming_execute(keys, &NoContext)
        .await
        .expect("streaming compute");
    assert!(streamed.is_full_response);
    assert_eq!(streamed.value_map.len(), MEMBERS);
    let mut missing = streamed.non_existing_keys;
    missing.sort_by(|a, b| a.inner().cmp(b.inner()));
    assert_eq!(missing, vec![member(MEMBERS + 1), member(MEMBERS + 2)]);

    client.close().await.expect("close client");
}
