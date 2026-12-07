//! Reads keys from a Venice store, finding the store's cluster through the D2 registry in
//! ZooKeeper.
//!
//! The Venice routers and servers must announce themselves to D2 (`router.d2.announce.enabled`
//! and `server.d2.announce.enabled`), as they do in the Docker quickstart.
//!
//! ```text
//! cargo run --example read_store --features zookeeper -- <zookeeper> <store> <key>...
//! cargo run --example read_store --features zookeeper -- localhost:2181 test-store 1 2 3
//! ```
use std::collections::HashSet;
use std::sync::Arc;

use apache_avro::types::Value;
use venice_client::client::{AvroFastClient, VeniceKey};
use venice_client::config::ClientConfig;
use venice_client::discovery::{ZkD2Config, ZkD2ServiceTransportFactory};
use venice_client::transport::NoContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let mut args = std::env::args().skip(1);
    let (Some(zookeeper), Some(store)) = (args.next(), args.next()) else {
        eprintln!("usage: read_store <zookeeper> <store> <key>...");
        std::process::exit(2);
    };
    let keys: Vec<String> = args.collect();

    let discovery = ZkD2ServiceTransportFactory::connect(ZkD2Config::new(zookeeper)).await?;
    let config = ClientConfig::builder()
        .store_name(store)
        .service_transport_factory(Arc::new(discovery))
        .build()?;
    let client = AvroFastClient::new(config).await?;
    client.start().await?;

    for key in &keys {
        let value = client.get(&VeniceKey::new(key.clone()), &NoContext).await?;
        match value {
            Some(value) => println!("{key}: {}", show(&value)),
            None => println!("{key}: not found"),
        }
    }

    let batch: HashSet<VeniceKey<String>> = keys.iter().cloned().map(VeniceKey::new).collect();
    let found = client.batch_get(batch, &NoContext).await?;
    println!("batch get found {} of {} keys", found.len(), keys.len());

    client.close().await?;
    Ok(())
}

fn show(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}
