//! Producer for a Redpanda stretch cluster (rust-rdkafka / librdkafka).
//!
//! librdkafka does not implement KIP-1123 rack-aware partitioning yet, so
//! write locality for Rust producers comes from server-side leader pinning:
//! pin the topic's leaders to the region the producers run in
//! (see rpk/02-leader-pinning.sh). `client.rack` is set anyway so the config
//! is ready if/when librdkafka adds KIP-1123.
//!
//! ```sh
//! BOOTSTRAP_SERVERS=redpanda-east-0:9092 CLIENT_RACK=east TOPIC=orders cargo run --bin producer
//! ```

use std::env;
use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() {
    let rack = env_or("CLIENT_RACK", "east");
    let topic = env_or("TOPIC", "orders");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", env_or("BOOTSTRAP_SERVERS", "localhost:9092"))
        .set("client.rack", &rack)
        .set("acks", "all")
        .create()
        .expect("producer creation failed");

    for i in 0..100 {
        // No key, no explicit partition: with leader pinning, all partition
        // leaders (and therefore all produce traffic) stay in the pinned
        // region.
        let value = format!("order-{i}");
        let record = FutureRecord::<(), _>::to(&topic).payload(&value);
        match producer.send(record, Duration::from_secs(10)).await {
            Ok((partition, offset)) => {
                println!("rack={rack} -> partition={partition} offset={offset}")
            }
            Err((err, _)) => eprintln!("produce failed: {err}"),
        }
    }
}
