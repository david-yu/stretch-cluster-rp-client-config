//! Follower-fetching consumer (KIP-392) for a Redpanda stretch cluster
//! (rust-rdkafka / librdkafka).
//!
//! `client.rack` enables follower fetching: with enable_rack_awareness=true
//! on the cluster and broker rack IDs set (see rpk/01-rack-awareness.sh),
//! fetches are served by a replica in this consumer's region when one exists,
//! instead of the (possibly remote) leader. librdkafka has supported this
//! since v1.2.0.
//!
//! ```sh
//! BOOTSTRAP_SERVERS=redpanda-west-0:9092 CLIENT_RACK=west TOPIC=orders cargo run --bin consumer
//! ```

use std::env;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() {
    let rack = env_or("CLIENT_RACK", "west");

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", env_or("BOOTSTRAP_SERVERS", "localhost:9092"))
        .set("group.id", env_or("GROUP_ID", "stretch-follower-fetch-demo"))
        .set("auto.offset.reset", "earliest")
        // Enables follower fetching: the leader redirects this consumer to a
        // replica whose broker rack matches.
        .set("client.rack", &rack)
        .create()
        .expect("consumer creation failed");

    consumer
        .subscribe(&[&env_or("TOPIC", "orders")])
        .expect("subscribe failed");

    loop {
        match consumer.recv().await {
            Ok(msg) => println!(
                "rack={rack} <- partition={} offset={} value={}",
                msg.partition(),
                msg.offset(),
                msg.payload()
                    .map(String::from_utf8_lossy)
                    .unwrap_or_default()
            ),
            Err(err) => eprintln!("consume error: {err}"),
        }
    }
}
