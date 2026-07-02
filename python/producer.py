#!/usr/bin/env python3
"""Producer for a Redpanda stretch cluster (confluent-kafka / librdkafka).

librdkafka does not implement KIP-1123 rack-aware partitioning yet, so write
locality for Python producers comes from server-side leader pinning: pin the
topic's leaders to the region the producers run in
(see rpk/02-leader-pinning.sh). client.rack is set anyway so the config is
ready if/when librdkafka adds KIP-1123, and it documents where this client
runs.

Usage:
    BOOTSTRAP_SERVERS=redpanda-east-0:9092 CLIENT_RACK=east TOPIC=orders ./producer.py
"""

import os
import sys

from confluent_kafka import Producer

RACK = os.environ.get("CLIENT_RACK", "east")
TOPIC = os.environ.get("TOPIC", "orders")

producer = Producer(
    {
        "bootstrap.servers": os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092"),
        "client.rack": RACK,
        "acks": "all",
    }
)


def on_delivery(err, msg):
    if err is not None:
        print(f"delivery failed: {err}", file=sys.stderr)
    else:
        print(f"rack={RACK} -> partition={msg.partition()} offset={msg.offset()}")


for i in range(100):
    # No key, no explicit partition: with leader pinning, all partition
    # leaders (and therefore all produce traffic) stay in the pinned region.
    producer.produce(TOPIC, value=f"order-{i}".encode(), on_delivery=on_delivery)
    producer.poll(0)

producer.flush()
