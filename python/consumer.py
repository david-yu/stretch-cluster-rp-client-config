#!/usr/bin/env python3
"""Follower-fetching consumer (KIP-392) for a Redpanda stretch cluster
(confluent-kafka / librdkafka).

client.rack enables follower fetching: with enable_rack_awareness=true on the
cluster and broker rack IDs set (see rpk/01-rack-awareness.sh), fetches are
served by a replica in this consumer's region when one exists, instead of the
(possibly remote) leader. librdkafka has supported this since v1.2.0.

Usage:
    BOOTSTRAP_SERVERS=redpanda-west-0:9092 CLIENT_RACK=west TOPIC=orders ./consumer.py
"""

import os
import sys

from confluent_kafka import Consumer

RACK = os.environ.get("CLIENT_RACK", "west")

consumer = Consumer(
    {
        "bootstrap.servers": os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": os.environ.get("GROUP_ID", "stretch-follower-fetch-demo"),
        "auto.offset.reset": "earliest",
        # Enables follower fetching: the leader redirects this consumer to a
        # replica whose broker rack matches.
        "client.rack": RACK,
    }
)
consumer.subscribe([os.environ.get("TOPIC", "orders")])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"consume error: {msg.error()}", file=sys.stderr)
            continue
        print(
            f"rack={RACK} <- partition={msg.partition()} "
            f"offset={msg.offset()} value={msg.value().decode()}"
        )
finally:
    consumer.close()
