# Redpanda Stretch Cluster — Client Configuration Examples

Client and cluster configuration examples for running Kafka clients against a
**Redpanda stretch cluster** (a single cluster whose brokers span multiple
regions or availability zones). The goal is to keep traffic local to each
region wherever possible, which cuts inter-region data transfer costs and
tail latency.

Three complementary mechanisms are covered:

| # | Mechanism | Side | What it localizes | Requirements |
|---|-----------|------|-------------------|--------------|
| 1 | [KIP-1123 rack-aware partitioning](#2-kip-1123-rack-aware-partitioning-for-producers) | Client (producer) | Unkeyed **writes** go to partitions whose leaders are in the producer's region | Client library support (see matrix below) |
| 2 | [Leader pinning](#3-leader-pinning) | Server (cluster/topic config) | Partition **leadership** is placed in preferred regions | Redpanda Enterprise license |
| 3 | [Follower fetching](#4-follower-fetching-for-consumers) | Client (consumer) + cluster config | **Reads** are served by a replica in the consumer's region | `enable_rack_awareness=true`, `client.rack` on consumers |

They compose: leader pinning controls *where leaders live*, KIP-1123 makes each
producer *prefer the leaders that are already local to it*, and follower
fetching lets consumers *read from the nearest replica* regardless of where the
leader is.

## Example topology

All examples assume a 2-regions-plus-witness or 3-region stretch cluster where the
broker `rack` ID is set to the region name:

```
        region: east                region: central              region: west
  ┌──────────────────────┐    ┌──────────────────────┐    ┌──────────────────────┐
  │ broker 0  rack=east  │    │ broker 2 rack=central│    │ broker 4  rack=west  │
  │ broker 1  rack=east  │    │ broker 3 rack=central│    │ broker 5  rack=west  │
  └──────────────────────┘    └──────────────────────┘    └──────────────────────┘
       producers/consumers        producers/consumers         producers/consumers
       in east set               in central set              in west set
       client.rack=east          client.rack=central         client.rack=west
```

Rack IDs are arbitrary strings — in a stretch cluster they typically map to
regions (e.g. `us-east-1`, `us-west-2`) rather than AZs. Substitute your own.

## Repository layout

```
rpk/                  Cluster + topic configuration (rpk scripts)
  01-rack-awareness.sh    Broker rack IDs + enable_rack_awareness
  02-leader-pinning.sh    Cluster default + per-topic leader pinning
  03-create-topic.sh      Create a topic with leader pinning set at creation
java/                 Apache Kafka Java client (KIP-1123 + follower fetching)
go/                   franz-go (KIP-1123 pending v1.22 + follower fetching)
python/               confluent-kafka / librdkafka (follower fetching)
rust/                 rust-rdkafka / librdkafka (follower fetching)
javascript/           @confluentinc/kafka-javascript / librdkafka (follower fetching)
```

Every example is a producer/consumer pair that prints `rack=<region> -> partition=<n>`
per record so you can watch locality against `rpk topic describe <topic> -a`.
See [Running the examples](#running-the-examples).

---

## 1. Prerequisite: rack awareness

Both leader pinning and follower fetching require rack awareness. KIP-1123 does
not require any broker-side config, but the producer can only detect "local"
leaders if brokers advertise a rack ID.

**Broker config** — set `rack` on every broker (in `redpanda.yaml`, or via your
deployment tooling; the Redpanda Helm chart / operator set this from
`rackAwareness`/zone labels):

```yaml
# /etc/redpanda/redpanda.yaml (per broker)
redpanda:
  rack: "east"
```

**Cluster config** — enable rack awareness:

```bash
rpk cluster config set enable_rack_awareness true
```

Verify rack assignments:

```bash
rpk cluster info
# or
rpk redpanda admin brokers list
```

See [`rpk/01-rack-awareness.sh`](rpk/01-rack-awareness.sh).

---

## 2. KIP-1123: Rack-aware partitioning for producers

[KIP-1123](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1123:+Rack-aware+partitioning+for+Kafka+Producer)
extends the producer's **default partitioner**: when a record has **no explicit
partition and no key**, and the client's rack is known, the partitioner picks
the next partition from the subset whose **leaders are in the same rack** as
the producer. If no local leader exists (or they're unavailable), it falls back
to the normal uniform-sticky behavior across all partitions.

This is purely **client-side** — nothing to enable on the Redpanda cluster. It
works against any Redpanda version that reports broker racks in metadata
(i.e. brokers have `rack` set, see section 1).

### Client support matrix (as of July 2026)

| Client | KIP-1123 support | Config / API |
|--------|------------------|--------------|
| Apache Kafka Java client | Merged for **4.4.0** ([KAFKA-19193](https://issues.apache.org/jira/browse/KAFKA-19193)); latest release on Maven Central is 4.3.0 | `partitioner.rack.aware=true` + `client.rack=<rack>` |
| franz-go (Go) | In review — [PR #1347](https://github.com/twmb/franz-go/pull/1347), targeted for **v1.22** | `kgo.RackAwarePartitioning()` + `kgo.Rack("<rack>")` |
| librdkafka — and its bindings: confluent-kafka-python, rust-rdkafka, @confluentinc/kafka-javascript, .NET | Not yet implemented | Use [leader pinning](#3-leader-pinning) for producer locality instead |
| KafkaJS | Not implemented (project dormant) | Use `@confluentinc/kafka-javascript` |

For the librdkafka-based languages (Python, Rust, JavaScript), producer
locality today is achieved **server-side**: pin the topic's leaders into the
producers' region with leader pinning, and every produce request is then
region-local without any client support.

> On Java clients older than 4.4.0 the `partitioner.rack.aware` property is
> unknown and simply logged as a warning at startup — the config files here are
> forward-compatible.

### Java producer config

```properties
bootstrap.servers=redpanda-east-0:9092,redpanda-central-0:9092,redpanda-west-0:9092
client.rack=east
partitioner.rack.aware=true
```

See [`java/producer.properties`](java/producer.properties) and
[`java/src/main/java/com/redpanda/examples/stretch/RackAwareProducer.java`](java/src/main/java/com/redpanda/examples/stretch/RackAwareProducer.java).

### Caveats

- **Only unkeyed records** are affected. Keyed records keep the stable
  key→partition mapping (unless you also set `partitioner.ignore.keys=true`,
  which breaks key-based ordering — use with care).
- Has **no effect if you use a custom partitioner**.
- Data becomes **skewed toward local-leader partitions**. If producers are not
  evenly spread across regions, partitions with leaders in producer-heavy
  regions receive more data. Combine with leader pinning deliberately —
  pinning *all* leaders to one region while enabling KIP-1123 on producers in
  that region concentrates all writes on that region's partitions.
- Consumers of these topics should not assume uniform partition distribution.

---

## 3. Leader pinning

[Leader pinning](https://docs.redpanda.com/current/develop/produce-data/leader-pinning/)
is a **server-side, Enterprise-licensed** Redpanda feature that keeps partition
leaders for a topic in a preferred set of racks/regions. Producers must write
to the leader, so pinning leaders next to your producers localizes produce
traffic — including for **keyed** workloads and clients that don't support
KIP-1123.

**Cluster-wide default** (applies to all topics without an explicit override):

```bash
rpk cluster config set default_leaders_preference racks:east
```

**Per-topic override:**

```bash
rpk topic alter-config orders --set redpanda.leaders.preference=racks:east
```

**At topic creation:**

```bash
rpk topic create orders -p 12 -r 3 -c redpanda.leaders.preference=racks:east
```

### Value syntax for `redpanda.leaders.preference` / `default_leaders_preference`

| Value | Behavior |
|-------|----------|
| `none` | Leader pinning disabled (default) |
| `racks:<rack1>[,<rack2>...]` | Leaders distributed equally across the listed racks |
| `ordered_racks:<rack1>[,<rack2>...]` | (Redpanda v26.1+) Priority order: prefer rack1, fail over to rack2, etc. |

### Caveats

- Requires an **Enterprise license** (`rpk cluster license info`).
- Requires `enable_rack_awareness=true` and broker `rack` IDs (section 1).
- A leader can only be pinned to a rack **that hosts a replica**. Keep
  replication factor ≥ number of racks (e.g. RF=3 across 3 regions) so every
  preferred rack has a replica to elect.

See [`rpk/02-leader-pinning.sh`](rpk/02-leader-pinning.sh) and
[`rpk/03-create-topic.sh`](rpk/03-create-topic.sh).

---

## 4. Follower fetching for consumers

[Follower fetching](https://docs.redpanda.com/current/develop/consume-data/follower-fetching/)
(KIP-392) lets a consumer fetch from the **nearest replica** instead of the
leader. In a stretch cluster with RF spanning all regions, every consumer can
read entirely within its own region, no matter where the leader is pinned.

**Cluster side** — just rack awareness (section 1):

```bash
rpk cluster config set enable_rack_awareness true
```

There is no per-topic config for follower fetching; it applies to any topic
whose replicas land in the consumer's rack.

**Consumer side** — set `client.rack` to the consumer's region:

```properties
# Java
client.rack=west
```

```go
// franz-go
kgo.Rack("west")
```

How it works: the consumer's first fetch goes to the leader; the leader checks
for a replica whose rack matches the consumer's `client.rack` and, if one
exists, redirects the consumer to it (preferred read replica). Subsequent
fetches go to that local replica.

### Caveats

- A follower can only serve reads if a **replica exists in the consumer's
  rack** — again, RF ≥ number of regions makes this true everywhere.
- Followers serve records up to the high watermark; a consumer reading from a
  follower may see slightly higher end-to-end latency for the newest records
  than one reading from the leader.
- Also works with Remote Read Replica clusters.

Follower fetching works in **all five languages** in this repo — every
librdkafka binding has supported `client.rack` since librdkafka v1.2.0:
[`java/consumer.properties`](java/consumer.properties) +
[`FollowerFetchConsumer.java`](java/src/main/java/com/redpanda/examples/stretch/FollowerFetchConsumer.java),
[`go/consumer/main.go`](go/consumer/main.go),
[`python/consumer.py`](python/consumer.py),
[`rust/src/bin/consumer.rs`](rust/src/bin/consumer.rs),
[`javascript/consumer.js`](javascript/consumer.js).

---

## Putting it together: a per-region recipe

For a topic `orders` with producers concentrated in `east` and consumers in
all three regions:

```bash
# once per cluster
rpk cluster config set enable_rack_awareness true

# topic: RF=3 so every region has a replica; pin leaders to east (falls back to central)
rpk topic create orders -p 12 -r 3 \
  -c redpanda.leaders.preference=ordered_racks:east,central
```

Clients:

- Producers in `east`: `client.rack=east`, `partitioner.rack.aware=true`
  (writes hit local leaders; KIP-1123 is a no-op here since all leaders are
  already local, but protects you during failover).
- Consumers everywhere: `client.rack=<their region>` — reads stay local via
  follower fetching.

## Running the examples

All examples take the same environment variables: `BOOTSTRAP_SERVERS`
(default `localhost:9092`), `CLIENT_RACK` (default `east` for producers,
`west` for consumers), `TOPIC` (default `orders`), and `GROUP_ID` for
consumers.

```bash
# Java (KIP-1123 producer + follower-fetching consumer)
cd java && mvn -q compile
mvn -q exec:java -Dexec.mainClass=com.redpanda.examples.stretch.RackAwareProducer \
  -Dexec.args="producer.properties orders 100"
mvn -q exec:java -Dexec.mainClass=com.redpanda.examples.stretch.FollowerFetchConsumer \
  -Dexec.args="consumer.properties orders"

# Go (franz-go)
cd go && go mod tidy
BOOTSTRAP_SERVERS=localhost:9092 CLIENT_RACK=east go run ./producer
BOOTSTRAP_SERVERS=localhost:9092 CLIENT_RACK=west go run ./consumer

# Python (confluent-kafka)
cd python && pip install -r requirements.txt
CLIENT_RACK=east python3 producer.py
CLIENT_RACK=west python3 consumer.py

# Rust (rust-rdkafka)
cd rust
CLIENT_RACK=east cargo run --bin producer
CLIENT_RACK=west cargo run --bin consumer

# JavaScript (@confluentinc/kafka-javascript)
cd javascript && npm install
CLIENT_RACK=east npm run producer
CLIENT_RACK=west npm run consumer
```

## Verifying locality

```bash
# Where are the leaders?
rpk topic describe orders -a          # leader broker per partition
rpk cluster info                      # broker -> rack mapping

# Watch cross-region traffic drop
# (Redpanda metrics: vectorized_kafka_fetch_* / network bytes by broker,
#  or your cloud provider's inter-AZ/inter-region transfer billing)
```

## References

- KIP-1123 — [Rack-aware partitioning for Kafka Producer](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1123:+Rack-aware+partitioning+for+Kafka+Producer) ([KAFKA-19193](https://issues.apache.org/jira/browse/KAFKA-19193), Kafka 4.4.0)
- franz-go KIP-1123 support — [twmb/franz-go#1341](https://github.com/twmb/franz-go/issues/1341), [PR #1347](https://github.com/twmb/franz-go/pull/1347)
- Redpanda docs — [Leader pinning](https://docs.redpanda.com/current/develop/produce-data/leader-pinning/)
- Redpanda docs — [Follower fetching](https://docs.redpanda.com/current/develop/consume-data/follower-fetching/)
- KIP-392 — [Allow consumers to fetch from closest replica](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica)
