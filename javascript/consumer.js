// Follower-fetching consumer (KIP-392) for a Redpanda stretch cluster
// (@confluentinc/kafka-javascript, which wraps librdkafka; KafkaJS-compatible
// API).
//
// client.rack enables follower fetching: with enable_rack_awareness=true on
// the cluster and broker rack IDs set (see rpk/01-rack-awareness.sh), fetches
// are served by a replica in this consumer's region when one exists, instead
// of the (possibly remote) leader.
//
// Note: KafkaJS itself does not support KIP-392
// (https://github.com/tulios/kafkajs/issues/713), which is why these examples
// use the Confluent client.
//
//   BOOTSTRAP_SERVERS=redpanda-west-0:9092 CLIENT_RACK=west TOPIC=orders node consumer.js

const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;

const rack = process.env.CLIENT_RACK ?? "west";

async function main() {
  const kafka = new Kafka({
    kafkaJS: {
      brokers: (process.env.BOOTSTRAP_SERVERS ?? "localhost:9092").split(","),
    },
    // librdkafka property: enables follower fetching — the leader redirects
    // this consumer to a replica whose broker rack matches.
    "client.rack": rack,
  });

  const consumer = kafka.consumer({
    kafkaJS: {
      groupId: process.env.GROUP_ID ?? "stretch-follower-fetch-demo",
      fromBeginning: true,
    },
  });

  await consumer.connect();
  await consumer.subscribe({ topic: process.env.TOPIC ?? "orders" });

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      console.log(
        `rack=${rack} <- partition=${partition} offset=${message.offset} value=${message.value}`
      );
    },
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
