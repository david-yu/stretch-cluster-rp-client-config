// Producer for a Redpanda stretch cluster (@confluentinc/kafka-javascript,
// which wraps librdkafka; KafkaJS-compatible API).
//
// Note: KafkaJS itself does not support rack-aware fetching/partitioning
// (https://github.com/tulios/kafkajs/issues/713), which is why these examples
// use the Confluent client.
//
// librdkafka does not implement KIP-1123 rack-aware partitioning yet, so
// write locality for JavaScript producers comes from server-side leader
// pinning: pin the topic's leaders to the region the producers run in
// (see rpk/02-leader-pinning.sh). client.rack is set anyway so the config is
// ready if/when librdkafka adds KIP-1123.
//
//   BOOTSTRAP_SERVERS=redpanda-east-0:9092 CLIENT_RACK=east TOPIC=orders node producer.js

const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;

const rack = process.env.CLIENT_RACK ?? "east";
const topic = process.env.TOPIC ?? "orders";

async function main() {
  const kafka = new Kafka({
    kafkaJS: {
      brokers: (process.env.BOOTSTRAP_SERVERS ?? "localhost:9092").split(","),
    },
    // librdkafka property, passed alongside the kafkaJS block.
    "client.rack": rack,
  });

  const producer = kafka.producer();
  await producer.connect();

  for (let i = 0; i < 100; i++) {
    // No key, no explicit partition: with leader pinning, all partition
    // leaders (and therefore all produce traffic) stay in the pinned region.
    const [report] = await producer.send({
      topic,
      messages: [{ value: `order-${i}` }],
    });
    console.log(
      `rack=${rack} -> partition=${report.partition} offset=${report.baseOffset}`
    );
  }

  await producer.disconnect();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
