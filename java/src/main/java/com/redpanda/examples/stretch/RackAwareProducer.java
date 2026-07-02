package com.redpanda.examples.stretch;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * KIP-1123 demo: produces unkeyed records and prints which partition each one
 * landed on. With partitioner.rack.aware=true and client.rack set, records
 * should land only on partitions whose leader broker is in the producer's
 * region (compare against `rpk topic describe <topic> -a` and
 * `rpk cluster info`). Falls back to all partitions when no local leader
 * exists.
 *
 * Usage: RackAwareProducer [properties-file] [topic] [count]
 */
public final class RackAwareProducer {
    public static void main(String[] args) throws Exception {
        Path propsFile = Path.of(args.length > 0 ? args[0] : "producer.properties");
        String topic = args.length > 1 ? args[1] : "orders";
        int count = args.length > 2 ? Integer.parseInt(args[2]) : 100;

        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(propsFile)) {
            props.load(in);
        }

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                // No key, no explicit partition: this is the case KIP-1123
                // rack-aware partitioning applies to.
                ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, null, "order-" + i);
                producer.send(record, (metadata, err) -> {
                    if (err != null) {
                        System.err.println("send failed: " + err);
                    } else {
                        System.out.printf("rack=%s -> partition=%d offset=%d%n",
                            props.getProperty("client.rack"),
                            metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush();
        }
    }
}
