package com.redpanda.examples.stretch;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Follower fetching (KIP-392) demo: with client.rack set and
 * enable_rack_awareness=true on the Redpanda cluster, fetches are served by a
 * replica in the consumer's region when one exists, instead of the
 * (possibly remote) leader.
 *
 * To observe replica selection, enable DEBUG logging for
 * org.apache.kafka.clients.consumer.internals and look for
 * "preferred read replica" log lines, or watch per-broker network metrics.
 *
 * Usage: FollowerFetchConsumer [properties-file] [topic]
 */
public final class FollowerFetchConsumer {
    public static void main(String[] args) throws Exception {
        Path propsFile = Path.of(args.length > 0 ? args[0] : "consumer.properties");
        String topic = args.length > 1 ? args[1] : "orders";

        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(propsFile)) {
            props.load(in);
        }

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("rack=%s <- partition=%d offset=%d value=%s%n",
                        props.getProperty("client.rack"),
                        record.partition(), record.offset(), record.value());
                }
            }
        }
    }
}
