// Producer for a Redpanda stretch cluster using franz-go.
//
// KIP-1123 rack-aware partitioning is in review for franz-go v1.22
// (https://github.com/twmb/franz-go/pull/1347) as an opt-in
// kgo.RackAwarePartitioning() option that composes with kgo.Rack(). Until it
// is released, write locality for Go producers comes from server-side leader
// pinning (see rpk/02-leader-pinning.sh) — pin the topic's leaders to the
// region the producers run in.
//
//	BOOTSTRAP_SERVERS=redpanda-east-0:9092 CLIENT_RACK=east TOPIC=orders go run ./producer
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	rack := envOr("CLIENT_RACK", "east")
	topic := envOr("TOPIC", "orders")

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(envOr("BOOTSTRAP_SERVERS", "localhost:9092"), ",")...),
		// Rack is also used by follower fetching on the consume side, and by
		// KIP-1123 rack-aware partitioning once available.
		kgo.Rack(rack),
		// Uncomment on franz-go v1.22+ to prefer partitions whose leader is
		// in this client's rack for unkeyed records (KIP-1123):
		// kgo.RackAwarePartitioning(),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx := context.Background()
	for i := 0; i < 100; i++ {
		// No key and no partition set: the case rack-aware partitioning
		// applies to.
		record := &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, "order-%d", i)}
		result := client.ProduceSync(ctx, record)
		if err := result.FirstErr(); err != nil {
			fmt.Fprintln(os.Stderr, "produce:", err)
			os.Exit(1)
		}
		r, _ := result.First()
		fmt.Printf("rack=%s -> partition=%d offset=%d\n", rack, r.Partition, r.Offset)
	}
}
