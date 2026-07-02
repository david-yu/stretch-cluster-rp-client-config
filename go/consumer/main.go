// Follower-fetching consumer (KIP-392) for a Redpanda stretch cluster using
// franz-go.
//
// kgo.Rack() sets the client's rack ID. With enable_rack_awareness=true on
// the cluster and broker rack IDs set (see rpk/01-rack-awareness.sh), fetches
// are served by a replica in this consumer's region when one exists, instead
// of the (possibly remote) leader.
//
//	BOOTSTRAP_SERVERS=redpanda-west-0:9092 CLIENT_RACK=west TOPIC=orders go run ./consumer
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
	rack := envOr("CLIENT_RACK", "west")

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(envOr("BOOTSTRAP_SERVERS", "localhost:9092"), ",")...),
		kgo.ConsumeTopics(envOr("TOPIC", "orders")),
		kgo.ConsumerGroup(envOr("GROUP_ID", "stretch-follower-fetch-demo")),
		// Enables follower fetching: the leader redirects this consumer to a
		// replica whose broker rack matches.
		kgo.Rack(rack),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx := context.Background()
	for {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			fmt.Fprintln(os.Stderr, "fetch:", errs)
			os.Exit(1)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			fmt.Printf("rack=%s <- partition=%d offset=%d value=%s\n",
				rack, r.Partition, r.Offset, r.Value)
		})
	}
}
