module github.com/david-yu/stretch-cluster-rp-client-config/go

go 1.25.0

// KIP-1123 rack-aware partitioning (kgo.RackAwarePartitioning) is targeted
// for franz-go v1.22: https://github.com/twmb/franz-go/pull/1347
require github.com/twmb/franz-go v1.21.5

require (
	github.com/klauspost/compress v1.18.6 // indirect
	github.com/pierrec/lz4/v4 v4.1.26 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.13.1 // indirect
)
