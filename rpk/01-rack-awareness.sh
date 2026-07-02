#!/usr/bin/env bash
# Prerequisite for leader pinning and follower fetching: rack awareness.
#
# 1. Every broker must advertise a rack ID. In a stretch cluster, use the
#    region name. This is broker (node) config, not cluster config:
#
#      # /etc/redpanda/redpanda.yaml on each broker
#      redpanda:
#        rack: "east"        # "central" / "west" on the other regions
#
#    With the Redpanda Helm chart / operator, set rackAwareness so the rack is
#    derived from the node's topology.kubernetes.io/zone (or region) label:
#
#      rackAwareness:
#        enabled: true
#        nodeAnnotation: topology.kubernetes.io/region
#
# 2. Enable rack awareness at the cluster level:
set -euo pipefail

rpk cluster config set enable_rack_awareness true

# Verify: every broker should show its rack.
rpk cluster info
rpk redpanda admin brokers list
