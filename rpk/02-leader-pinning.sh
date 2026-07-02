#!/usr/bin/env bash
# Leader pinning (Redpanda Enterprise): keep partition leaders in the
# region(s) closest to your producers.
#
# Requires: enterprise license, enable_rack_awareness=true, broker rack IDs
# (see 01-rack-awareness.sh), and RF >= number of racks so every preferred
# rack actually hosts a replica that can be elected leader.
set -euo pipefail

TOPIC="${TOPIC:-orders}"

# Confirm the enterprise license is in place.
rpk cluster license info

# --- Cluster-wide default -------------------------------------------------
# Applies to every topic that doesn't override redpanda.leaders.preference.
# Distribute leaders equally across east and central:
rpk cluster config set default_leaders_preference racks:east,central

# Or (Redpanda v26.1+) strict priority: prefer east, fail over to central:
# rpk cluster config set default_leaders_preference ordered_racks:east,central

# --- Per-topic override ---------------------------------------------------
# Pin this topic's leaders to east only:
rpk topic alter-config "$TOPIC" --set redpanda.leaders.preference=racks:east

# Disable pinning for a topic (overriding the cluster default):
# rpk topic alter-config "$TOPIC" --set redpanda.leaders.preference=none

# --- Verify ---------------------------------------------------------------
# Leaders should converge onto brokers in the preferred rack(s).
rpk topic describe "$TOPIC" -a
rpk cluster info
