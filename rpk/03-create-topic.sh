#!/usr/bin/env bash
# Create a topic ready for a 3-region stretch cluster:
#  - RF=3 so every region holds a replica (required for follower fetching to
#    work in every region, and for leader pinning to have a local replica to
#    elect in each preferred rack)
#  - leaders pinned to east with failover to central (ordered_racks: needs
#    Redpanda v26.1+; use racks:east,central on older versions)
set -euo pipefail

TOPIC="${TOPIC:-orders}"

rpk topic create "$TOPIC" -p 12 -r 3 \
  -c redpanda.leaders.preference=ordered_racks:east,central

rpk topic describe "$TOPIC" -a
