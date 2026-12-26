#!/usr/bin/env bash
# Runs rtbus_delivery with 0%, 0.1%, 1% and 5% of the packets lost. Each run gets a private
# network that only it can see, so neither root nor docker is needed, and the machine's own
# network is not touched. The sch_netem kernel module must be loaded.
#
#   bench/delivery.sh [path to rtbus_delivery]

set -euo pipefail
program=$(realpath "${1:-$(dirname "$0")/../build/release/bench/rtbus_delivery}")

for loss in ${LOSSES:-0 0.1 1 5}; do
  unshare --user --map-root-user --net sh -euc '
    ip link set lo up
    ip route add 224.0.0.0/4 dev lo
    if [ "$2" != 0 ]; then tc qdisc add dev lo root netem loss "$2%"; fi
    exec "$1" "$2"' sh "$program" "$loss"
  echo
done
