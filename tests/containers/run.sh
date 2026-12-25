#!/usr/bin/env bash
# Runs talker and listener in two containers on a network of their own, and fails unless
#  - talker's messages reach listener. The containers share no memory, so they can only come
#    over UDP;
#  - once the network loses 5% of talker's packets, lost() is exactly the number of messages
#    missing by listener's own count.
# Needs docker with buildx.

set -euo pipefail
cd "$(dirname "$0")/../.."

image=rtbus-containers
# The process id keeps two runs at once apart.
network=rtbus-$$
listener=rtbus-$$-listener
talker=rtbus-$$-talker

cleanup() {
  docker rm --force "$listener" "$talker" > /dev/null 2>&1 || true
  docker network rm "$network" > /dev/null 2>&1 || true
}
trap cleanup EXIT

# Starts a container named $1 that runs program $2 on the container's own address.
# NET_ADMIN lets tc change that container's network, and no other.
start() {
  docker run --detach --init --cap-add NET_ADMIN --name "$1" --network "$network" "$image" \
    sh -c "exec $2 \"\$(hostname -i)\"" > /dev/null
}

# Prints the number that follows the word $1 in the last line listener printed.
count() {
  docker logs "$listener" |
    awk -v word="$1" '/^received/ { for (i = 1; i < NF; i++) if ($i == word) n = $(i + 1) }
                      END { print n + 0 }'
}

docker build --quiet --file tests/containers/Dockerfile --tag "$image" . > /dev/null
docker network create "$network" > /dev/null
start "$listener" listener
start "$talker" talker
sleep 5

docker logs "$talker"

if docker exec "$listener" test -e /dev/shm/rtbus.containers.pose; then
  echo "FAILED: listener can reach talker's shared memory"
  exit 1
fi

# talker sends 100 a second. 300 in 5 seconds leaves room for the containers to start.
received=$(count received)
if [ "$received" -lt 300 ]; then
  echo "FAILED: listener received $received messages, expected at least 300"
  exit 1
fi
echo "OK: listener received $received messages over UDP"

echo "losing 5% of talker's packets for 10 seconds"
docker exec "$talker" tc qdisc add dev eth0 root netem loss 5%
sleep 10
# With talker stopped the counts stand still, and listener prints them once more.
docker stop "$talker" > /dev/null
sleep 2
docker logs "$listener" | tail -n 1

missing=$(count missing)
lost=$(count lost)
if [ "$missing" -eq 0 ]; then
  echo "FAILED: no message is missing, so the network lost none"
  exit 1
fi
if [ "$lost" -ne "$missing" ]; then
  echo "FAILED: lost() says $lost, but $missing messages are missing"
  exit 1
fi
echo "OK: all $missing missing messages were counted as lost"
