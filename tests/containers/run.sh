#!/usr/bin/env bash
# Runs talker and listener in two containers on a network of their own, and fails unless
#  - talker's messages reach listener. The containers share no memory, so they can only come
#    over UDP;
#  - once the network loses 5% of talker's packets, lost() is exactly the number of messages
#    missing by listener's own count, both for poses, of one packet, and for frames, of ten;
#  - no frame is delivered damaged, and none is even put together wrong.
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

# Prints the number that follows the word $2 in the last line listener printed about $1.
count() {
  docker logs "$listener" |
    awk -v name="$1" -v word="$2" '$1 == name { for (i = 1; i < NF; i++) if ($i == word) n = $(i + 1) }
                      END { print n + 0 }'
}

docker build --quiet --file tests/containers/Dockerfile --tag "$image" . > /dev/null
docker network create "$network" > /dev/null
start "$listener" listener
start "$talker" talker
sleep 5

docker logs "$talker"

if docker exec "$listener" sh -c 'ls /dev/shm/rtbus.containers.*' > /dev/null 2>&1; then
  echo "FAILED: listener can reach talker's shared memory"
  exit 1
fi

# talker sends 100 of each a second. 300 in 5 seconds leaves room for the containers to start.
for name in poses frames; do
  received=$(count $name received)
  if [ "$received" -lt 300 ]; then
    echo "FAILED: listener received $received $name, expected at least 300"
    exit 1
  fi
  echo "OK: listener received $received $name over UDP"
done

echo "losing 5% of talker's packets for 10 seconds"
docker exec "$talker" tc qdisc add dev eth0 root netem loss 5%
sleep 10
# With talker stopped the counts stand still, and listener prints them once more.
docker stop "$talker" > /dev/null
sleep 2
docker logs "$listener" | tail -n 2

damaged=$(count frames damaged)
if [ "$damaged" -ne 0 ]; then
  echo "FAILED: $damaged frames were delivered damaged"
  exit 1
fi
echo "OK: no frame was delivered damaged"

for name in poses frames; do
  missing=$(count $name missing)
  lost=$(count $name lost)
  if [ "$missing" -eq 0 ]; then
    echo "FAILED: none of the $name is missing, so the network lost none"
    exit 1
  fi
  if [ "$lost" -ne "$missing" ]; then
    echo "FAILED: lost() says $lost, but $missing $name are missing"
    exit 1
  fi
  # The network loses packets but alters none, so only a message put together wrong could fail
  # its checksum.
  corrupted=$(count $name corrupted)
  if [ "$corrupted" -ne 0 ]; then
    echo "FAILED: $corrupted $name failed their checksum"
    exit 1
  fi
  echo "OK: all $missing missing $name were counted as lost"
done
