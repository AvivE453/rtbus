#!/usr/bin/env bash
# Runs talker and listener in two containers on a network of their own, and fails unless
# talker's messages reach listener. The containers share no memory, so they can only come over
# UDP. Needs docker with buildx.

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
start() {
  docker run --detach --init --name "$1" --network "$network" "$image" \
    sh -c "exec $2 \"\$(hostname -i)\"" > /dev/null
}

docker build --quiet --file tests/containers/Dockerfile --tag "$image" . > /dev/null
docker network create "$network" > /dev/null
start "$listener" listener
start "$talker" talker
sleep 5

docker logs "$talker"
docker logs "$listener"

if docker exec "$listener" test -e /dev/shm/rtbus.containers.pose; then
  echo "FAILED: listener can reach talker's shared memory"
  exit 1
fi

# talker sends 100 a second. 300 in 5 seconds leaves room for the containers to start.
received=$(docker logs "$listener" | awk '/^received/ { count = $2 } END { print count + 0 }')
if [ "$received" -lt 300 ]; then
  echo "FAILED: listener received $received messages, expected at least 300"
  exit 1
fi
echo "OK: listener received $received messages over UDP"
