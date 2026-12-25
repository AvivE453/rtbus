# An image with talker and listener. Build it from the root of the repository:
#
#   docker build -f tests/containers/Dockerfile -t rtbus-containers .

FROM ubuntu:22.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates cmake g++-10 ninja-build
COPY . /rtbus
RUN cmake -S /rtbus -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_C_COMPILER=gcc-10 -DCMAKE_CXX_COMPILER=g++-10 \
 && cmake --build /build --target talker listener

FROM ubuntu:22.04
# tc, with which run.sh makes the network lose packets.
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/tests/talker /build/tests/listener /usr/local/bin/
