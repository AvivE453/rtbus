# rtbus

[![CI](https://github.com/AvivE453/rtbus/actions/workflows/ci.yml/badge.svg)](https://github.com/AvivE453/rtbus/actions/workflows/ci.yml)

A brokerless publish/subscribe middleware for real-time systems on Linux, written in C++17: a
small version of what DDS, eCAL and iceoryx do inside robots and cars.

In a robot, processes hand each other poses, point clouds and camera frames hundreds of times a
second. A socket or a broker copies every message on the way, and a broker is one more process that
can crash. rtbus passes messages through shared memory without copying them, and over UDP multicast
between hosts or containers. Processes find each other on their own, and when one is killed the
others carry on.

**Stack:** C++17 (GCC 10), CMake + Ninja, Linux APIs (POSIX shared memory, futex, OFD locks, UDP
multicast, eventfd), GoogleTest, Google Benchmark, Address/UndefinedBehavior/ThreadSanitizer,
clang-format, clang-tidy, Docker + `tc netem` (packet loss), GitHub Actions (CI).

## Example

```cpp
#include "rtbus/node.hpp"

struct Pose {
  double x;
  double y;
};

// Process A
rtbus::Node estimator("estimator");
auto publisher = estimator.advertise<Pose>("pose");

auto pose = publisher.loan();  // a message in shared memory, filled in place
pose->x = 1.0;
pose->y = 2.0;
publisher.publish(std::move(pose));

// Process B
rtbus::Node planner("planner");
auto subscriber = planner.subscribe<Pose>("pose", [](const Pose& pose) { /* use it here */ });
```

Either process can start first, and a subscriber reconnects when its publisher is restarted. To
reach other hosts, give each `Node` the address of a network interface
(`NodeOptions::interface_address`); the rest of the code stays the same.

## How it works

```mermaid
flowchart LR
    pub[Publisher] -- "writes once" --> shm[("Shared memory<br/>message pool + a queue per subscriber")]
    shm -- "message index" --> s1[Subscriber, same host]
    shm -- "message index" --> s2[Subscriber, same host]
    pub -- "UDP multicast, only while<br/>someone there listens" --> s3[Subscriber, another host<br/>or container]
```

- **Same host:** zero-copy. Each subscriber has a lock-free queue and sleeps on a futex. The
  publisher never waits: a subscriber that falls behind loses its oldest messages.
- **Another host or container:** messages are cut into datagrams, put together again and checked
  with a CRC-32. Loss is counted, not repaired.
- **Discovery:** every publisher and subscriber is announced over multicast ten times a second,
  and one that is silent for 300 ms is taken for dead.

The design in depth, with its limits: [docs/design.md](docs/design.md).

## Challenges

- **One message, many readers, no copies.** Each message is written once into a shared pool, and
  every subscriber gets only its index, with a reference count. A message goes back to the pool
  when its last reader is done, even if that reader was killed while reading it.
- **Knowing that a process died, even by `kill -9`.** A saved PID can be reused, and heartbeats
  notice late. Each process holds a file lock that the kernel releases the moment it dies.
- **Telling containers apart.** Two containers on one host share a kernel but not `/dev/shm`, so a
  host id would send their messages nowhere. rtbus compares the kernel's boot id together with the
  device number of `/dev/shm`.
- **A healthy Node that looked dead.** In an overload test, a Node was so busy reading other Nodes'
  announcements that it sent none of its own for 12 seconds. It now stops reading when its own are
  due, and the longest silence in the same test is 130 ms.
- **Everyone answering everyone.** A Node answers each newcomer, so it need not wait for the next
  announcement. When 50 Nodes started together, the answers themselves held them up for 40 ms.
  Sharing one answer between all who arrive within 10 ms brought it down to about 14 ms.
- **The checksum was the bottleneck.** The CRC-32 took 65% of the time to publish a large message
  over UDP. Computing it eight bytes at a time doubled the rate, from 2 to 4 Gbit/s on loopback.

## Performance

Median one-way latency between two processes on a laptop, one message per millisecond:

| | 64 B | 1 MB |
|---|---:|---:|
| Unix domain socket | 3.6 µs | 151 µs |
| rtbus, sleeping subscriber | 2.3 µs | 3.4 µs |
| rtbus, busy-polling subscriber | 0.4 µs | 0.4 µs |

The first two rows are with CPU idle states kept out. Without that, waking a core dominates: on
the same laptop a sleeping subscriber took 76 to 95 µs. The method, the tails, and the UDP and
discovery measurements: [bench/RESULTS.md](bench/RESULTS.md).

## Status

The shared-memory and UDP transports work. Next: QoS (reliable delivery, deadlines) and real-time
scheduling, then a message code generator and command-line tools.

## Building

Requires Linux, GCC 10, CMake 3.21+ and Ninja. The other dependencies are downloaded.

```bash
cmake --preset debug && cmake --build --preset debug && ctest --preset debug
```

The other presets, the stress test and the two-container test:
[docs/design.md](docs/design.md#build-presets).
