# rtbus

[![CI](https://github.com/AvivE453/rtbus/actions/workflows/ci.yml/badge.svg)](https://github.com/AvivE453/rtbus/actions/workflows/ci.yml)

A brokerless publish/subscribe middleware for real-time systems on Linux, written in C++17: a
small version of what DDS, eCAL and iceoryx do inside robots and cars.

The problem it solves: in a robot, processes hand each other sensor data (poses, point clouds,
camera frames) hundreds of times a second. Sending it through a socket or a broker copies every
message on the way and adds latency that grows with its size, and a central broker is one more
process that can crash. rtbus hands a message over through shared memory without copying it,
has no broker, and keeps working when a process on either end is killed. Between hosts, or
containers that do not share memory, it sends over UDP multicast, and the processes find each
other on their own.

> **Status:** the shared-memory transport and the UDP transport with discovery work. Next:
> a demo between containers over a lossy network, and measurements of the UDP side.

**Stack:** C++17 (GCC 10), CMake + Ninja, GoogleTest, Google Benchmark, AddressSanitizer,
UndefinedBehaviorSanitizer, ThreadSanitizer, clang-format, clang-tidy, GitHub Actions (CI),
Linux APIs (POSIX shared memory, futex, OFD locks, UDP multicast, poll, eventfd, and user and
mount namespaces in tests), Python + matplotlib (benchmark plots).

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
publisher.publish(std::move(pose));  // no copy in shared memory, and nobody is waited for

publisher.publish(Pose{3.0, 4.0});  // or copy a message in

// Process B
rtbus::Node planner("planner");
auto subscriber = planner.subscribe<Pose>(
    "pose", [](const Pose& pose) { /* runs on one of this subscriber's own threads */ });
```

A subscriber can start before or after its publisher, and it reconnects on its own when the
publisher is restarted or replaced. The code is the same whether the two processes share a host
or not: to reach other hosts, give each `Node` the address of a network interface in
`rtbus::NodeOptions::interface_address`.

## How it works

```mermaid
flowchart LR
    pub[Publisher process] -- "fills a message in place" --> seg[("/dev/shm/rtbus.pose<br/>message pool + a queue per subscriber")]
    seg -- "message index" --> s1[Subscriber process 1]
    seg -- "message index" --> s2[Subscriber process 2]
```

- **Zero-copy:** subscribers read the publisher's message where it was written. Reference
  counts return it to the pool once every subscriber is done with it.
- **The publisher never waits:** each subscriber has its own lock-free queue, and one that falls
  behind loses its oldest messages.
- **Futex wake-up:** an idle subscriber sleeps in the kernel until a message arrives, or
  busy-polls for the lowest latency.
- **Crash recovery:** every process holds a byte-range lock that the kernel releases when it
  dies, even by `kill -9`, so the others notice and take back what it held.

Between hosts:

- **Discovery:** every publisher and subscriber is announced on a multicast group ten times a
  second. One not heard from for 300 ms is taken for dead.
- **UDP only when needed:** a publisher also sends over UDP while a subscriber of its message
  type that cannot reach its shared memory is alive. A subscriber reads a publisher it shares
  memory with through shared memory, never over the network.
- **Fragmentation:** a message is cut into datagrams that each fit one Ethernet frame, and put
  together again on arrival, with a CRC-32 over the whole message. Loss is counted, not
  repaired.

The design in more depth, with the limits: [docs/design.md](docs/design.md).

## Challenges

- **One message to many readers, without copying it.** A copy per subscriber would cost 8 MB to
  hand one 1 MB frame to 8 readers, and one shared buffer makes every reader copy and race the
  writer. rtbus writes each message once into a shared pool and hands each subscriber only its
  index, with a reference count: 3.1 µs for 1 MB, against 167 µs through a socket.
- **Knowing a process died, even by `kill -9`.** A saved PID can be reused, and heartbeats cost
  work and notice late. Each process holds a lock the kernel releases the moment it dies, so the
  others know for certain. Across hosts there is no file to lock, so there heartbeats win.
- **Using the network only when someone listens.** Always sending floods it with frames nobody
  reads, and letting the user decide fails silently. Subscribers announce themselves too, as in
  DDS, so a publisher sends over UDP only while a remote subscriber of its type is alive;
  answering a newcomer at once cuts the start-up gap from up to 100 ms to one round trip.
- **Telling containers apart.** Two containers on one host share a host id and a kernel, but not
  shared memory, so either id would route their messages nowhere. The domain is a hash of the
  kernel's boot id and the device number of `/dev/shm`, tested with a child process given a
  private `/dev/shm`, without root.

## Performance

Median one-way latency between two processes on a laptop, one message per millisecond:

| | 64 B | 1 MB |
|---|---:|---:|
| Unix domain socket | 3.5 µs | 167 µs |
| rtbus, sleeping subscriber | 2.5 µs | 3.1 µs |
| rtbus, busy-polling subscriber | 0.4 µs | 0.4 µs |

The two top rows were measured with CPU idle states kept out. These numbers were measured in
phase 2, before discovery and the UDP transport were added, and have not been measured again
since. The method, every percentile and the caveats: [bench/RESULTS.md](bench/RESULTS.md).

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 0 | Build system, sanitizers, CI, RAII wrappers for `fd` and shared memory | Done |
| 1 | Pub/sub API: `Node`, `Publisher<T>`, `Subscriber<T>` | Done |
| 2 | Shared-memory transport: lock-free queues, zero-copy loans, futex wake-up, crash recovery, latency benchmarks | Done |
| 3 | UDP transport, multicast discovery, fragmentation | In progress |
| 4 | QoS (best-effort, reliable, deadline), `SCHED_FIFO`, zero allocations on the hot path | Planned |
| 5 | Message code generator, CLI tools, end-to-end demo | Planned |

## Building

Requires Linux, GCC 10 (the presets build with `g++-10`), CMake 3.21+ and Ninja. GoogleTest,
and Google Benchmark for the `release` preset, are downloaded at configure time.

```bash
cmake --preset debug
cmake --build --preset debug
ctest --preset debug
```

The `asan` and `tsan` presets run the same tests under the sanitizers. More on the presets and
the stress test: [docs/design.md](docs/design.md#build-presets).
