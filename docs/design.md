# How rtbus works

## The shared-memory transport

- **One shared-memory segment per topic.** The publisher creates `/dev/shm/rtbus.<topic>`. The
  segment holds a pool of message chunks and one slot for each subscriber.
- **Zero-copy with reference counts.** A published chunk is shared by every subscriber that
  receives it. It returns to the pool when the last one finishes with it.
- **A lock-free queue per subscriber.** Each subscriber has its own queue of chunk indices, and
  the publisher never waits for it. A subscriber that falls behind loses its oldest queued
  messages (KeepLast), counted in `subscriber.dropped()`. Its queue holds 1 to 16 messages
  (`SubscriberOptions::queue_capacity`).
- **Futex wake-up.** An idle subscriber sleeps in the kernel until a message arrives. The
  futex is skipped entirely when nobody is asleep. A subscriber that needs the lowest latency
  can busy-poll instead (`WaitMode::kBusyPoll`), at the price of a CPU core.
- **Crash recovery.** Every participant holds a byte-range lock on the segment file, and the
  kernel releases it when the process dies, even by `kill -9`. From those locks:
  - Subscribers notice a dead publisher.
  - A new publisher takes over the dead one's segment.
  - The slot and chunks of a dead subscriber are taken back, including a message it was
    reading when it died.

## The UDP transport

For a publisher and subscribers on different hosts. `Node` does not use it yet.

- **Multicast.** The publisher sends each datagram once, to a multicast group, and the network
  copies it to every member. The publisher does not know its subscribers.
- **One fragment per datagram.** A message is cut into fragments of up to 1423 bytes, so every
  datagram fits a 1500-byte Ethernet frame and IP never splits it. Each datagram starts with a
  49-byte header: topic, message type, publisher, sequence number, fragment index and count,
  and a CRC-32 of the whole message.
- **Reassembly.** A subscriber puts each fragment in its place, whatever order they arrive in,
  one message at a time. A message still missing fragments when the next one starts is given
  up.
- **Loss is counted, not repaired (BestEffort).** Gaps in the sequence numbers count messages
  that never arrived whole (`lost()`). A message older than the last one delivered is dropped
  (`stale()`), and so is a reassembled message whose CRC-32 does not match (`corrupted()`).

## Limits

- **Topics:** one publisher and at most 8 subscribers per topic.
- **Loans:** at most 2 outstanding loans per publisher. `loan()` does not zero the message: a
  field without a default member initializer holds whatever an earlier message left in that
  chunk until it is written. Write every field, or give the fields defaults in the struct.
- **Received messages:** the message passed to the callback is the chunk in shared memory, and
  it is valid only during the call. A pointer kept past the callback may later see another
  message, or one half-written, and reading it is a data race. To keep a message, copy it
  inside the callback:

  ```cpp
  std::mutex mutex;
  Pose latest;
  auto subscriber = node.subscribe<Pose>("pose", [&](const Pose& pose) {
    std::lock_guard<std::mutex> lock(mutex);
    latest = pose;  // read `latest` elsewhere under the same mutex
  });
  ```
- **Message types:** trivially copyable, default-constructible structs, aligned to at most 64
  bytes. Both sides must see the same type name, size and alignment. Subscribing to a publisher
  of another type throws. A subscriber waiting for its publisher keeps waiting past one of
  another type, and reports it through `SubscriberOptions::on_error`.
- **UDP between different machines:** a message travels as its raw bytes, so both hosts must
  agree on byte order and on the type's size and layout.
- **UDP message size:** at most 65,535 fragments, about 93 MB. A message arrives only if every
  fragment does: if each datagram is lost with probability p, a message of n fragments arrives
  with probability (1 - p)^n. Large messages over a lossy network need a reliable mode, which
  does not exist yet.
- **UDP network speed:** every datagram is a system call on a kernel socket. The transport is
  aimed at robot and vehicle networks, not at the rates that need kernel bypass.

## Build presets

Each preset builds into its own `build/<preset>` directory:

| Preset | Purpose |
|---|---|
| `debug` | Plain debug build |
| `asan` | AddressSanitizer + UndefinedBehaviorSanitizer |
| `tsan` | ThreadSanitizer |
| `release` | Optimized build of the benchmarks only |

The tests include a randomized stress test (`Stress.Short`, 5 seconds). Its long form restarts
publishers, churns subscribers and kills subscriber processes for ten minutes:

```bash
./build/tsan/tests/rtbus_stress 600
```

How to reproduce the benchmarks is in [bench/RESULTS.md](../bench/RESULTS.md).

## Project layout

```
include/rtbus/          public headers
include/rtbus/detail/   the transport's internals
src/                    library sources
tests/                  GoogleTest suites and the stress test
bench/                  latency harness, microbenchmarks and results
docs/                   this file
```
