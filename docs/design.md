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

For a publisher and subscribers that cannot share memory: on different hosts, or in
containers with a `/dev/shm` each. A `Node` picks the way by itself. A subscriber reads a
publisher in its own shared-memory domain through shared memory, and takes one elsewhere over
UDP only while none lives in its own. A publisher sends over UDP only while a subscriber
elsewhere is alive, so a topic whose subscribers are all local sends nothing on the network.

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
  `Subscriber` does not offer these counts yet.
- **Topic addresses come from topic names.** A topic's multicast group and port are worked out
  from a hash of its name: a group in `239.192.0.0/14` and a port from 7410 to 8409. A
  publisher and its subscribers meet there without asking anyone.
- **Discovery.** A thread on the group `239.255.0.1:7400` announces a node's publishers and
  subscribers every 100 ms and listens to everyone else's announcements. An announcement is 43
  bytes: role (publisher or subscriber), id, topic, message type, shared-memory domain and
  lease. A participant not heard from for its lease (300 ms, three announcement periods) is
  taken for dead at the next tick, so within 400 ms, and one that closes cleanly says goodbye
  at once.
- **Shared-memory domain.** Two processes can share memory only on one kernel and with the same
  `/dev/shm` mounted. The domain is a hash of the kernel's boot id and the device number of
  `/dev/shm`, so two containers on one host, each with a `/dev/shm` of its own, are told apart
  as two hosts are. A host id would wrongly put them together.

## Limits

- **Topics:** one publisher per topic, and at most 8 subscribers per topic in each
  shared-memory domain; subscribers elsewhere, over UDP, are not limited. A subscriber over the
  limit is refused: `subscribe()` throws, or, if it was waiting for its publisher, it reports
  the full topic through `SubscriberOptions::on_error` and keeps trying.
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
  of another type in the same shared-memory domain throws. A subscriber waiting for its
  publisher keeps waiting past one of another type, here or elsewhere, and reports it through
  `SubscriberOptions::on_error`.
- **UDP between different machines:** a message travels as its raw bytes, so both hosts must
  agree on byte order and on the type's size and layout.
- **UDP message size:** at most 65,535 fragments, about 93 MB. A message arrives only if every
  fragment does: if each datagram is lost with probability p, a message of n fragments arrives
  with probability (1 - p)^n. Large messages over a lossy network need a reliable mode, which
  does not exist yet.
- **UDP network speed:** every datagram is a system call on a kernel socket. The transport is
  aimed at robot and vehicle networks, not at the rates that need kernel bypass.
- **UDP topic addresses:** two topics can hash to the same group; among 100 topics, the chance
  that some pair does is about 2%. Every datagram carries its topic's id, so a subscriber drops
  the other topic's datagrams. The cost is traffic, not wrong messages.
- **UDP and one publisher per topic:** shared memory enforces it, since a second publisher
  cannot create the topic's segment. Over UDP nothing can stop a second host from publishing
  the same topic. A subscriber reports it through `SubscriberOptions::on_error` and keeps to
  one publisher meanwhile: the one in its own shm domain if there is one, and otherwise the
  one elsewhere it already has.
- **No security:** messages are neither authenticated nor encrypted. Anyone on the network can
  read them or send forged ones. rtbus is meant for a closed network, such as the one inside a
  robot.
- **Threads:** a `Node` has one discovery thread, and each subscriber has two, one for shared
  memory and one for UDP. A publisher has none: it sends on the caller's thread. Idle, a
  thread sleeps in the kernel and uses no CPU. A process with hundreds of busy subscribers has
  not been measured.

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
