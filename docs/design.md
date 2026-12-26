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
  - A new publisher removes the dead one's segment and creates a fresh one. Subscribers still
    attached to the old one notice it was removed, and connect to the new one.
  - The slot and chunks of a dead subscriber are taken back, including a message it was
    reading when it died. A later subscriber marks the dead slot when its search for a free
    slot passes over it, and the publisher frees the slot at its next publish. Until then the
    dead slot holds at most its queue and one message, which the pool is sized for.
  - One gap is accepted: a subscriber killed in the few instructions between taking a message
    and marking it as the one it reads, or between finishing it and giving it back, leaks that
    one chunk. Any order that closes the gap can instead give a chunk back twice, and a chunk
    given back twice can be overwritten while still in use. Enough such leaks make `loan()`
    throw.

## The UDP transport

For a publisher and subscribers that cannot share memory: on different hosts, or in
containers with a `/dev/shm` each. A `Node` picks the transport by itself, as the next section
describes.

- **The network interface.** UDP goes out of, and comes in on, the interface whose address is
  `NodeOptions::interface_address`. The default, `127.0.0.1`, works without a network but
  reaches only processes on this host that share its network namespace. To reach other hosts or
  containers, give the address of a real interface.
- **Multicast.** The publisher sends each datagram once, to a multicast group, and the network
  copies it to every member. The publisher never addresses a subscriber: discovery tells it
  only whether anyone elsewhere listens.
- **One fragment per datagram.** A message is cut into fragments of up to 1423 bytes, so every
  datagram fits a 1500-byte Ethernet frame and IP never splits it. Each datagram starts with a
  49-byte header: a magic number and version, topic, message type, publisher, sequence number,
  message size, fragment index and count, and a CRC-32 of the whole message.
- **Reassembly.** A subscriber puts each fragment in its place, whatever order they arrive in,
  one message at a time. A message still missing fragments when the next one starts is given
  up.
- **Loss is counted, not repaired (BestEffort).** Gaps in the sequence numbers count the
  messages skipped over (`lost()`), including any that arrive late after all, since those are
  not delivered. A message older than the last one delivered is dropped (`stale()`), and so is
  a reassembled message whose CRC-32 does not match (`corrupted()`).
  `Subscriber` offers `lost()` and `corrupted()`. A gap shows only once a later message
  arrives, so the last messages a publisher sends can be lost without being counted.
- **No queue.** A message that arrives over UDP goes to the callback as soon as it is whole:
  `SubscriberOptions::queue_capacity` and `wait_mode` apply to shared memory only.
- **Topic addresses come from topic names.** A topic's multicast group and port are worked out
  from a hash of its name: a group in `239.192.0.0/14` and a port from 7410 to 8409. A
  publisher and its subscribers meet there without asking anyone.
- **Discovery.** A thread on the group `239.255.0.1`, at port `NodeOptions::discovery_port`
  (7400 by default), announces a node's publishers and subscribers every 100 ms and listens to
  everyone else's announcements. Nodes on different ports do not see each other. An
  announcement is 43 bytes: a magic number and version, kind (alive or goodbye), role
  (publisher or subscriber), id, topic, message type, shared-memory domain and lease. A
  participant not heard from for its lease (300 ms, three announcement periods) is taken for
  dead at the next tick, so within 400 ms, and one that closes cleanly says goodbye at once.
- **Shared-memory domain.** Two processes can share memory only on one kernel and with the same
  `/dev/shm` mounted. The domain is a hash of the kernel's boot id and the device number of
  `/dev/shm`, so two containers on one host, each with a `/dev/shm` of its own, are told apart
  as two hosts are. A host id would wrongly put them together.

## How a Node chooses a transport

Every publisher and every subscriber is announced on discovery, with its role, its message
type and its shared-memory domain. Each side decides from those announcements alone; nobody
hands out connections.

- **A publisher sends over UDP only while someone elsewhere listens:** while a live subscriber
  of its message type is announced from another shm domain. It stops when the last one says
  goodbye or its lease runs out. Sending always would put every topic on the network at its
  full rate, a 1 MB camera frame at 30 Hz included, with nobody to receive it. That is why
  subscribers announce themselves too, as in DDS and eCAL. A message not sent uses up no
  sequence number, so a subscriber that joins late does not count the messages before it as
  lost.
- **A subscriber reads its own shm domain through shared memory.** A publisher in its own domain
  is never read over UDP. Over UDP it takes the datagrams of one publisher only, chosen by id
  among the live publishers elsewhere of its message type, and drops the rest before
  reassembly. It keeps that publisher while it lives, rather than jump between two: the
  callback would get their streams by turns, and since a subscriber follows the sequence
  numbers of one publisher at a time and starts over at each jump, the messages missed in
  between would be counted nowhere. While a publisher of its message type lives in its own
  domain, it takes none over UDP: the callback would get two streams, interleaved.
- **Newcomers are answered without waiting for the next period.** A participant announces itself
  as soon as it is created, and a Node that hears one it does not know answers with all of its
  own. A new subscriber and an existing publisher usually learn of each other within a network
  round trip, not up to 100 ms later. Messages published before then do not reach the newcomer.
  A Node that has just announced or answered waits up to 10 ms, and newcomers in between share
  one answer: when many Nodes start together, answering each one would keep them all busy with
  answers.
- **Announcing comes before listening.** A Node may hear announcements faster than it handles
  them. It stops listening when its own are due, sends them, and then goes on: otherwise it
  would fall silent, and everyone would take its publishers and subscribers for dead.
- **One callback at a time.** A subscriber has one thread for shared memory and one for UDP, and
  both can deliver at once, for instance while a publisher here takes over from one elsewhere.
  A mutex around the callback keeps the calls one at a time, as code written for one thread
  expects, and `on_error` runs under the same mutex.

## Problems a subscriber reports

A subscriber reports these through `SubscriberOptions::on_error`, on one of its own threads,
and keeps running. A problem in shared memory that `Node::subscribe()` itself finds is thrown
from it instead.

- **A publisher of another message type**, here or elsewhere. The subscriber waits past it for
  one of its own type.
- **A full topic**, while the subscriber waits for its publisher.
- **A publisher here from another version of rtbus**, whose shared memory it cannot read.
- **A system call that fails while the subscriber connects**, such as `shm_open` refused for lack
  of permission. After that none should fail, short of a bug in rtbus or a machine out of memory,
  and one that does ends the process with its error message.
- **More than one live publisher on the topic**, here and elsewhere or both elsewhere. A
  publisher that crashes and is restarted at once would look like two for the rest of the old
  one's lease, 300 ms. So two count only once both were heard renewing after both were known: a
  crashed publisher never renews.

Each problem is reported once when it appears, not at every renewal, and again if it goes away
and comes back.

The discovery thread finds the problems seen over the network, but does not report them
itself. `on_error` waits for the callback, which may be slow, and meanwhile the Node would stop
announcing: leases elsewhere would run out, and publishers elsewhere would stop sending to it.
The discovery thread sets a bit and wakes the subscriber's UDP thread through an `eventfd`, and
that thread reports.

## Limits

- **Topics:** one publisher per topic, and at most 8 subscribers per topic in each
  shared-memory domain; subscribers elsewhere, over UDP, are not limited. A subscriber over the
  limit is refused: `subscribe()` throws, or, if it was waiting for its publisher, it reports
  the full topic through `SubscriberOptions::on_error` and keeps trying.
- **Loans:** at most 2 outstanding loans per publisher. `loan()` does not zero the message: a
  field without a default member initializer holds whatever an earlier message left in that
  chunk until it is written. Write every field, or give the fields defaults in the struct.
- **Received messages:** the message passed to the callback is the chunk in shared memory, or,
  over UDP, the buffer the message was put together in, and it is valid only during the call.
  A pointer kept past the callback may later see another message, or one half-written, and
  reading it is a data race. To keep a message, copy it inside the callback:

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
- **UDP receive buffer:** datagrams wait in a kernel buffer until the subscriber's thread reads
  them, and those that find it full are lost, even on a perfect network. rtbus asks for 4 MB,
  room for a whole 1 MB message, but Linux allows a program twice `net.core.rmem_max`, which is
  416 KB with the usual default. To receive messages of more than about 256 KB, raise it on the
  receiving host:

  ```bash
  echo "net.core.rmem_max=2097152" | sudo tee /etc/sysctl.d/60-rtbus.conf
  sudo sysctl --system
  ```
- **Slow callbacks over UDP:** the callback runs on the thread that reads the datagrams, so
  while it runs they wait. One that always takes longer than the time between messages fills
  the buffer: messages are lost, and those delivered are old. Keep it short, and hand long work
  to another thread.
- **UDP network speed:** every datagram is a system call on a kernel socket. The transport is
  aimed at robot and vehicle networks, not at the rates that need kernel bypass.
- **UDP topic addresses:** two topics can hash to the same group; among 100 topics, the chance
  that some pair does is about 2%. Their ports nearly always differ, and then the kernel drops
  the other topic's datagrams. If the ports are the same too, the subscriber drops them, since
  every datagram carries its topic's id. The cost is traffic, not wrong messages.
- **UDP and several network interfaces:** a socket that joins a group through one interface also
  receives that group's datagrams arriving on any other interface some process on the host
  joined it on, since Linux leaves `IP_MULTICAST_ALL` on. Two Nodes on one host with different
  `interface_address` values therefore receive each other's traffic on a shared topic. Turning
  the option off is planned.
- **UDP and one publisher per topic:** shared memory enforces it, since a second publisher
  cannot create the topic's segment. Over UDP nothing can stop a second host from publishing
  the same topic. A subscriber reports it through `SubscriberOptions::on_error` and keeps to
  one publisher of its message type meanwhile: the one in its own shm domain if there is one,
  and otherwise the one elsewhere it already has.
- **Late error reports:** `on_error` waits for the same mutex as the message callback, and the
  mutex does not hand out turns in order. While messages arrive faster than the callback
  handles them, a report can be delayed.
- **No security:** messages are neither authenticated nor encrypted. Anyone on the network can
  read them or send forged ones. rtbus is meant for a closed network, such as the one inside a
  robot.
- **Number of participants:** every Node hears every announcement on the network. With 1,000
  publishers and subscribers its discovery thread is about 5% busy, and with 5,000 between 11 and
  15%; more were not measured. A Node that itself takes part in most of the topics pays more,
  since each announcement on a topic of its own makes it go through all the participants it
  knows. One that cannot keep up still announces itself on time, but loses announcements of
  others and can take live ones for dead.
- **Threads:** a `Node` has one discovery thread, and each subscriber has two, one for shared
  memory and one for UDP. A publisher has none: it sends on the caller's thread. An idle thread
  sleeps in the kernel and wakes only for short checks: discovery and a connected shared-memory
  thread every 100 ms, and one still looking for a publisher every 10 ms. The exception is the
  shared-memory thread of a busy-polling subscriber, which spins while it is connected. A process
  with hundreds of busy subscribers has not been measured.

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

The end-to-end tests (`tests/two_domains_test.cpp`) run a real Node in a forked child. A child
given a `/dev/shm` of its own, through a new user and mount namespace with a fresh tmpfs and
without root, is in another shm domain, as a container on the same host is. It reaches the
parent over UDP only. The tests that need such a child skip where unprivileged user namespaces
are turned off, and under `tsan`: its runtime starts a thread in every child, and the kernel
refuses a new user namespace to a process with more than one thread. ThreadSanitizer cannot
see across processes anyway; the threads inside one process are covered by the other tests.

Two containers test the same thing with nothing simulated but the packet loss:

```bash
./tests/containers/run.sh    # needs Docker with buildx
```

One container publishes small poses and 14 KB frames, and the other receives them. The script
fails unless the messages arrive over UDP, and then, with 5% of the packets lost (`tc netem`),
unless `lost()` is exactly the number of messages missing and no frame arrives damaged. CI does
not run it.

How to reproduce the benchmarks is in [bench/RESULTS.md](../bench/RESULTS.md).

## Project layout

```
include/rtbus/          public headers
include/rtbus/detail/   the internals of both transports and of discovery
src/                    library sources
tests/                  GoogleTest suites and the stress test
tests/containers/       two programs that talk over UDP, and run.sh, which runs them in two containers
bench/                  benchmarks of latency, UDP delivery and discovery, and their results
docs/                   this file
```
