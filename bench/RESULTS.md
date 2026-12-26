# Benchmark results

Four sets of measurements: the latency of the shared-memory transport, which comes first, and
from phase 3 the [share of messages that arrive over UDP](#udp-delivery-phase-3),
the [cost of the UDP checksum](#udp-checksum-phase-3) and the
[load of discovery](#discovery-load-phase-3).

The latency is rtbus against a Unix domain stream socket, between two processes on one machine.
It was first measured in phase 2, and again at the end of phase 3, with discovery and the UDP
transport in place; the numbers here are the new ones. The latency over UDP has not been measured.

## What is measured

- **One-way latency.** The sender fills a message, stamps it with `CLOCK_MONOTONIC` and hands
  it to the transport. The receiver stamps it again once the whole message is available to it:
  - **rtbus:** when the subscriber's callback starts.
  - **Socket:** when the last byte has been read.

  Filling the message is not part of the latency.
- **Rate and sample count.** One message every millisecond, 10,000 measured messages per case,
  after 200 warm-up messages.
- **The three transports:**
  - `unix-socket`: a `SOCK_STREAM` socketpair. Each message is framed by its length. The
    receiver blocks in `read()`.
  - `rtbus-sleep`: the default subscriber, which sleeps on a futex between messages.
  - `rtbus-busy-poll`: a subscriber whose thread spins on its queue (`WaitMode::kBusyPoll`).
- **Percentiles.** Nearest-rank, meaning the smallest sample with at least that fraction of
  samples at or below it. No run lost a message.
- **rtbus does not touch the payload before its stamp.** Its receiver has a pointer into shared
  memory and has not read the payload yet. The socket's receiver has already copied every byte.
  That difference is the point of zero-copy, but reading a large payload still costs something
  (see the `memcpy` row below).

### Machine

Measured on 2026-12-26.

| | |
|---|---|
| CPU | Intel Core i7-11390H, 4 cores / 8 threads, 5 MiB L2, 12 MiB L3 |
| OS | Ubuntu 20.04, kernel 5.15.0-139-generic (not PREEMPT_RT) |
| Compiler | g++ 10.5, `-O3 -DNDEBUG` (the `release` preset) |
| Frequency governor | `powersave`, energy preference `balance_power` |
| Idle states | C1 (1 µs exit), C2 (253 µs), C3 (1048 µs), as reported by the kernel |
| Tuning | None: no `isolcpus`, no pinned IRQs, no real-time priority |
| Load | A desktop session with an IDE and a browser (load average about 1) |

This is a laptop, not a real-time machine. The tails reported here (p99.9 and max) include
interrupts, other processes and power management.

## Run A: the machine as it is

```bash
cmake --preset release && cmake --build --preset release
./build/release/bench/rtbus_latency 10000 latency.csv
python3 bench/plot_latency.py latency.csv latency.png
```

| transport | size | p50 µs | p99 µs | p99.9 µs | max µs |
|---|---:|---:|---:|---:|---:|
| unix-socket | 64 B | 98.3 | 156.5 | 169.8 | 1004.7 |
| rtbus-sleep | 64 B | 89.3 | 137.6 | 174.6 | 274.9 |
| rtbus-busy-poll | 64 B | 0.4 | 4.2 | 9.1 | 34.9 |
| unix-socket | 4 KB | 39.4 | 172.3 | 196.6 | 701.5 |
| rtbus-sleep | 4 KB | 75.8 | 127.2 | 139.0 | 163.9 |
| rtbus-busy-poll | 4 KB | 0.3 | 3.5 | 8.7 | 22.5 |
| unix-socket | 64 KB | 125.2 | 203.8 | 341.0 | 532.4 |
| rtbus-sleep | 64 KB | 95.2 | 131.4 | 137.6 | 288.0 |
| rtbus-busy-poll | 64 KB | 0.4 | 3.9 | 4.6 | 10.4 |
| unix-socket | 1 MB | 288.3 | 654.3 | 722.0 | 1039.2 |
| rtbus-sleep | 1 MB | 86.8 | 127.7 | 138.3 | 1100.1 |
| rtbus-busy-poll | 1 MB | 0.4 | 0.7 | 1.6 | 3.9 |

![Run A: fraction of messages at least as slow as each latency](latency_untuned.png)

## Run B: the same, with idle states kept out

In run A, more than half of the messages to a sleeping rtbus subscriber took over 60 µs, and so
did about 40% or more of the socket's at every size. The likely cause is the time a CPU core
needs to wake from a deep idle state. Run B tests that explanation:

- The whole benchmark is pinned to cores 2 and 3.
- Each of those cores runs a spin loop at the lowest priority, `nice 19`.

The spinners keep the cores out of idle states. A thread that is woken still preempts them at
once, so the wake-up itself stays in the measurement.

```bash
nice -n 19 taskset -c 2 sh -c 'while :; do :; done' &
nice -n 19 taskset -c 3 sh -c 'while :; do :; done' &
taskset -c 2,3 ./build/release/bench/rtbus_latency 10000 latency.csv
kill %1 %2
```

| transport | size | p50 µs | p99 µs | p99.9 µs | max µs |
|---|---:|---:|---:|---:|---:|
| unix-socket | 64 B | 3.6 | 9.3 | 17.5 | 144.3 |
| rtbus-sleep | 64 B | 2.3 | 4.8 | 18.1 | 67.3 |
| unix-socket | 4 KB | 4.0 | 13.1 | 44.1 | 118.0 |
| rtbus-sleep | 4 KB | 2.3 | 5.8 | 21.4 | 95.0 |
| unix-socket | 64 KB | 10.5 | 26.6 | 104.0 | 134.7 |
| rtbus-sleep | 64 KB | 2.5 | 5.2 | 21.5 | 108.6 |
| unix-socket | 1 MB | 150.8 | 261.7 | 387.2 | 634.9 |
| rtbus-sleep | 1 MB | 3.4 | 7.0 | 26.1 | 36.8 |

![Run B: fraction of messages at least as slow as each latency](latency_awake_cores.png)

**Busy-polling in run B.** The busy-poll rows are left out of the table because they measure
something else here. The subscriber had to share its core with a spinner, and its p99 rose to
about 1 ms, which is one scheduler time slice. Busy-polling pays off only with a core of its own.

## Microbenchmarks

These measure the CPU cost of the publish path in one thread, with no second process and no
wake-up. The numbers are the median of 5 repetitions.

```bash
./build/release/bench/rtbus_micro --benchmark_repetitions=5 --benchmark_report_aggregates_only=true
```

| benchmark | 64 B | 4 KB | 64 KB | 1 MB |
|---|---:|---:|---:|---:|
| loan, publish to 1 subscriber, take and finish | 79 ns | 79 ns | 79 ns | 79 ns |
| `memcpy` of the same size, for comparison | 2 ns | 50 ns | 1.7 µs | 52 µs |

| subscribers | 1 | 2 | 4 | 8 |
|---|---:|---:|---:|---:|
| one publish, then every subscriber takes and finishes it (64 B) | 81 ns | 128 ns | 222 ns | 416 ns |

`WakeSignal::notify()` with no sleeping subscriber costs 15 ns. That is the price a publish
pays, per subscriber, to learn that nobody needs waking. Most of it is the sequentially
consistent fence that prevents lost wake-ups.

## What the numbers say

1. **rtbus's cost does not depend on message size.** Publishing and taking a message costs
   about 79 ns whether it is 64 B or 1 MB. Latency tells the same story:
   - Run B, sleeping subscriber: rtbus p50 stays between 2.3 and 3.4 µs at every size.
   - The socket climbs from 3.6 µs to 151 µs, the price of copying 1 MB through the kernel
     twice.
2. **For small messages on an untuned machine, waking the receiver dominates.** In run A a
   sleeping rtbus subscriber is about as slow as a socket at 64 B (89 µs against 98 µs p50), and
   slower at 4 KB (76 µs against 39 µs). Both wait for a CPU core to leave an idle state. Once
   idle states are out of the picture (run B), rtbus is ahead at every size, but at 64 B only by
   about 1 µs at p50.
3. **Busy-polling removes the wake-up entirely.** In run A it holds 0.3 to 0.4 µs p50 at every
   size, and 0.7 to 4.2 µs p99. The cost is a CPU core spinning at 100% for each such subscriber,
   and the tail reaches milliseconds if that core is shared.
4. **The worst cases come from the machine.** The max of the sleeping cases reaches 1.1 ms in
   run A and 0.6 ms in run B. Interrupts, other processes and power management cause them.
   Bounding them needs real-time tuning, which is later work (isolated cores, `SCHED_FIFO`,
   PREEMPT_RT). Nothing here claims a real-time guarantee.

### Run-to-run variation

The sleeping cases move a lot between runs on this laptop, because the idle-state governor's
decisions depend on everything else the machine is doing. Run A in phase 2, on a busier machine,
gave a p50 at 64 B of 13.9 µs for the socket and 17.0 µs for a sleeping rtbus, against 98.3 and
89.3 µs now. Run B hardly moves: 3.5 and 2.5 µs then, 3.6 and 2.3 µs now.

The code added in phase 3 therefore does not show in the latency. It may show in the
microbenchmark, where publishing and taking a message went from 72 to 75 ns up to 79 ns.

## UDP delivery (phase 3)

What share of the messages arrives when the network loses packets, by message size. Measured on
2026-12-25, on the machine above.

```bash
./bench/delivery.sh
```

- **The network** is the loopback interface of a private network namespace, where `tc netem`
  drops each packet with the given probability.
- **The formula.** A message of n fragments arrives only if all of them do: (1 - p)^n.
- **The load.** 300 to 5,000 messages per case, from 1,000 a second for the small ones to 30 a
  second for 1 MB. The callback only counts them.

Each cell is the share delivered, with the formula's in brackets:

| size | fragments | 0% loss | 0.1% loss | 1% loss | 5% loss |
|---|---:|---:|---:|---:|---:|
| 64 B | 1 | 100% | 99.9% (99.9%) | 99.0% (99.0%) | 95.4% (95.0%) |
| 4 KB | 3 | 100% | 99.7% (99.7%) | 97.0% (97.0%) | 85.7% (85.7%) |
| 16 KB | 12 | 100% | 98.9% (98.8%) | 88.6% (88.6%) | 54.3% (54.0%) |
| 64 KB | 47 | 100% | 94.8% (95.4%) | 63.2% (62.4%) | 8.0% (9.0%) |
| 256 KB | 185 | 100% | 83.2% (83.1%) | 17.8% (15.6%) | 0.0% (0.0%) |
| 1 MB | 737 | 99.0% | 48.3% (47.8%) | 0.3% (0.1%) | 0.0% (0.0%) |

The formula holds. Large messages need a network that loses almost nothing, or a mode that
sends lost fragments again, which is planned.

### The receive buffer

At 0% loss the network drops nothing, and yet 1% of the 1 MB messages is missing. The kernel's
count of datagrams that found the socket's receive buffer full (`RcvbufErrors`) explains it: a
message is sent in one burst, and if the receiving thread is late, the buffer overflows. The
share delivered with 0% loss, in three runs of each size of buffer:

| buffer | 256 KB | 1 MB |
|---|---:|---:|
| 208 KB: the default, which rtbus used before this measurement | 98.2 to 99.2% | 93.7 to 98.7% |
| 416 KB: the most Linux allows with the default `rmem_max` | 100% | 98.0 to 99.7% |
| 4 MB: what rtbus asks for | 100% | 100% |

So rtbus now asks for 4 MB, and gets it where `net.core.rmem_max` is at least 2 MB. This table
comes from a copy of the program that sets the buffer itself, run in a container allowed to
pass the limit (`SO_RCVBUFFORCE`).

### Slow callbacks

The callback runs on the thread that empties the buffer. 1 MB messages, one every 33 ms, at 0%
loss, with a callback that sleeps. One run of each, 180 messages; the age is the median time
from sending a message to the start of its callback:

| the callback takes | 208 KB buffer | 4 MB buffer |
|---|---:|---:|
| 20 ms, every message | 98%, 16 ms old | 100%, 17 ms old |
| 60 ms, once in 30 messages | 94%, 18 ms old | 100%, 17 ms old |
| 40 ms, every message | 49%, 17 ms old | 69%, 67 ms old |

A larger buffer absorbs a callback that is slow now and then. It cannot help one that is always
slower than the messages come, and there it makes the messages older.

## UDP checksum (phase 3)

Does the network limit the rate of a UDP publisher, or the CRC-32 of each message? Measured on
2026-12-25, on the machine above. The numbers are the median of 5 repetitions.

```bash
./build/release/bench/rtbus_micro --benchmark_filter='checksum|udp_publish' \
  --benchmark_repetitions=5 --benchmark_report_aggregates_only=true
```

`publish` is a whole publish in one thread, checksum included, on the loopback interface to a
group that nobody has joined. No network card or driver takes part, so a real network may give
another rate.

| | 64 B | 4 KB | 64 KB | 1 MB |
|---|---:|---:|---:|---:|
| CRC-32, one byte at a time (before) | 140 ns | 10.8 µs | 173 µs | 2.77 ms |
| `publish` with it | 2.0 µs | 16.6 µs | 264 µs | 4.29 ms |
| CRC-32, eight bytes at a time (now) | 27 ns | 2.2 µs | 36 µs | 0.57 ms |
| `publish` with it | 2.1 µs | 8.5 µs | 141 µs | 2.12 ms |

- **Before**, the checksum was about 65% of a publish from 4 KB up, and held a publisher of 1 MB
  messages to 2.0 Gbit/s. It did one table lookup per byte, each waiting for the one before.
- **Now** it is about a quarter, and the same publisher reaches 4.0 Gbit/s. The rest is mostly
  sending the fragments, one system call each.
- **Latency.** The publisher computes the checksum before it sends the first fragment, and the
  subscriber after the last one arrives, so a 1 MB message used to wait 5.5 ms for the two. Now
  it waits 1.1 ms.
- **On the wire** nothing changed: it is the same CRC-32.

CRC-32C, which this CPU has an instruction for, took 0.13 to 0.18 ms for 1 MB in a trial. It was
not chosen: it is a different checksum, it needs a second implementation for CPUs without the
instruction, and by the numbers above it would take only about a fifth more off a publish.

## Discovery load (phase 3)

How busy a Node's discovery thread is, and how steadily it announces, by how many publishers
and subscribers (participants) there are on the network. Measured on 2026-12-25, on the machine
above.

```bash
./build/release/bench/rtbus_discovery load
```

- **The setup.** One real Node with five participants, and a sender that plays all the others,
  five to a Node. Every participant announces itself every 100 ms, and every topic has two.
- **Busy** is the CPU time of the discovery thread out of the time that passed: the median of
  three runs of 2 seconds. The kernel's work to deliver a datagram on loopback falls on the
  sender, so it is not counted.

| participants | 10 | 100 | 1,000 | 5,000 |
|---|---:|---:|---:|---:|
| busy, before | 0.2% | 1.3% | 9.5% | 100% |
| busy, now | 0.2% | 1.1% | 4.7% | 11.4% |

**Before**, every announcement went through the whole table of participants to list who is alive
on its topic, even when nobody in the Node watches that topic. The announcements and the table
both grow with the participants, so the work grew with their square. With 5,000 the thread could
not keep up, and two of the three runs ended with 3% and 11% of the announcements not handled.

**Now** the Node first checks whether anyone in it watches the topic. (Later runs of the same
code with 5,000 gave up to 15%.) In a Node with a few topics of its own, that leaves out nearly
all of the announcements. A Node that watches most of the topics on the network still pays the
old price.

### The pace of the announcements

A Node announces its participants every 100 ms, and whoever hears nothing from one for 300 ms
takes it for dead. So how far apart are a Node's announcements really?

```bash
./build/release/bench/rtbus_discovery pace
```

Ten real Nodes run in one process, and the sender plays the rest. An observer in the group notes
when the kernel received each announcement of the ten. Each case lasts 20 seconds and gives about
2,000 gaps. The lowest and highest of two runs, in ms:

| participants | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|
| 100 | 100.6 to 100.7 | 101.4 | 101.6 to 109.8 | 101.6 to 110.5 |
| 1,000 | 100.0 | 100.5 | 100.9 to 101.1 | 100.9 to 103.0 |
| 5,000 | 100.0 | 100.1 to 101.0 | 101.8 to 113.3 | 102.7 to 120.1 |

The longest gap is 120 ms, well inside the 300 ms, and no Node took a live participant on its
own topics for dead (the others were not checked). The machine had little else to do: the pace
under heavy load from other programs was not measured.

**When a Node cannot keep up.** With the table walk still in place, 5,000 participants keep the
thread 100% busy. The same run then had a Node silent for 12 seconds: the thread sent its
announcements only after it had emptied its socket, and the socket never emptied. It now stops
listening when its own announcements are due, and in that run the longest gap is 130 ms. Such a
Node still loses announcements, though, and takes live participants for dead: on the Nodes' own
topics alone, their watchers were told so 1,710 times in the 20 seconds, over the ten Nodes. The
change keeps it alive in the eyes of others, not well informed.

### A new Node joins

Whoever hears a participant it does not know answers with all of its own, so a new Node
is hit by everyone's announcements together. Does it hear them all, and how soon?

```bash
./build/release/bench/rtbus_discovery join
```

The new Node is real, and four threads answer in place of all the others. Two cases:

- **Answers only**, 50 joins: nobody announces but in answer, which shows what the answers alone
  bring.
- **As in real life**, 30 joins: everyone also announces every 100 ms.

| participants | joins that missed some answers | least known from answers | everyone known, p50 | max |
|---|---:|---:|---:|---:|
| 100 | 0 of 50 | 100% | 0.9 ms | 1.4 ms |
| 1,000 | 3 of 50 | 84% | 2.4 ms | 100 ms |
| 5,000 | 13 of 50 | 80% | 10.0 ms | 105 ms |

Most joins know everyone within a few milliseconds. In the others the new Node's thread woke up
late and its receive buffer filled: in a separate check of 60 joins, the kernel counted dropped
datagrams (`RcvbufErrors`) in both that missed some. What was lost comes with the next period,
so everyone is known within about 100 ms, as it would be with no answers at all. This host
allows a buffer of 416 KB; rtbus asks for 4 MB.

The answers here come almost together. Nineteen real Nodes (95 participants) in place of the
threads took 3.1 ms at p50 and 3.9 ms at most.

### Many Nodes start together

The answers help one newcomer. When many Nodes start at the same moment, each of them is a
newcomer to all the others.

```bash
./build/release/bench/rtbus_discovery start
```

All the Nodes are real, with five participants each, in one process on this one machine. Each
case is 8 starts, and each time is until a Node knows everyone. The lowest and highest of two
runs, in ms:

| Nodes | p50, before | p50, now | max, before | max, now |
|---:|---:|---:|---:|---:|
| 10 | 2.2 | 2.2 | 3.1 to 6.2 | 2.7 to 2.8 |
| 50 | 40.3 to 40.4 | 12.7 to 15.3 | 131 to 171 | 72 to 94 |
| 100 | 175 to 205 | 87 to 100 | 325 to 345 | 236 to 241 |

**Before**, a Node answered every newcomer it heard of, with all of its participants, and
everyone had to read every answer. In a trial of 50 Nodes without any answers, the p50 was 8 to
10 ms, so the answers were what held them up.

**Now** a Node answers at most once in 10 ms, and the newcomers in between share an answer.

In the second that followed each start, no Node took another for dead, before or now. A hundred
Nodes are a heavy load for one laptop, and its CPU is part of these times; on machines of their own
they were not measured.
