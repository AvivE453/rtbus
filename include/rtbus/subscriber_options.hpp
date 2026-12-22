#pragma once

#include <cstdint>
#include <exception>
#include <functional>

namespace rtbus {

enum class WaitMode : std::uint8_t {
  // The subscriber's thread sleeps in the kernel until a message arrives (futex): no CPU
  // while idle, at the price of a wake-up on every message.
  kSleep,
  // The thread spins on its queue: the lowest latency, but it keeps a CPU core busy.
  kBusyPoll,
};

struct SubscriberOptions {
  // Messages that can wait for the callback, 1 to 16. When the queue is full, a new message
  // replaces the oldest one, which is counted in Subscriber::dropped().
  std::uint32_t queue_capacity = 16;
  WaitMode wait_mode = WaitMode::kSleep;
  // Called when something is wrong with the topic's publishers: one of another message type,
  // here or elsewhere, or two of them alive at once, which only publishers in different shm
  // domains can manage, since shared memory refuses a second. Each problem is reported when
  // it appears, and again only after it has gone away. The subscriber keeps going meanwhile:
  // it takes messages from the publisher in its own shm domain, if there is one, and from one
  // publisher elsewhere, keeping to the one it has while that one lives. With one of each, the
  // callback gets both streams, interleaved. Runs on one of the subscriber's threads, never at
  // once with the message callback, and like it must not throw. A publisher that crashed and
  // was replaced is no second publisher: its lease runs out without its renewing it. Empty
  // by default: errors are not reported.
  std::function<void(const std::exception&)> on_error = nullptr;
};

}  // namespace rtbus
