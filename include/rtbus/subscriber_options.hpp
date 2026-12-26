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
  // Called when the subscriber cannot take the topic's messages as it should: a publisher of
  // another message type, here or elsewhere; two publishers alive at once, which only
  // publishers in different shm domains can manage, since shared memory refuses a second; a
  // topic whose shared memory already holds every subscriber it can; a publisher here from
  // another version of rtbus; or a system call that fails while it connects, such as shm_open
  // refused for lack of permission. A problem in shared memory that Node::subscribe() itself finds
  // is thrown from it instead. Each problem is reported when it appears, and again only after it
  // has gone away. The subscriber keeps trying meanwhile. With a problem in the publishers, it
  // keeps going with one publisher of its own message type, if any: the one in its own shm domain
  // if there is one, and otherwise one elsewhere, keeping to it while it lives. With any other
  // problem, it takes nothing through shared memory until the problem is gone. Runs on one of the
  // subscriber's threads, never at once with the message callback, and like it must not throw. A
  // publisher that crashed and was replaced is no second publisher: its lease runs out without its
  // renewing it. Empty by default: errors are not reported.
  std::function<void(const std::exception&)> on_error = nullptr;
};

}  // namespace rtbus
