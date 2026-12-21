#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/network_subscription.hpp"
#include "rtbus/detail/shm_subscription.hpp"
#include "rtbus/subscriber_options.hpp"

namespace rtbus {

class Node;

// Receives messages of type T on one topic: through shared memory from a publisher that can
// reach it, and over UDP from one that cannot. Each way has a thread of its own, and the
// callback runs on whichever received the message, but never on both at once. The message
// the callback sees is valid only during the call. Created by Node::subscribe(). Destroying
// the Subscriber unsubscribes it and stops its threads. Move-only.
template <typename T>
class Subscriber {
 public:
  // Messages overwritten because the queue was full when they arrived.
  [[nodiscard]] std::uint64_t dropped() const { return parts_->shm.dropped(); }

 private:
  friend class Node;

  // Everything a Subscriber owns, built and destroyed as one, in the order below: the
  // callback before either thread can call it and after both have stopped, and the
  // shared-memory side, which checks the topic name and the type of a publisher already
  // there, before anything is announced. As separate members of Subscriber they would not
  // keep that order: a move assignment, such as vector::erase makes, assigns members in
  // declaration order, and would destroy the old callback while the old threads still ran.
  struct Parts {
    Parts(const std::string& topic, std::function<void(const T&)> user_callback,
          const SubscriberOptions& options, std::shared_ptr<detail::Discovery> discovery,
          std::uint64_t shm_domain, const std::string& interface_address)
        : callback(std::move(user_callback)),
          shm(topic, detail::message_type<T>(), options,
              [this](const void* payload) { deliver(payload); }),
          network(topic, detail::message_type<T>(), std::move(discovery), shm_domain,
                  interface_address, [this](const void* payload) { deliver(payload); }) {}

    // Behind a lock, so the two threads take turns.
    void deliver(const void* payload) {
      const std::lock_guard<std::mutex> lock(callback_mutex);
      callback(*static_cast<const T*>(payload));
    }

    std::function<void(const T&)> callback;
    std::mutex callback_mutex;
    detail::ShmSubscription shm;
    detail::NetworkSubscription network;
  };

  Subscriber(const std::string& topic, std::function<void(const T&)> callback,
             const SubscriberOptions& options, std::shared_ptr<detail::Discovery> discovery,
             std::uint64_t shm_domain, const std::string& interface_address)
      : parts_(std::make_unique<Parts>(topic, std::move(callback), options, std::move(discovery),
                                       shm_domain, interface_address)) {}

  // On the heap, so the threads' pointer to the parts survives a move of the Subscriber.
  std::unique_ptr<Parts> parts_;
};

}  // namespace rtbus
