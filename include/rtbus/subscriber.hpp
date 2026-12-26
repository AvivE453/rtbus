#pragma once

#include <cstdint>
#include <exception>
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
// callback, like SubscriberOptions::on_error, runs on either, but never on both at once. The
// message the callback sees is valid only during the call. Created by Node::subscribe(). Destroying
// the Subscriber unsubscribes it and stops its threads. Move-only.
template <typename T>
class Subscriber {
 public:
  // Messages that newer ones replaced in the shared-memory queue because it was full. Those
  // missing over UDP are in lost().
  [[nodiscard]] std::uint64_t dropped() const { return parts_->shm.dropped(); }

  // Messages sent over UDP that were skipped over: a later one was delivered first. A message
  // is only known to be missing once a later one arrives, so the last ones a publisher sends
  // can be lost without being counted. Like corrupted(), it counts for as long as the Subscriber
  // lives, whichever publisher the messages came from, and may be called on any thread, and
  // inside the callback, where it already counts the messages missing before the current one.
  [[nodiscard]] std::uint64_t lost() const { return parts_->network.lost(); }

  // Messages that arrived over UDP damaged, and were not delivered. Each is counted in lost()
  // too, once a later message is delivered, unless it came before the first one delivered from
  // its publisher.
  [[nodiscard]] std::uint64_t corrupted() const { return parts_->network.corrupted(); }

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
          on_error(options.on_error),
          shm(topic, detail::message_type<T>(), reporting_through_lock(options),
              [this](const void* payload) { deliver(payload); }),
          network(
              topic, detail::message_type<T>(), std::move(discovery), shm_domain, interface_address,
              [this](const void* payload) { deliver(payload); },
              reporting_through_lock(options).on_error) {}

    // Behind a lock, so the two threads take turns, with each other and with report().
    void deliver(const void* payload) {
      const std::lock_guard<std::mutex> lock(callback_mutex);
      callback(*static_cast<const T*>(payload));
    }

    void report(const std::exception& error) {
      const std::lock_guard<std::mutex> lock(callback_mutex);
      on_error(error);
    }

    SubscriberOptions reporting_through_lock(SubscriberOptions options) {
      if (options.on_error) {
        options.on_error = [this](const std::exception& error) { report(error); };
      }
      return options;
    }

    std::function<void(const T&)> callback;
    std::function<void(const std::exception&)> on_error;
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
