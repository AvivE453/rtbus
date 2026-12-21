#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/udp_subscription.hpp"
#include "rtbus/file_descriptor.hpp"

namespace rtbus::detail {

// The network side of a Subscriber. It announces the subscriber to discovery for as long as
// it lives, so publishers elsewhere know to send over UDP, and runs a thread that receives
// the topic's datagrams. It takes messages only from a publisher alive outside this
// process's shm domain: a publisher inside it is read through shared memory, and taking its
// datagrams too, sent for some subscriber elsewhere, would deliver each message twice.
class NetworkSubscription {
 public:
  using Callback = UdpSubscription::Callback;

  // Starts the thread. The callback runs on it.
  NetworkSubscription(const std::string& topic, const MessageType& type,
                      std::shared_ptr<Discovery> discovery, std::uint64_t shm_domain,
                      const std::string& interface_address, Callback callback);

  // Stops watching, says goodbye, then stops the thread (after the callback in progress, if
  // any).
  ~NetworkSubscription();

  NetworkSubscription(const NetworkSubscription&) = delete;
  NetworkSubscription& operator=(const NetworkSubscription&) = delete;
  NetworkSubscription(NetworkSubscription&&) = delete;
  NetworkSubscription& operator=(NetworkSubscription&&) = delete;

 private:
  // Picks the publisher to take messages from out of everyone alive on the topic.
  void on_topic_changed(const std::vector<Announcement>& alive);
  [[nodiscard]] bool is_publisher_elsewhere(const Announcement& announcement) const;
  void run();

  std::shared_ptr<Discovery> discovery_;
  std::uint64_t shm_domain_;
  std::uint64_t type_fingerprint_;
  // Only the thread touches it, once it has started.
  UdpSubscription udp_;
  std::uint64_t id_;
  // The publisher to take messages from, 0 for none: written by the discovery thread, and
  // handed to udp_ by this subscription's thread whenever datagrams arrive.
  std::atomic<std::uint64_t> accepted_publisher_{0};
  // Readable once the destructor asks the thread to stop (an eventfd).
  FileDescriptor stop_;
  // After accepted_publisher_: watch() calls back at once, and the callback writes it.
  std::uint64_t watch_id_;
  // Last, so the thread starts only once everything it uses exists.
  std::thread thread_;
};

}  // namespace rtbus::detail
