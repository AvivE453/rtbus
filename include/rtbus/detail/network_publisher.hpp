#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/udp_publisher.hpp"

namespace rtbus::detail {

// The network side of a Publisher. It announces the publisher to discovery for as long as it
// lives, watches the topic's subscribers, and sends a message over UDP only while one of them
// is outside this process's shm domain: the subscribers inside it read shared memory.
class NetworkPublisher {
 public:
  NetworkPublisher(const std::string& topic, const MessageType& type,
                   std::shared_ptr<Discovery> discovery, std::uint64_t shm_domain,
                   const std::string& interface_address);

  // Stops watching, then says goodbye.
  ~NetworkPublisher();

  NetworkPublisher(const NetworkPublisher&) = delete;
  NetworkPublisher& operator=(const NetworkPublisher&) = delete;
  NetworkPublisher(NetworkPublisher&&) = delete;
  NetworkPublisher& operator=(NetworkPublisher&&) = delete;

  // Sends the message over UDP if a subscriber outside this shm domain listens, and does
  // nothing otherwise.
  void publish(const void* message, std::size_t size);

 private:
  std::shared_ptr<Discovery> discovery_;
  UdpPublisher udp_;
  std::uint64_t shm_domain_;
  std::uint64_t id_;
  // Written by the discovery thread, read by publish().
  std::atomic<bool> subscribers_elsewhere_{false};
  // After subscribers_elsewhere_: watch() calls back at once, and the callback writes it.
  std::uint64_t watch_id_;
};

}  // namespace rtbus::detail
