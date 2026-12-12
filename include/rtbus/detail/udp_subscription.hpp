#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

#include "rtbus/detail/chunk_pool.hpp"
#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/sequence_tracker.hpp"
#include "rtbus/detail/udp_socket.hpp"

namespace rtbus::detail {

// Receives one topic's messages from a multicast group and passes each new one to a
// callback. It has no thread of its own: its owner calls receive_available() when the
// socket has datagrams waiting.
class UdpSubscription {
 public:
  using Callback = std::function<void(const void* payload)>;

  UdpSubscription(const std::string& topic, const MessageType& type, const Endpoint& group,
                  const std::string& interface_address, Callback callback);

  // Takes every datagram waiting on the socket, without waiting for more, and delivers the
  // messages that are new.
  void receive_available();

  [[nodiscard]] std::uint64_t lost() const noexcept { return tracker_.lost(); }
  [[nodiscard]] std::uint64_t stale() const noexcept { return tracker_.stale(); }
  // Datagrams thrown away unread: not rtbus's, or not this topic and message type.
  [[nodiscard]] std::uint64_t rejected() const noexcept { return rejected_; }

  [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
  [[nodiscard]] Endpoint local_endpoint() const { return socket_.local_endpoint(); }

 private:
  void handle_datagram(std::size_t size);
  [[nodiscard]] bool is_ours(const DatagramHeader& header, std::size_t size) const;

  // The message is copied here before the callback sees it: at offset kHeaderWireSize in
  // the datagram it is not aligned for its type. First, so its alignment costs no padding.
  alignas(ChunkPool::kAlignment) std::array<std::uint8_t, kMaxFragmentSize> message_{};
  std::array<std::uint8_t, kMaxDatagramSize> datagram_{};
  UdpSocket socket_;
  std::uint64_t topic_id_;
  MessageType type_;
  Callback callback_;
  SequenceTracker tracker_;
  std::uint64_t rejected_ = 0;
};

}  // namespace rtbus::detail
