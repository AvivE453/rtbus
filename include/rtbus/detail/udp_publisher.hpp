#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/udp_socket.hpp"

namespace rtbus::detail {

// Sends one topic's messages to a multicast group, each split into as many datagrams as it
// needs.
class UdpPublisher {
 public:
  UdpPublisher(const std::string& topic, const MessageType& type, Endpoint group,
               const std::string& interface_address);

  // Throws std::invalid_argument for a message larger than kMaxMessageSize bytes, and nothing
  // for a datagram the kernel does not send: it counts the message in unsent().
  void publish(const void* message, std::size_t size);

  // Random, so a restarted publisher is not taken for the one before it.
  [[nodiscard]] std::uint64_t id() const noexcept { return header_.publisher_id; }

  // Messages not sent whole, because the kernel's send queue was full or the kernel refused
  // a datagram. Their sequence numbers are used up all the same, so subscribers count them as
  // lost.
  [[nodiscard]] std::uint64_t unsent() const noexcept { return unsent_; }

  // What discovery tells others about this publisher: the ids its messages carry, the shm
  // domain of the process it runs in, and a lease of kAnnouncementLease.
  [[nodiscard]] Announcement announcement(AnnouncementKind kind, std::uint64_t shm_domain) const;

 private:
  UdpSocket socket_;
  Endpoint group_;
  // The fields that stay the same for every message; publish() fills in the rest.
  DatagramHeader header_;
  std::uint64_t unsent_ = 0;
  std::array<std::uint8_t, kMaxDatagramSize> datagram_{};
};

}  // namespace rtbus::detail
