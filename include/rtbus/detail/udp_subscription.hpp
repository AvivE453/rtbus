#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "rtbus/detail/chunk_pool.hpp"
#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/sequence_tracker.hpp"
#include "rtbus/detail/udp_socket.hpp"

namespace rtbus::detail {

// Receives one topic's messages from a multicast group and passes each new one to a
// callback. It has no thread of its own: its owner calls receive_some() for as long as the
// socket has datagrams waiting.
class UdpSubscription {
 public:
  using Callback = std::function<void(const void* payload)>;

  UdpSubscription(const std::string& topic, const MessageType& type, const Endpoint& group,
                  const std::string& interface_address, Callback callback);

  // Datagrams that receive_some() takes at most.
  static constexpr int kMaxDatagramsAtOnce = 64;

  // Takes datagrams waiting on the socket, without waiting for more, until it has delivered one
  // message or taken kMaxDatagramsAtOnce. So it returns to its owner, which may have been asked
  // to stop, even while datagrams come faster than they are handled.
  void receive_some();

  // From now on takes messages only from this publisher; 0, as at the start, takes none.
  // Checked before anything else, so another publisher's datagrams neither interrupt a
  // message being put together nor reach the sequence tracker.
  void accept_only(std::uint64_t publisher_id) noexcept { accepted_publisher_ = publisher_id; }

  [[nodiscard]] std::uint64_t lost() const noexcept { return tracker_.lost(); }
  [[nodiscard]] std::uint64_t stale() const noexcept { return tracker_.stale(); }
  // Datagrams thrown away unread: not rtbus's, not this topic and message type, not from the
  // accepted publisher, or malformed (a fragment count, fragment index or size that does not
  // fit the message type).
  [[nodiscard]] std::uint64_t rejected() const noexcept { return rejected_; }
  // Messages put together whole whose checksum did not match. They are not delivered, so
  // the next message delivered counts them as lost too, except those before the first one
  // delivered from their publisher. Any thread may ask, as for lost().
  [[nodiscard]] std::uint64_t corrupted() const noexcept {
    return corrupted_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] int fd() const noexcept { return socket_.fd(); }
  [[nodiscard]] Endpoint local_endpoint() const { return socket_.local_endpoint(); }

 private:
  // Returns whether the datagram completed a message, and it was delivered.
  bool handle_datagram(std::size_t size);
  [[nodiscard]] bool is_ours(const DatagramHeader& header, std::size_t size) const;
  [[nodiscard]] bool is_assembling(const DatagramHeader& header) const;
  [[nodiscard]] bool interrupts_a_newer_message(const DatagramHeader& header) const;
  void start_assembling(const DatagramHeader& header);
  // Returns false for a fragment that is already there.
  [[nodiscard]] bool add_fragment(const DatagramHeader& header);
  [[nodiscard]] std::uint8_t* message_bytes() {
    return reinterpret_cast<std::uint8_t*>(message_.data());
  }

  // Which message the fragments in message_ belong to.
  struct MessageId {
    std::uint64_t publisher_id;
    std::uint64_t sequence;
  };

  // Message storage in whole blocks of the strictest message alignment. A std::vector of an
  // over-aligned type hands out memory with that alignment, so the callback can read the
  // message where it was put together.
  struct alignas(ChunkPool::kAlignment) Block {
    std::array<std::uint8_t, ChunkPool::kAlignment> bytes;
  };

  std::array<std::uint8_t, kMaxDatagramSize> datagram_{};
  UdpSocket socket_;
  std::uint64_t topic_id_;
  MessageType type_;
  std::uint64_t accepted_publisher_ = 0;
  Callback callback_;
  SequenceTracker tracker_;
  std::uint64_t rejected_ = 0;
  // Relaxed: a count read on its own, which hands over no other data.
  std::atomic<std::uint64_t> corrupted_{0};
  std::uint16_t fragment_count_;
  std::vector<Block> message_;
  // One flag per fragment: a fragment delivered twice must not stand in for a missing one.
  std::vector<bool> arrived_;
  std::uint16_t fragments_in_ = 0;
  std::optional<MessageId> assembling_;
};

}  // namespace rtbus::detail
