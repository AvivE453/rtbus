#include "rtbus/detail/udp_subscription.hpp"

#include <algorithm>
#include <cstring>
#include <optional>
#include <utility>

#include "rtbus/detail/crc32.hpp"

namespace rtbus::detail {

UdpSubscription::UdpSubscription(const std::string& topic, const MessageType& type,
                                 const Endpoint& group, const std::string& interface_address,
                                 Callback callback)
    : socket_(UdpSocket::join(group, interface_address)),
      topic_id_(fnv1a(topic.data(), topic.size())),
      type_(type),
      callback_(std::move(callback)),
      fragment_count_(fragments_for(type.size)),
      message_((type.size + ChunkPool::kAlignment - 1) / ChunkPool::kAlignment),
      arrived_(fragment_count_) {}

void UdpSubscription::receive_some() {
  for (int taken = 0; taken < kMaxDatagramsAtOnce; ++taken) {
    const std::optional<std::size_t> size = socket_.receive(datagram_.data(), datagram_.size());
    if (!size || handle_datagram(*size)) {
      return;
    }
  }
}

bool UdpSubscription::handle_datagram(std::size_t size) {
  const std::optional<DatagramHeader> header = decode(datagram_.data(), size);
  if (!header || !is_ours(*header, size)) {
    ++rejected_;
    return false;
  }
  if (!is_assembling(*header)) {
    if (interrupts_a_newer_message(*header)) {
      return false;
    }
    start_assembling(*header);
  }
  if (!add_fragment(*header) || fragments_in_ < fragment_count_) {
    return false;
  }
  if (crc32(message_bytes(), type_.size) != header->checksum) {
    corrupted_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  if (tracker_.on_message(header->publisher_id, header->sequence) ==
      SequenceTracker::Verdict::kStale) {
    return false;
  }
  callback_(message_bytes());
  return true;
}

bool UdpSubscription::is_assembling(const DatagramHeader& header) const {
  return assembling_ && assembling_->publisher_id == header.publisher_id &&
         assembling_->sequence == header.sequence;
}

// A late fragment of a message already given up on must not make us give up a newer one
// still being put together. Once the newer one is whole, an older message may go ahead: the
// tracker drops it as stale, unless the newer one was damaged and never delivered.
bool UdpSubscription::interrupts_a_newer_message(const DatagramHeader& header) const {
  return assembling_ && fragments_in_ < fragment_count_ &&
         assembling_->publisher_id == header.publisher_id &&
         header.sequence < assembling_->sequence;
}

void UdpSubscription::start_assembling(const DatagramHeader& header) {
  assembling_ = MessageId{header.publisher_id, header.sequence};
  std::fill(arrived_.begin(), arrived_.end(), false);
  fragments_in_ = 0;
}

bool UdpSubscription::add_fragment(const DatagramHeader& header) {
  const std::uint16_t index = header.fragment_index;
  if (arrived_[index]) {
    return false;
  }
  std::memcpy(message_bytes() + std::size_t{index} * kMaxFragmentSize,
              datagram_.data() + kHeaderWireSize, fragment_size(type_.size, index));
  arrived_[index] = true;
  ++fragments_in_;
  return true;
}

bool UdpSubscription::is_ours(const DatagramHeader& header, std::size_t size) const {
  // The index is checked before fragment_size() uses it: past the last fragment, the
  // subtraction inside would wrap around.
  return accepted_publisher_ != 0 && header.publisher_id == accepted_publisher_ &&
         header.topic_id == topic_id_ && header.type_fingerprint == type_.fingerprint &&
         header.message_size == type_.size && header.fragment_count == fragment_count_ &&
         header.fragment_index < fragment_count_ &&
         size == kHeaderWireSize + fragment_size(type_.size, header.fragment_index);
}

}  // namespace rtbus::detail
