#include "rtbus/detail/udp_subscription.hpp"

#include <cstring>
#include <optional>
#include <utility>

namespace rtbus::detail {

UdpSubscription::UdpSubscription(const std::string& topic, const MessageType& type,
                                 const Endpoint& group, const std::string& interface_address,
                                 Callback callback)
    : socket_(UdpSocket::join(group, interface_address)),
      topic_id_(fnv1a(topic.data(), topic.size())),
      type_(type),
      callback_(std::move(callback)) {}

void UdpSubscription::receive_available() {
  while (const std::optional<std::size_t> size =
             socket_.receive(datagram_.data(), datagram_.size())) {
    handle_datagram(*size);
  }
}

void UdpSubscription::handle_datagram(std::size_t size) {
  const std::optional<DatagramHeader> header = decode(datagram_.data(), size);
  if (!header || !is_ours(*header, size)) {
    ++rejected_;
    return;
  }
  if (tracker_.on_message(header->publisher_id, header->sequence) ==
      SequenceTracker::Verdict::kStale) {
    return;
  }
  std::memcpy(message_.data(), datagram_.data() + kHeaderWireSize, header->message_size);
  callback_(message_.data());
}

bool UdpSubscription::is_ours(const DatagramHeader& header, std::size_t size) const {
  return header.topic_id == topic_id_ && header.type_fingerprint == type_.fingerprint &&
         header.message_size == type_.size && size == kHeaderWireSize + header.message_size;
}

}  // namespace rtbus::detail
