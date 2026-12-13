#include "rtbus/detail/udp_publisher.hpp"

#include <algorithm>
#include <cstring>
#include <random>
#include <stdexcept>
#include <utility>

#include "rtbus/detail/crc32.hpp"

namespace rtbus::detail {
namespace {

std::uint64_t random_publisher_id() {
  std::random_device device;
  return (static_cast<std::uint64_t>(device()) << 32) | device();
}

}  // namespace

UdpPublisher::UdpPublisher(const std::string& topic, const MessageType& type, Endpoint group,
                           const std::string& interface_address)
    : socket_(UdpSocket::multicast_sender(interface_address)), group_(std::move(group)) {
  header_.topic_id = fnv1a(topic.data(), topic.size());
  header_.type_fingerprint = type.fingerprint;
  header_.publisher_id = random_publisher_id();
}

void UdpPublisher::publish(const void* message, std::size_t size) {
  if (size > kMaxMessageSize) {
    throw std::invalid_argument("rtbus: a message over " + std::to_string(kMaxMessageSize) +
                                " bytes does not fit in the fragments a header can number");
  }
  header_.message_size = static_cast<std::uint32_t>(size);
  header_.checksum = crc32(message, size);
  header_.fragment_count =
      static_cast<std::uint16_t>((size + kMaxFragmentSize - 1) / kMaxFragmentSize);

  const auto* bytes = static_cast<const std::uint8_t*>(message);
  for (std::uint16_t index = 0; index < header_.fragment_count; ++index) {
    const std::size_t offset = std::size_t{index} * kMaxFragmentSize;
    const std::size_t fragment_size = std::min(kMaxFragmentSize, size - offset);
    header_.fragment_index = index;
    encode(header_, datagram_.data());
    std::memcpy(datagram_.data() + kHeaderWireSize, bytes + offset, fragment_size);
    if (!socket_.send_to(datagram_.data(), kHeaderWireSize + fragment_size, group_)) {
      // The fragments still to come could not make the message whole.
      ++unsent_;
      break;
    }
  }
  ++header_.sequence;
}

}  // namespace rtbus::detail
