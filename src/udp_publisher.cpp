#include "rtbus/detail/udp_publisher.hpp"

#include <cstring>
#include <random>
#include <stdexcept>
#include <utility>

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
  header_.fragment_count = 1;
}

void UdpPublisher::publish(const void* message, std::size_t size) {
  if (size > kMaxFragmentSize) {
    throw std::invalid_argument("rtbus: a message over " + std::to_string(kMaxFragmentSize) +
                                " bytes does not fit in one datagram");
  }
  header_.message_size = static_cast<std::uint32_t>(size);
  encode(header_, datagram_.data());
  std::memcpy(datagram_.data() + kHeaderWireSize, message, size);
  if (!socket_.send_to(datagram_.data(), kHeaderWireSize + size, group_)) {
    ++unsent_;
  }
  ++header_.sequence;
}

}  // namespace rtbus::detail
