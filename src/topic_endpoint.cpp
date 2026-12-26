#include "rtbus/detail/topic_endpoint.hpp"

#include <cstdint>

#include "rtbus/detail/message_type.hpp"

namespace rtbus::detail {
namespace {

// 239.192.0.0 to 239.195.255.255: 2^18 groups in the organization-local range, which
// routers keep inside the site.
constexpr std::uint32_t kFirstGroup = (239U << 24) | (192U << 16);
constexpr std::uint32_t kGroupCount = 1U << 18;

// Above the default discovery port, 7400, and far below the ports the kernel picks for port 0.
constexpr std::uint16_t kFirstPort = 7410;
constexpr std::uint16_t kPortCount = 1000;

std::string dotted(std::uint32_t address) {
  return std::to_string(address >> 24) + "." + std::to_string((address >> 16) & 0xFFU) + "." +
         std::to_string((address >> 8) & 0xFFU) + "." + std::to_string(address & 0xFFU);
}

}  // namespace

Endpoint topic_endpoint(const std::string& topic) {
  const std::uint64_t hash = fnv1a(topic.data(), topic.size());
  const auto group = static_cast<std::uint32_t>(kFirstGroup + hash % kGroupCount);
  // The port comes from the hash's upper half, so two topics on one group rarely also share
  // a port: the kernel then drops the other topic's datagrams before rtbus sees them.
  const auto port = static_cast<std::uint16_t>(kFirstPort + (hash >> 32) % kPortCount);
  return Endpoint{dotted(group), port};
}

}  // namespace rtbus::detail
