#include "rtbus/detail/topic_endpoint.hpp"

#include <arpa/inet.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>

namespace rtbus::detail {
namespace {

std::string numbered_topic(int i) { return "topic" + std::to_string(i); }

// The address as one 32-bit number, or 0 if it is not a valid IPv4 address.
std::uint32_t as_number(const std::string& address) {
  in_addr parsed{};
  if (::inet_pton(AF_INET, address.c_str(), &parsed) != 1) {
    return 0;
  }
  return ntohl(parsed.s_addr);
}

// Fixed values, not two calls compared: a publisher and a subscriber on different hosts, or
// built from different versions, must reach the same endpoint.
TEST(TopicEndpointTest, MapsATopicToAFixedEndpoint) {
  const Endpoint endpoint = topic_endpoint("camera");

  EXPECT_EQ(endpoint.address, "239.193.89.78");
  EXPECT_EQ(endpoint.port, 7572);
}

// 1000 names over 2^18 groups share one about twice on average. A mapping that used only
// part of the hash would bunch them into far fewer groups.
TEST(TopicEndpointTest, SpreadsTopicsOverTheGroups) {
  std::set<std::string> groups;
  for (int i = 0; i < 1000; ++i) {
    groups.insert(topic_endpoint(numbered_topic(i)).address);
  }

  EXPECT_GE(groups.size(), 990u);
}

TEST(TopicEndpointTest, KeepsEveryTopicInsideTheTopicRanges) {
  const std::uint32_t first_group = as_number("239.192.0.0");
  const std::uint32_t last_group = as_number("239.195.255.255");

  for (int i = 0; i < 1000; ++i) {
    const Endpoint endpoint = topic_endpoint(numbered_topic(i));
    const std::uint32_t group = as_number(endpoint.address);
    EXPECT_GE(group, first_group) << endpoint.address;
    EXPECT_LE(group, last_group) << endpoint.address;
    EXPECT_GE(endpoint.port, 7410);
    EXPECT_LE(endpoint.port, 8409);
  }
}

}  // namespace
}  // namespace rtbus::detail
