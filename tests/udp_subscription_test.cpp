#include "rtbus/detail/udp_subscription.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "rtbus/detail/udp_publisher.hpp"

namespace rtbus::detail {
namespace {

const std::string loopback = "127.0.0.1";
const MessageType int_type = message_type<int>();

// A subscription to "pose" on a fresh group on loopback, that appends every message it
// delivers to `received`.
UdpSubscription subscribe(std::vector<int>& received) {
  return UdpSubscription(
      "pose", int_type, {"239.255.0.1", 0}, loopback,
      [&received](const void* message) { received.push_back(*static_cast<const int*>(message)); });
}

// The header a publisher of "pose" would send with this sequence number.
DatagramHeader pose_header(std::uint64_t sequence) {
  DatagramHeader header;
  header.topic_id = fnv1a("pose", 4);
  header.type_fingerprint = int_type.fingerprint;
  header.publisher_id = 1;
  header.sequence = sequence;
  header.message_size = sizeof(int);
  header.fragment_count = 1;
  return header;
}

// Sends a datagram built by hand, so a test can pick sequence numbers no real publisher
// would send.
void send(const UdpSubscription& subscription, const DatagramHeader& header, int value) {
  std::array<std::uint8_t, kHeaderWireSize + sizeof(int)> datagram{};
  encode(header, datagram.data());
  std::memcpy(datagram.data() + kHeaderWireSize, &value, sizeof(value));
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  ASSERT_TRUE(sender.send_to(datagram.data(), datagram.size(), subscription.local_endpoint()));
}

// Hands the subscription every datagram that arrives, until none has come for 100 ms.
void receive_until_quiet(UdpSubscription& subscription) {
  pollfd entry{subscription.fd(), POLLIN, 0};
  while (::poll(&entry, 1, /*timeout_ms=*/100) == 1) {
    subscription.receive_available();
  }
}

TEST(UdpSubscriptionTest, DeliversEveryMessageAPublisherSendsInOrder) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  UdpPublisher publisher("pose", int_type, subscription.local_endpoint(), loopback);

  for (const int value : {7, 8, 9}) {
    publisher.publish(&value, sizeof(value));
  }
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{7, 8, 9}));
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.stale(), 0u);
  EXPECT_EQ(subscription.rejected(), 0u);
}

TEST(UdpSubscriptionTest, CountsTheMessagesSkippedOverAsLost) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);

  send(subscription, pose_header(0), 10);
  send(subscription, pose_header(3), 13);
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{10, 13}));
  EXPECT_EQ(subscription.lost(), 2u);
  EXPECT_EQ(subscription.stale(), 0u);
}

TEST(UdpSubscriptionTest, DropsAMessageOlderThanTheLastDelivered) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);

  send(subscription, pose_header(5), 15);
  send(subscription, pose_header(2), 12);
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{15}));
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.stale(), 1u);
}

TEST(UdpSubscriptionTest, RejectsADatagramOfAnotherTopic) {
  std::vector<int> received;
  UdpSubscription sub = subscribe(received);
  DatagramHeader header = pose_header(5);
  header.topic_id = fnv1a("speed", 5);
  send(sub, header, 99);
  send(sub, pose_header(0), 10);
  receive_until_quiet(sub);

  EXPECT_EQ(received, (std::vector<int>{10}));
  EXPECT_EQ(sub.lost(), 0u);
  EXPECT_EQ(sub.rejected(), 1u);
  EXPECT_EQ(sub.stale(), 0u);
}

}  // namespace
}  // namespace rtbus::detail
