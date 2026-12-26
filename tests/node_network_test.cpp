#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/shm_domain.hpp"
#include "rtbus/detail/topic_endpoint.hpp"
#include "rtbus/detail/udp_socket.hpp"
#include "rtbus/node.hpp"

namespace rtbus {
namespace {

using detail::Announcement;
using detail::AnnouncementKind;
using detail::Role;
using detail::UdpSocket;
using std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;

const std::string loopback = "127.0.0.1";

// Long enough for discovery to take in what was sent to it: loopback delivers in
// microseconds. Waiting is only needed for a test to see what should not happen.
constexpr milliseconds kSettle{50};

struct Pose {
  double x;
  double y;
  std::uint32_t sequence;
};

// Topics are machine-wide names in /dev/shm, so the pid keeps parallel test runs apart, and
// the counter keeps --gtest_repeat runs apart.
std::string unique_topic(const std::string& base) {
  static std::atomic<int> counter{0};
  return base + "_" + std::to_string(::getpid()) + "_" + std::to_string(counter++);
}

std::uint64_t topic_id(const std::string& topic) {
  return detail::fnv1a(topic.data(), topic.size());
}

// The next datagram on `socket`, or nullopt if none arrives within `timeout`.
std::optional<std::vector<std::uint8_t>> receive(const UdpSocket& socket,
                                                 milliseconds timeout = milliseconds{1000}) {
  pollfd entry{socket.fd(), POLLIN, 0};
  if (::poll(&entry, 1, static_cast<int>(timeout.count())) != 1) {
    return std::nullopt;
  }
  std::vector<std::uint8_t> datagram(detail::kMaxDatagramSize);
  const std::optional<std::size_t> size = socket.receive(datagram.data(), datagram.size());
  datagram.resize(size.value_or(0));
  return datagram;
}

void forget_what_was_heard(const UdpSocket& socket) {
  while (receive(socket, milliseconds{0})) {
  }
}

// The Pose a message datagram carries, after its header.
Pose pose_in(const std::vector<std::uint8_t>& datagram) {
  Pose pose{};
  std::memcpy(&pose, datagram.data() + detail::kHeaderWireSize, sizeof(pose));
  return pose;
}

// Publishes again and again, numbering the messages from `first`, until a datagram arrives
// on `network`, and returns it: the first messages go out before discovery has heard of a
// subscriber elsewhere. A publisher that never sends fails through the ctest TIMEOUT.
std::vector<std::uint8_t> publish_until_one_arrives(Publisher<Pose>& publisher,
                                                    const UdpSocket& network,
                                                    std::uint32_t first = 0) {
  for (std::uint32_t sequence = first;; ++sequence) {
    publisher.publish(Pose{1.5, -2.0, sequence});
    if (std::optional<std::vector<std::uint8_t>> datagram = receive(network, milliseconds{1})) {
      return std::move(*datagram);
    }
  }
}

// Every test runs its Nodes on a discovery port of its own, picked by the kernel for a
// socket the test keeps to hear their announcements, so that tests running side by side,
// and a real rtbus system on port 7400, stay apart.
class NodeNetworkTest : public ::testing::Test {
 protected:
  [[nodiscard]] NodeOptions options() const {
    NodeOptions options;
    options.discovery_port = discovery_.local_endpoint().port;
    return options;
  }

  // Announces a subscriber that is not a Node of this test, with a lease long enough to
  // outlast the test unless given. `shm_domain` other than ours makes it a subscriber
  // elsewhere.
  std::uint64_t announce_subscriber(
      const std::string& topic, std::uint64_t shm_domain,
      std::uint64_t fingerprint = detail::message_type<Pose>().fingerprint,
      std::uint32_t lease_ms = 60'000) {
    return announce(Role::kSubscriber, topic, shm_domain, fingerprint, lease_ms);
  }

  // Announces a publisher that is not a Node of this test, for good.
  void announce_publisher(const std::string& topic, std::uint64_t shm_domain) {
    static_cast<void>(announce(Role::kPublisher, topic, shm_domain,
                               detail::message_type<Pose>().fingerprint, 60'000));
  }

  void say_goodbye(const std::string& topic, std::uint64_t id) {
    Announcement announcement;
    announcement.kind = AnnouncementKind::kGoodbye;
    announcement.role = Role::kSubscriber;
    announcement.id = id;
    announcement.topic_id = topic_id(topic);
    send(announcement);
  }

  // The next publisher announcement heard for `topic`, or nullopt once nothing at all, for any
  // topic, has been heard for a second.
  std::optional<Announcement> next_announcement(const std::string& topic) {
    while (const std::optional<std::vector<std::uint8_t>> datagram = receive(discovery_)) {
      const std::optional<Announcement> announcement =
          detail::decode_announcement(datagram->data(), datagram->size());
      if (announcement && announcement->topic_id == topic_id(topic) &&
          announcement->role == Role::kPublisher) {
        return announcement;
      }
    }
    return std::nullopt;
  }

  const std::uint64_t here_ = detail::shm_domain();
  const std::uint64_t elsewhere_ = here_ + 1;

 private:
  std::uint64_t announce(Role role, const std::string& topic, std::uint64_t shm_domain,
                         std::uint64_t fingerprint, std::uint32_t lease_ms) {
    Announcement announcement;
    announcement.kind = AnnouncementKind::kAlive;
    announcement.role = role;
    announcement.id = random_();
    announcement.topic_id = topic_id(topic);
    announcement.type_fingerprint = fingerprint;
    announcement.shm_domain = shm_domain;
    announcement.lease_ms = lease_ms;
    send(announcement);
    return announcement.id;
  }

  void send(const Announcement& announcement) {
    std::array<std::uint8_t, detail::kAnnouncementWireSize> bytes{};
    detail::encode(announcement, bytes.data());
    ASSERT_TRUE(sender_.send_to(bytes.data(), bytes.size(),
                                {detail::kDiscoveryAddress, discovery_.local_endpoint().port}));
  }

  UdpSocket discovery_ = UdpSocket::join({detail::kDiscoveryAddress, 0}, loopback);
  UdpSocket sender_ = UdpSocket::multicast_sender(loopback);
  std::mt19937_64 random_{std::random_device{}()};
};

TEST_F(NodeNetworkTest, APublisherAnnouncesItselfOnItsNodesDiscoveryPort) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());

  const Publisher<Pose> publisher = node.advertise<Pose>(topic);

  const std::optional<Announcement> heard = next_announcement(topic);
  if (!heard) {
    FAIL() << "the publisher was not announced on the Node's discovery port";
  }
  EXPECT_EQ(heard->kind, AnnouncementKind::kAlive);
  EXPECT_EQ(heard->type_fingerprint, detail::message_type<Pose>().fingerprint);
  EXPECT_EQ(heard->shm_domain, here_);
}

TEST_F(NodeNetworkTest, ADestroyedPublisherSaysGoodbye) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::optional<Publisher<Pose>> publisher = node.advertise<Pose>(topic);
  const std::optional<Announcement> alive = next_announcement(topic);
  ASSERT_TRUE(alive);

  publisher.reset();

  std::optional<Announcement> heard;
  do {
    heard = next_announcement(topic);
  } while (heard && heard->kind == AnnouncementKind::kAlive);
  if (!heard) {
    FAIL() << "no goodbye was heard";
  }
  EXPECT_EQ(heard->id, alive->id);
}

// A moved-from Publisher owns nothing, so destroying it must not say goodbye for the one it
// was moved into.
TEST_F(NodeNetworkTest, DestroyingAMovedFromPublisherSaysNoGoodbye) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::optional<Publisher<Pose>> original = node.advertise<Pose>(topic);
  const Publisher<Pose> moved_to = std::move(*original);

  original.reset();

  const Clock::time_point start = Clock::now();
  int alive_heard = 0;
  while (Clock::now() - start < detail::kAnnouncementPeriod * 5 / 2) {
    const std::optional<Announcement> heard = next_announcement(topic);
    if (!heard) {
      FAIL() << "the publisher moved into fell silent";
    }
    EXPECT_EQ(heard->kind, AnnouncementKind::kAlive);
    ++alive_heard;
  }
  EXPECT_GE(alive_heard, 2);
}

// The shared-memory side is built first and refuses a topic that already has a live
// publisher, so the refused one never reaches the network: an Alive and a Goodbye for a
// publisher that never was would show subscribers elsewhere two publishers for a moment.
TEST_F(NodeNetworkTest, APublisherRefusedForATakenTopicAnnouncesNothing) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  const Publisher<Pose> first = node.advertise<Pose>(topic);
  const std::optional<Announcement> alive = next_announcement(topic);
  if (!alive) {
    FAIL() << "the first publisher was not announced";
  }
  const std::uint64_t first_id = alive->id;

  EXPECT_THROW(static_cast<void>(node.advertise<Pose>(topic)), std::runtime_error);

  const Clock::time_point start = Clock::now();
  while (Clock::now() - start < detail::kAnnouncementPeriod * 5 / 2) {
    const std::optional<Announcement> heard = next_announcement(topic);
    if (!heard) {
      FAIL() << "the first publisher fell silent";
    }
    EXPECT_EQ(heard->id, first_id);
  }
}

TEST_F(NodeNetworkTest, MessagesGoOverUdpWhileASubscriberElsewhereLives) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);

  static_cast<void>(announce_subscriber(topic, elsewhere_));

  const std::vector<std::uint8_t> datagram = publish_until_one_arrives(publisher, network);

  const std::optional<detail::DatagramHeader> header =
      detail::decode(datagram.data(), datagram.size());
  if (!header) {
    FAIL() << "what arrived is not a message datagram";
  }
  EXPECT_EQ(header->topic_id, topic_id(topic));
  EXPECT_EQ(header->type_fingerprint, detail::message_type<Pose>().fingerprint);
  EXPECT_EQ(header->message_size, sizeof(Pose));
  EXPECT_EQ(pose_in(datagram).x, 1.5);
  EXPECT_EQ(pose_in(datagram).y, -2.0);
}

// Subscribers here read shared memory, one of another type would throw the datagrams away,
// and a publisher elsewhere reads nothing. The messages published while only those three are
// known carry sequence 1 to 3; once a subscriber elsewhere is announced, behind them on the
// same socket so discovery hears it last, the first message that goes out must be a later
// one. It must also be the publisher's first datagram: a skipped message uses up no
// sequence number, or a subscriber joining late would count it as lost.
TEST_F(NodeNetworkTest, NothingGoesOverUdpForSubscribersHereOrOfAnotherTypeOrPublishers) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  static_cast<void>(announce_subscriber(topic, here_));
  announce_publisher(topic, elsewhere_);
  static_cast<void>(
      announce_subscriber(topic, elsewhere_, detail::message_type<int>().fingerprint));
  std::this_thread::sleep_for(kSettle);

  for (std::uint32_t sequence = 1; sequence <= 3; ++sequence) {
    publisher.publish(Pose{0, 0, sequence});
  }
  static_cast<void>(announce_subscriber(topic, elsewhere_));

  const std::vector<std::uint8_t> datagram = publish_until_one_arrives(publisher, network, 100);

  EXPECT_GE(pose_in(datagram).sequence, 100u);
  const std::optional<detail::DatagramHeader> header =
      detail::decode(datagram.data(), datagram.size());
  if (!header) {
    FAIL() << "what arrived is not a message datagram";
  }
  EXPECT_EQ(header->sequence, 0u);
}

// The subscriber announced itself once, long before: only the call watch() makes at once
// can have told the new publisher of it.
TEST_F(NodeNetworkTest, ASubscriberElsewhereKnownBeforeThePublisherGetsItsFirstMessage) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  static_cast<void>(announce_subscriber(topic, elsewhere_));
  std::this_thread::sleep_for(kSettle);
  Publisher<Pose> publisher = node.advertise<Pose>(topic);

  publisher.publish(Pose{0, 0, 1});

  const std::optional<std::vector<std::uint8_t>> datagram = receive(network);
  if (!datagram) {
    FAIL() << "the first message did not go out";
  }
  EXPECT_EQ(pose_in(*datagram).sequence, 1u);
}

TEST_F(NodeNetworkTest, UdpStopsWhenTheSubscriberElsewhereSaysGoodbye) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  const std::uint64_t subscriber = announce_subscriber(topic, elsewhere_);
  static_cast<void>(publish_until_one_arrives(publisher, network));

  say_goodbye(topic, subscriber);
  std::this_thread::sleep_for(kSettle);
  forget_what_was_heard(network);
  for (int i = 0; i < 3; ++i) {
    publisher.publish(Pose{});
  }

  EXPECT_FALSE(receive(network, kSettle));
}

// Whether to send comes from everyone alive on the topic, not from who just left. The
// goodbye goes out behind both Alives on the same socket, so discovery has heard both first.
TEST_F(NodeNetworkTest, UdpGoesOnWhileAnotherSubscriberElsewhereLives) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  const std::uint64_t leaving = announce_subscriber(topic, elsewhere_);
  static_cast<void>(announce_subscriber(topic, elsewhere_));
  static_cast<void>(publish_until_one_arrives(publisher, network));

  say_goodbye(topic, leaving);
  std::this_thread::sleep_for(kSettle);
  forget_what_was_heard(network);
  publisher.publish(Pose{});

  EXPECT_TRUE(receive(network, kSettle));
}

TEST_F(NodeNetworkTest, UdpStopsWhenTheSubscriberElsewhereFallsSilent) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  const auto lease = static_cast<std::uint32_t>(detail::kAnnouncementLease.count());
  static_cast<void>(
      announce_subscriber(topic, elsewhere_, detail::message_type<Pose>().fingerprint, lease));
  static_cast<void>(publish_until_one_arrives(publisher, network));

  // The lease, then a tick for discovery to notice it ran out.
  std::this_thread::sleep_for(detail::kAnnouncementLease + detail::kAnnouncementPeriod + kSettle);
  forget_what_was_heard(network);
  for (int i = 0; i < 3; ++i) {
    publisher.publish(Pose{});
  }

  EXPECT_FALSE(receive(network, kSettle));
}

// All of 127.0.0.0/8 is this host's, so a second address needs no second interface. The
// source address of what arrives tells which one the Node sent from; UdpSocket does not give
// it, hence recvfrom().
TEST_F(NodeNetworkTest, MessagesGoOutFromTheNodesInterfaceAddress) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  NodeOptions on_another_address = options();
  on_another_address.interface_address = "127.0.0.2";
  Node node("node", on_another_address);
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  static_cast<void>(announce_subscriber(topic, elsewhere_));
  static_cast<void>(publish_until_one_arrives(publisher, network));

  publisher.publish(Pose{});
  pollfd entry{network.fd(), POLLIN, 0};
  ASSERT_EQ(::poll(&entry, 1, /*timeout_ms=*/1000), 1);
  std::array<std::uint8_t, detail::kMaxDatagramSize> datagram{};
  sockaddr_in source{};
  socklen_t length = sizeof(source);
  ASSERT_GT(::recvfrom(network.fd(), datagram.data(), datagram.size(), 0,
                       reinterpret_cast<sockaddr*>(&source), &length),
            0);

  std::array<char, INET_ADDRSTRLEN> text{};
  ::inet_ntop(AF_INET, &source.sin_addr, text.data(), text.size());
  EXPECT_STREQ(text.data(), "127.0.0.2");
}

// The Publisher shares the Node's discovery, so it still sends, announces and says goodbye
// with the Node gone. Meant for asan as much as for the assertions.
TEST_F(NodeNetworkTest, APublisherOutlivesItsNode) {
  const std::string topic = unique_topic("pose");
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  std::optional<Node> node;
  node.emplace("node", options());
  std::optional<Publisher<Pose>> publisher = node->advertise<Pose>(topic);
  node.reset();

  static_cast<void>(announce_subscriber(topic, elsewhere_));
  static_cast<void>(publish_until_one_arrives(*publisher, network));
  publisher.reset();

  std::optional<Announcement> heard;
  do {
    heard = next_announcement(topic);
  } while (heard && heard->kind == AnnouncementKind::kAlive);
  EXPECT_TRUE(heard);
}

}  // namespace
}  // namespace rtbus
