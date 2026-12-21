#include <gtest/gtest.h>
#include <poll.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/shm_domain.hpp"
#include "rtbus/detail/topic_endpoint.hpp"
#include "rtbus/detail/udp_publisher.hpp"
#include "rtbus/detail/udp_socket.hpp"
#include "rtbus/node.hpp"

namespace rtbus {
namespace {

using detail::Announcement;
using detail::AnnouncementKind;
using detail::Role;
using detail::UdpPublisher;
using detail::UdpSocket;
using std::chrono::milliseconds;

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

// The poses a subscriber's callback was given, in order.
class Received {
 public:
  [[nodiscard]] auto callback() {
    return [this](const Pose& pose) {
      const std::lock_guard<std::mutex> lock(mutex_);
      poses_.push_back(pose);
    };
  }

  std::vector<Pose> poses() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return poses_;
  }

  // How many of them carry `x`.
  std::size_t count_of(double x) {
    const std::lock_guard<std::mutex> lock(mutex_);
    std::size_t count = 0;
    for (const Pose& pose : poses_) {
      count += pose.x == x ? 1 : 0;
    }
    return count;
  }

 private:
  std::mutex mutex_;
  std::vector<Pose> poses_;
};

// Publishes poses carrying `x` from `publisher` again and again, until `received` holds one
// more of them than before: the first datagrams go out before the subscriber has heard of
// the publisher. A subscriber that never takes them fails through the ctest TIMEOUT.
void publish_until_one_more_arrives(UdpPublisher& publisher, double x, Received& received) {
  const std::size_t before = received.count_of(x);
  for (std::uint32_t sequence = 0; received.count_of(x) == before; ++sequence) {
    const Pose pose{x, 0, sequence};
    publisher.publish(&pose, sizeof(pose));
    std::this_thread::sleep_for(milliseconds{1});
  }
}

// Every test runs its Nodes on a discovery port of its own, picked by the kernel for a
// socket the test keeps to hear their announcements. Publishers elsewhere are played by a
// bare UdpPublisher, announced by hand with another shm domain.
class SubscriberNetworkTest : public ::testing::Test {
 protected:
  [[nodiscard]] NodeOptions options() const {
    NodeOptions options;
    options.discovery_port = discovery_.local_endpoint().port;
    return options;
  }

  [[nodiscard]] static UdpPublisher publisher_of(const std::string& topic) {
    return {topic, detail::message_type<Pose>(), detail::topic_endpoint(topic), loopback};
  }

  // Tells the test's Nodes that `publisher` is alive, as a publisher or as a subscriber,
  // with a lease that outlasts the test.
  void announce(const UdpPublisher& publisher, std::uint64_t shm_domain,
                Role role = Role::kPublisher) {
    Announcement announcement = publisher.announcement(AnnouncementKind::kAlive, shm_domain);
    announcement.role = role;
    announcement.lease_ms = 60'000;
    send(announcement);
  }

  void say_goodbye(const UdpPublisher& publisher) {
    send(publisher.announcement(AnnouncementKind::kGoodbye, elsewhere_));
  }

  // The next subscriber announcement heard for `topic`, or nullopt if none comes within a
  // second.
  std::optional<Announcement> next_subscriber_announcement(const std::string& topic) {
    pollfd entry{discovery_.fd(), POLLIN, 0};
    while (::poll(&entry, 1, /*timeout_ms=*/1000) == 1) {
      std::array<std::uint8_t, detail::kAnnouncementWireSize> datagram{};
      const std::optional<std::size_t> size = discovery_.receive(datagram.data(), datagram.size());
      const std::optional<Announcement> announcement =
          detail::decode_announcement(datagram.data(), size.value_or(0));
      if (announcement && announcement->topic_id == topic_id(topic) &&
          announcement->role == Role::kSubscriber) {
        return announcement;
      }
    }
    return std::nullopt;
  }

  const std::uint64_t here_ = detail::shm_domain();
  const std::uint64_t elsewhere_ = here_ + 1;

 private:
  void send(const Announcement& announcement) {
    std::array<std::uint8_t, detail::kAnnouncementWireSize> bytes{};
    detail::encode(announcement, bytes.data());
    ASSERT_TRUE(sender_.send_to(bytes.data(), bytes.size(),
                                {detail::kDiscoveryAddress, discovery_.local_endpoint().port}));
  }

  UdpSocket discovery_ = UdpSocket::join({detail::kDiscoveryAddress, 0}, loopback);
  UdpSocket sender_ = UdpSocket::multicast_sender(loopback);
};

TEST_F(SubscriberNetworkTest, ASubscriberAnnouncesItselfOnItsNodesDiscoveryPort) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());

  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [](const Pose&) {});

  const std::optional<Announcement> heard = next_subscriber_announcement(topic);
  if (!heard) {
    FAIL() << "the subscriber was not announced on the Node's discovery port";
  }
  EXPECT_EQ(heard->kind, AnnouncementKind::kAlive);
  EXPECT_EQ(heard->type_fingerprint, detail::message_type<Pose>().fingerprint);
  EXPECT_EQ(heard->shm_domain, here_);
}

TEST_F(SubscriberNetworkTest, ADestroyedSubscriberSaysGoodbye) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::optional<Subscriber<Pose>> subscriber = node.subscribe<Pose>(topic, [](const Pose&) {});
  const std::optional<Announcement> alive = next_subscriber_announcement(topic);
  ASSERT_TRUE(alive);

  subscriber.reset();

  std::optional<Announcement> heard;
  do {
    heard = next_subscriber_announcement(topic);
  } while (heard && heard->kind == AnnouncementKind::kAlive);
  if (!heard) {
    FAIL() << "no goodbye was heard";
  }
  EXPECT_EQ(heard->id, alive->id);
}

TEST_F(SubscriberNetworkTest, ASubscriberReceivesMessagesFromAPublisherElsewhere) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher elsewhere = publisher_of(topic);

  announce(elsewhere, elsewhere_);
  publish_until_one_more_arrives(elsewhere, 1.5, received);

  const std::vector<Pose> poses = received.poses();
  EXPECT_EQ(poses.back().x, 1.5);
  EXPECT_EQ(poses.back().y, 0);
}

// The stranger was never announced, the publisher here is read through shared memory, and a
// subscriber elsewhere publishes nothing to take. All three send before the real publisher
// elsewhere is even announced, so the subscription takes them or not whatever the timing:
// only the real one's poses, x = 4, may arrive.
TEST_F(SubscriberNetworkTest, TakesNothingFromAStrangerAPublisherHereOrASubscriber) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher stranger = publisher_of(topic);
  UdpPublisher here = publisher_of(topic);
  UdpPublisher subscriber_elsewhere = publisher_of(topic);
  announce(here, here_);
  announce(subscriber_elsewhere, elsewhere_, Role::kSubscriber);
  std::this_thread::sleep_for(kSettle);

  for (std::uint32_t sequence = 0; sequence < 3; ++sequence) {
    const std::array<Pose, 3> poses{{{1, 0, sequence}, {2, 0, sequence}, {3, 0, sequence}}};
    stranger.publish(&poses[0], sizeof(Pose));
    here.publish(&poses[1], sizeof(Pose));
    subscriber_elsewhere.publish(&poses[2], sizeof(Pose));
  }
  UdpPublisher real = publisher_of(topic);
  announce(real, elsewhere_);
  publish_until_one_more_arrives(real, 4, received);

  for (const Pose& pose : received.poses()) {
    EXPECT_EQ(pose.x, 4) << "a pose of a publisher it should not take arrived";
  }
}

TEST_F(SubscriberNetworkTest, MovesToTheNextPublisherElsewhereAfterAGoodbye) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher first = publisher_of(topic);
  announce(first, elsewhere_);
  publish_until_one_more_arrives(first, 1, received);

  say_goodbye(first);
  UdpPublisher second = publisher_of(topic);
  announce(second, elsewhere_);
  publish_until_one_more_arrives(second, 2, received);
  const std::size_t from_first = received.count_of(1);
  for (std::uint32_t sequence = 100; sequence < 103; ++sequence) {
    const Pose pose{1, 0, sequence};
    first.publish(&pose, sizeof(pose));
  }
  publish_until_one_more_arrives(second, 2, received);

  EXPECT_EQ(received.count_of(1), from_first) << "the publisher that said goodbye still got in";
}

// A publisher of another message type, announced first, must not become the one the
// subscription keeps to: its datagrams would all be thrown away, and the right publisher's
// never let in.
TEST_F(SubscriberNetworkTest, PassesOverAPublisherElsewhereOfAnotherType) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher of_ints(topic, detail::message_type<int>(), detail::topic_endpoint(topic), loopback);
  announce(of_ints, elsewhere_);
  std::this_thread::sleep_for(kSettle);

  UdpPublisher of_poses = publisher_of(topic);
  announce(of_poses, elsewhere_);
  publish_until_one_more_arrives(of_poses, 1, received);

  EXPECT_EQ(received.count_of(1), 1u);
}

// Two publishers on one topic is a mistake the user is told about (part 6). Meanwhile the
// subscription keeps to the one it has, rather than take both, which would interleave two
// streams, or jump between them.
TEST_F(SubscriberNetworkTest, KeepsToItsPublisherWhenASecondOneAppears) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher first = publisher_of(topic);
  announce(first, elsewhere_);
  publish_until_one_more_arrives(first, 1, received);

  UdpPublisher second = publisher_of(topic);
  announce(second, elsewhere_);
  std::this_thread::sleep_for(kSettle);
  for (std::uint32_t sequence = 0; sequence < 3; ++sequence) {
    const Pose pose{2, 0, sequence};
    second.publish(&pose, sizeof(pose));
  }
  publish_until_one_more_arrives(first, 1, received);

  EXPECT_EQ(received.count_of(2), 0u);
}

// One publisher writes shared memory, another sends over UDP, so both of the subscriber's
// threads deliver at once. A short pause inside the callback widens the window in which two
// calls would overlap without the lock.
TEST_F(SubscriberNetworkTest, TheCallbackNeverRunsOnBothThreadsAtOnce) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::atomic<int> inside{0};
  std::atomic<bool> overlapped{false};
  std::atomic<int> from_shm{0};
  std::atomic<int> from_udp{0};
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [&](const Pose& pose) {
    if (inside.fetch_add(1) != 0) {
      overlapped = true;
    }
    std::this_thread::sleep_for(std::chrono::microseconds{100});
    ++(pose.x == 1 ? from_shm : from_udp);
    inside.fetch_sub(1);
  });
  Publisher<Pose> here = node.advertise<Pose>(topic);
  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);

  std::atomic<bool> stop{false};
  std::thread udp_thread([&] {
    for (std::uint32_t sequence = 0; !stop; ++sequence) {
      const Pose pose{2, 0, sequence};
      elsewhere.publish(&pose, sizeof(pose));
      std::this_thread::sleep_for(std::chrono::microseconds{50});
    }
  });
  for (std::uint32_t sequence = 0; from_shm < 200 || from_udp < 200; ++sequence) {
    here.publish(Pose{1, 0, sequence});
    std::this_thread::sleep_for(std::chrono::microseconds{50});
  }
  stop = true;
  udp_thread.join();

  EXPECT_FALSE(overlapped);
}

// The Subscriber shares the Node's discovery, so it still receives and says goodbye with the
// Node gone. Meant for asan as much as for the assertions.
TEST_F(SubscriberNetworkTest, ASubscriberOutlivesItsNode) {
  const std::string topic = unique_topic("pose");
  Received received;
  std::optional<Node> node;
  node.emplace("node", options());
  std::optional<Subscriber<Pose>> subscriber = node->subscribe<Pose>(topic, received.callback());
  node.reset();

  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  publish_until_one_more_arrives(elsewhere, 1, received);
  subscriber.reset();

  std::optional<Announcement> heard;
  do {
    heard = next_subscriber_announcement(topic);
  } while (heard && heard->kind == AnnouncementKind::kAlive);
  EXPECT_TRUE(heard);
}

}  // namespace
}  // namespace rtbus
