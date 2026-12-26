#include <gtest/gtest.h>
#include <poll.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <exception>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/crc32.hpp"
#include "rtbus/detail/datagram_header.hpp"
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

  // Returns once `count` poses have arrived. A pose that never comes fails through the ctest
  // TIMEOUT.
  void wait_for(std::size_t count) {
    while (poses().size() < count) {
      std::this_thread::sleep_for(milliseconds{1});
    }
  }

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

// The messages of the errors a subscriber reported, in order. It waits without a timeout,
// like test_support::Collector: a hang fails through the ctest TIMEOUT.
class Errors {
 public:
  [[nodiscard]] SubscriberOptions options() {
    SubscriberOptions options;
    options.on_error = [this](const std::exception& error) {
      const std::lock_guard<std::mutex> lock(mutex_);
      messages_.emplace_back(error.what());
      arrived_.notify_all();
    };
    return options;
  }

  void wait_for_one() {
    std::unique_lock<std::mutex> lock(mutex_);
    arrived_.wait(lock, [this] { return !messages_.empty(); });
  }

  std::vector<std::string> messages() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return messages_;
  }

 private:
  std::mutex mutex_;
  std::condition_variable arrived_;
  std::vector<std::string> messages_;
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

  // Sends one pose in the name of `publisher`, with a sequence number and a checksum no real
  // publisher would pick.
  void send_by_hand(const UdpPublisher& publisher, const std::string& topic, std::uint64_t sequence,
                    const Pose& pose, std::uint32_t checksum) {
    detail::DatagramHeader header;
    header.topic_id = topic_id(topic);
    header.type_fingerprint = detail::message_type<Pose>().fingerprint;
    header.publisher_id = publisher.id();
    header.sequence = sequence;
    header.message_size = sizeof(Pose);
    header.fragment_count = 1;
    header.checksum = checksum;
    std::array<std::uint8_t, detail::kHeaderWireSize + sizeof(Pose)> datagram{};
    detail::encode(header, datagram.data());
    std::memcpy(datagram.data() + detail::kHeaderWireSize, &pose, sizeof(pose));
    ASSERT_TRUE(sender_.send_to(datagram.data(), datagram.size(), detail::topic_endpoint(topic)));
  }

  void send_by_hand(const UdpPublisher& publisher, const std::string& topic, std::uint64_t sequence,
                    const Pose& pose) {
    send_by_hand(publisher, topic, sequence, pose, detail::crc32(&pose, sizeof(pose)));
  }

  // Sends message 0 again and again until it is delivered: the first copies go out before the
  // subscriber has heard of the publisher. The copies after it are stale, not lost.
  void deliver_message_0(const UdpPublisher& publisher, const std::string& topic,
                         Received& received) {
    while (received.poses().empty()) {
      send_by_hand(publisher, topic, 0, Pose{0, 0, 0});
      std::this_thread::sleep_for(milliseconds{1});
    }
  }

  void say_goodbye(const UdpPublisher& publisher) {
    send(publisher.announcement(AnnouncementKind::kGoodbye, elsewhere_));
  }

  // The next subscriber announcement heard for `topic`, or nullopt once nothing at all, for any
  // topic, has been heard for a second.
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

// With a callback slower than the messages come, there is always one more waiting, and the
// thread must stop all the same. The sender ends by itself after three seconds, so a Subscriber
// that cannot close fails the test instead of hanging it.
TEST_F(SubscriberNetworkTest, ClosesWhileMessagesComeFasterThanItsCallbackHandlesThem) {
  using Clock = std::chrono::steady_clock;
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::atomic<int> calls{0};
  std::optional<Subscriber<Pose>> subscriber = node.subscribe<Pose>(topic, [&](const Pose&) {
    ++calls;
    std::this_thread::sleep_for(milliseconds{2});
  });
  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  std::atomic<bool> closed{false};
  std::thread sending([&] {
    const Clock::time_point start = Clock::now();
    while (!closed && Clock::now() - start < milliseconds{3000}) {
      const Pose pose{1, 0, 0};
      elsewhere.publish(&pose, sizeof(pose));
      std::this_thread::sleep_for(std::chrono::microseconds{200});
    }
  });
  while (calls < 10) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  const Clock::time_point start = Clock::now();
  subscriber.reset();
  const Clock::duration took = Clock::now() - start;
  closed = true;
  sending.join();

  EXPECT_LT(took, milliseconds{500});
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
// only the real one's poses, x = 4, may arrive. The publisher here says goodbye first, or
// the subscription would take nothing over UDP at all.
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
  say_goodbye(here);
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

// With no publisher elsewhere left, the subscription takes none, rather than keep to the one
// that said goodbye. Its poses go out only once discovery has heard the goodbye, and are
// handled before the second publisher is announced, so only that rule can keep them out.
TEST_F(SubscriberNetworkTest, TakesNothingOnceItsOnlyPublisherElsewhereSaysGoodbye) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher first = publisher_of(topic);
  announce(first, elsewhere_);
  publish_until_one_more_arrives(first, 1, received);

  say_goodbye(first);
  std::this_thread::sleep_for(kSettle);
  const std::size_t from_first = received.count_of(1);
  for (std::uint32_t sequence = 100; sequence < 103; ++sequence) {
    const Pose pose{1, 0, sequence};
    first.publish(&pose, sizeof(pose));
  }
  std::this_thread::sleep_for(kSettle);
  UdpPublisher second = publisher_of(topic);
  announce(second, elsewhere_);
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

// The same with a publisher here, whose type keeps it from being read through shared memory:
// it must not count as the publisher here either, or the subscription would take none.
TEST_F(SubscriberNetworkTest, PassesOverAPublisherHereOfAnotherType) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher of_ints(topic, detail::message_type<int>(), detail::topic_endpoint(topic), loopback);
  announce(of_ints, here_);
  std::this_thread::sleep_for(kSettle);

  UdpPublisher of_poses = publisher_of(topic);
  announce(of_poses, elsewhere_);
  publish_until_one_more_arrives(of_poses, 1, received);

  EXPECT_EQ(received.count_of(1), 1u);
}

// Two publishers on one topic is a mistake the user is told about. Meanwhile the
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

// Two publishers on one topic, one here and one elsewhere: the subscriber keeps to the one
// here, rather than hand the callback both streams, interleaved. The poses from elsewhere go
// out once discovery has heard of both, and are handled before the check.
TEST_F(SubscriberNetworkTest, TakesNothingFromElsewhereWhileAPublisherHereLives) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  Publisher<Pose> here = node.advertise<Pose>(topic);
  // After the publisher, so it is connected, and gets the very next message.
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  std::this_thread::sleep_for(kSettle);

  for (std::uint32_t sequence = 0; sequence < 3; ++sequence) {
    const Pose pose{2, 0, sequence};
    elsewhere.publish(&pose, sizeof(pose));
  }
  std::this_thread::sleep_for(kSettle);
  here.publish(Pose{1, 0, 0});
  while (received.count_of(1) == 0) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_EQ(received.count_of(2), 0u) << "a pose from elsewhere got in beside the one here";
}

// The other order: the subscriber already takes a publisher elsewhere when one appears here,
// and must let go of it.
TEST_F(SubscriberNetworkTest, LeavesItsPublisherElsewhereWhenOneAppearsHere) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  publish_until_one_more_arrives(elsewhere, 2, received);

  Publisher<Pose> here = node.advertise<Pose>(topic);
  while (here.subscriber_count() == 0) {
    std::this_thread::sleep_for(milliseconds{1});
  }
  std::this_thread::sleep_for(kSettle);
  const std::size_t from_elsewhere = received.count_of(2);
  for (std::uint32_t sequence = 100; sequence < 103; ++sequence) {
    const Pose pose{2, 0, sequence};
    elsewhere.publish(&pose, sizeof(pose));
  }
  std::this_thread::sleep_for(kSettle);
  here.publish(Pose{1, 0, 0});
  while (received.count_of(1) == 0) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_EQ(received.count_of(2), from_elsewhere) << "the publisher elsewhere still got in";
}

// One publisher writes shared memory, another sends over UDP, so both of the subscriber's
// threads deliver at once. A short pause inside the callback widens the window in which two
// calls would overlap without the lock. Once discovery hears of a publisher here, the
// subscription takes nothing over UDP; so the one here is on a Node of another discovery
// port, which plays the moment before discovery has heard of it, drawn out.
// Each side stops publishing once enough of its messages were delivered. The callback's lock is
// not fair: a side that never stopped could keep the other from its turn for as long as the
// test runs.
TEST_F(SubscriberNetworkTest, TheCallbackNeverRunsOnBothThreadsAtOnce) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  NodeOptions unheard_options = options();
  unheard_options.discovery_port = 0;
  Node unheard("unheard", unheard_options);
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
  Publisher<Pose> here = unheard.advertise<Pose>(topic);
  UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);

  std::thread udp_thread([&] {
    for (std::uint32_t sequence = 0; from_udp < 200; ++sequence) {
      const Pose pose{2, 0, sequence};
      elsewhere.publish(&pose, sizeof(pose));
      std::this_thread::sleep_for(std::chrono::microseconds{50});
    }
  });
  while (from_udp == 0) {
    std::this_thread::sleep_for(milliseconds{1});
  }
  for (std::uint32_t sequence = 0; from_shm < 200; ++sequence) {
    here.publish(Pose{1, 0, sequence});
    std::this_thread::sleep_for(std::chrono::microseconds{50});
  }
  udp_thread.join();

  EXPECT_FALSE(overlapped);
}

TEST_F(SubscriberNetworkTest, CountsTheMessagesLostOverUdp) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  const UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  deliver_message_0(elsewhere, topic, received);
  EXPECT_EQ(subscriber.lost(), 0u);

  send_by_hand(elsewhere, topic, 3, Pose{3, 0, 3});  // 1 and 2 never come
  received.wait_for(2);

  EXPECT_EQ(subscriber.lost(), 2u);
  EXPECT_EQ(subscriber.corrupted(), 0u);
  EXPECT_EQ(subscriber.dropped(), 0u);
}

TEST_F(SubscriberNetworkTest, CountsAMessageDamagedOnTheWayAndDoesNotDeliverIt) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  const UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  deliver_message_0(elsewhere, topic, received);

  const Pose sent{1, 0, 1};
  const Pose damaged{100, 0, 1};
  send_by_hand(elsewhere, topic, 1, damaged, detail::crc32(&sent, sizeof(sent)));
  send_by_hand(elsewhere, topic, 2, Pose{2, 0, 2});
  received.wait_for(2);

  EXPECT_EQ(received.count_of(100), 0u);
  EXPECT_EQ(subscriber.corrupted(), 1u);
  EXPECT_EQ(subscriber.lost(), 1u) << "a damaged message is a lost one too";
}

// The counts are read here while the subscriber's UDP thread raises them: tsan reports a data
// race if they are not atomic.
TEST_F(SubscriberNetworkTest, TheCountsCanBeReadWhileMessagesArrive) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, received.callback());
  const UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  deliver_message_0(elsewhere, topic, received);

  std::uint64_t sequence = 1;
  while (subscriber.lost() < 50 || subscriber.corrupted() < 50) {
    const Pose pose{1, 0, 0};
    send_by_hand(elsewhere, topic, sequence, pose, /*checksum=*/0);
    send_by_hand(elsewhere, topic, sequence + 1, pose);
    sequence += 2;
  }
}

// Behind the callback's lock, asking for the counts inside the callback would hang.
TEST_F(SubscriberNetworkTest, TheCallbackCanAskHowManyMessagesAreMissingBeforeItsOwn) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Received received;
  std::atomic<const Subscriber<Pose>*> asked{nullptr};
  std::atomic<std::uint64_t> lost_inside{0};
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [&](const Pose& pose) {
    lost_inside = asked.load()->lost();
    received.callback()(pose);
  });
  asked = &subscriber;
  const UdpPublisher elsewhere = publisher_of(topic);
  announce(elsewhere, elsewhere_);
  deliver_message_0(elsewhere, topic, received);

  send_by_hand(elsewhere, topic, 3, Pose{3, 0, 3});
  received.wait_for(2);

  EXPECT_EQ(lost_inside, 2u);
}

TEST_F(SubscriberNetworkTest, AMessageOverwrittenInSharedMemoryIsDroppedNotLost) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  SubscriberOptions one_place;
  one_place.queue_capacity = 1;
  std::atomic<bool> release{false};
  std::atomic<std::uint32_t> last{0};
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(
      topic,
      [&](const Pose& pose) {
        while (!release) {
          std::this_thread::sleep_for(milliseconds{1});
        }
        last = pose.sequence;
      },
      one_place);

  for (std::uint32_t sequence = 1; sequence <= 5; ++sequence) {
    publisher.publish(Pose{1, 0, sequence});
  }
  release = true;
  while (last != 5) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_GT(subscriber.dropped(), 0u);
  EXPECT_EQ(subscriber.lost(), 0u);
}

TEST_F(SubscriberNetworkTest, ReportsAPublisherElsewhereOfAnotherType) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Errors errors;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, [](const Pose&) {}, errors.options());
  const UdpPublisher of_ints(topic, detail::message_type<int>(), detail::topic_endpoint(topic),
                             loopback);

  announce(of_ints, elsewhere_);

  errors.wait_for_one();
  EXPECT_EQ(errors.messages(),
            std::vector<std::string>{"a publisher elsewhere carries a different message type"});
}

// Both renew after both are known, as two live publishers do every period, and go on
// renewing: told of once, not at every renewal.
TEST_F(SubscriberNetworkTest, ReportsTwoLivePublishersOnce) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Errors errors;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, [](const Pose&) {}, errors.options());
  const UdpPublisher first = publisher_of(topic);
  const UdpPublisher second = publisher_of(topic);
  announce(first, elsewhere_);
  announce(second, elsewhere_ + 1);

  for (int period = 0; period < 3; ++period) {
    std::this_thread::sleep_for(kSettle);
    announce(first, elsewhere_);
    announce(second, elsewhere_ + 1);
  }
  errors.wait_for_one();
  std::this_thread::sleep_for(kSettle);

  EXPECT_EQ(errors.messages(),
            std::vector<std::string>{"the topic has more than one live publisher"});
}

// The first falls silent, as a crashed publisher does, and its successor renews beside it.
// The test's leases outlast the test, so the first stays alive throughout, as a crashed one
// does until its lease runs out.
TEST_F(SubscriberNetworkTest, DoesNotReportAPublisherThatFellSilentBesideItsSuccessor) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  Errors errors;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, [](const Pose&) {}, errors.options());
  const UdpPublisher crashed = publisher_of(topic);
  const UdpPublisher successor = publisher_of(topic);
  announce(crashed, elsewhere_);
  std::this_thread::sleep_for(kSettle);

  for (int period = 0; period < 5; ++period) {
    announce(successor, elsewhere_);
    std::this_thread::sleep_for(kSettle);
  }

  EXPECT_TRUE(errors.messages().empty());
}

// The message callback is held up on the shared-memory thread while the network thread
// finds a problem: on_error must wait for it to return.
TEST_F(SubscriberNetworkTest, OnErrorNeverRunsWhileTheCallbackDoes) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::atomic<bool> callback_running{false};
  std::atomic<bool> overlapped{false};
  std::atomic<bool> reported{false};
  SubscriberOptions subscriber_options;
  subscriber_options.on_error = [&](const std::exception&) {
    overlapped = callback_running.load();
    reported = true;
  };
  Publisher<Pose> here = node.advertise<Pose>(topic);
  // After the publisher, so it is connected, and gets the very next message.
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(
      topic,
      [&](const Pose&) {
        callback_running = true;
        std::this_thread::sleep_for(milliseconds{200});
        callback_running = false;
      },
      subscriber_options);
  here.publish(Pose{1, 0, 0});
  while (!callback_running) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  const UdpPublisher of_ints(topic, detail::message_type<int>(), detail::topic_endpoint(topic),
                             loopback);
  announce(of_ints, elsewhere_);
  while (!reported) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_FALSE(overlapped);
}

// The message callback is held on the shared-memory thread while a problem is found. The
// report must wait for it on the subscription's own thread, not on the discovery thread:
// the Node would stop announcing, and leases elsewhere would run out. Ten announcements span
// more periods than were sent before the problem. The callback is let go before checking, so
// a failure does not hang the Subscriber's destructor.
TEST_F(SubscriberNetworkTest, DiscoveryGoesOnAnnouncingWhileAReportWaitsForTheCallback) {
  const std::string topic = unique_topic("pose");
  Node node("node", options());
  std::atomic<bool> held{false};
  std::atomic<bool> released{false};
  SubscriberOptions subscriber_options;
  subscriber_options.on_error = [](const std::exception&) {};
  Publisher<Pose> here = node.advertise<Pose>(topic);
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(
      topic,
      [&](const Pose&) {
        held = true;
        while (!released) {
          std::this_thread::sleep_for(milliseconds{1});
        }
      },
      subscriber_options);
  here.publish(Pose{1, 0, 0});
  while (!held) {
    std::this_thread::sleep_for(milliseconds{1});
  }

  const UdpPublisher of_ints(topic, detail::message_type<int>(), detail::topic_endpoint(topic),
                             loopback);
  announce(of_ints, elsewhere_);
  std::this_thread::sleep_for(kSettle);
  bool kept_announcing = true;
  for (int announcement = 0; announcement < 10 && kept_announcing; ++announcement) {
    kept_announcing = next_subscriber_announcement(topic).has_value();
  }
  released = true;

  EXPECT_TRUE(kept_announcing) << "the Node stopped announcing while the callback was held";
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
