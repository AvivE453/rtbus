#include <gtest/gtest.h>
#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "collector.hpp"
#include "doomed_child.hpp"
#include "private_shm.hpp"
#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/topic_endpoint.hpp"
#include "rtbus/detail/udp_socket.hpp"
#include "rtbus/node.hpp"

// rtbus end to end, as it is deployed: a process here and one in a forked child, each with
// a real Node. A child with a /dev/shm of its own is in another shm domain, as a container on
// this host is, so the two can reach each other over the network only.
namespace rtbus {
namespace {

using detail::UdpSocket;
using std::chrono::milliseconds;
using test_support::DoomedChild;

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
// the counter keeps --gtest_repeat runs apart. Name them before forking: the child has
// another pid.
std::string unique_topic(const std::string& base) {
  static std::atomic<int> counter{0};
  return base + "_" + std::to_string(::getpid()) + "_" + std::to_string(counter++);
}

// The next datagram on `socket`, or nullopt if none arrives within `timeout`.
std::optional<std::vector<std::uint8_t>> receive(const UdpSocket& socket, milliseconds timeout) {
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

// The poses a subscriber's callback was given, in order.
class Received {
 public:
  [[nodiscard]] auto callback() {
    return [this](const Pose& pose) {
      const std::lock_guard<std::mutex> lock(mutex_);
      poses_.push_back(pose);
    };
  }

  // The sequence numbers of the poses that carry `x`, in the order they arrived.
  std::vector<std::uint32_t> sequences_of(double x) {
    const std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::uint32_t> sequences;
    for (const Pose& pose : poses_) {
      if (pose.x == x) {
        sequences.push_back(pose.sequence);
      }
    }
    return sequences;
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

// Publishes poses carrying `x`, numbered from 0, one a millisecond, until `child` reports.
// Returns how many went out, or 0 if the child exited instead of reporting.
std::uint32_t publish_until_reported(Publisher<Pose>& publisher, double x,
                                     const DoomedChild& child) {
  std::atomic<bool> reported{false};
  std::atomic<std::uint32_t> published{0};
  std::thread publishing([&] {
    while (!reported) {
      publisher.publish(Pose{x, 0, published});
      ++published;
      std::this_thread::sleep_for(milliseconds{1});
    }
  });
  const bool child_reported = child.wait_for_report();
  reported = true;
  publishing.join();
  return child_reported ? published.load() : 0;
}

enum class ShmView : std::uint8_t { kOurs, kItsOwn };

// Every test runs its Nodes on a discovery port of its own, picked by the kernel for a
// socket the test keeps, so that tests running side by side, and a real rtbus system on
// port 7400, stay apart.
class TwoProcessesTest : public ::testing::Test {
 protected:
  [[nodiscard]] NodeOptions options() const {
    NodeOptions options;
    options.discovery_port = discovery_.local_endpoint().port;
    return options;
  }

  // Forks a child that makes a Node of its own and hands it to `body`, which ends waiting to
  // be killed. Fork before this process makes a Node: a child gets only the forking thread,
  // and a lock another thread held would stay locked in it for good.
  [[nodiscard]] DoomedChild fork_child(ShmView view,
                                       const std::function<void(Node&, DoomedChild&)>& body) const {
    const NodeOptions child_options = options();
    // The child never frees what it holds: it ends killed, or in _exit, so that it never
    // returns into the rest of the test.
    // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
    return DoomedChild([view, child_options, body](DoomedChild& self) {
      if (view == ShmView::kItsOwn && !test_support::take_a_private_shm()) {
        return;
      }
      Node node("child", child_options);
      body(node, self);
    });
  }

 private:
  UdpSocket discovery_ = UdpSocket::join({detail::kDiscoveryAddress, 0}, loopback);
};

class TwoDomainsTest : public TwoProcessesTest {
 protected:
  void SetUp() override {
    if (!test_support::a_child_can_take_a_private_shm()) {
      GTEST_SKIP() << "a child cannot have a /dev/shm of its own: unprivileged user namespaces "
                      "are off, or this is a ThreadSanitizer build";
    }
  }
};

// The child shares our /dev/shm, so it reads the publisher's shared memory, and nothing must
// go over the network. It renews for two periods past its first message, so the publisher has
// surely heard of it by the end, whatever the timing.
TEST_F(TwoProcessesTest, NothingGoesOverUdpToASubscriberInAnotherProcessOfThisDomain) {
  const std::string topic = unique_topic("pose");
  DoomedChild child = fork_child(ShmView::kOurs, [topic](Node& node, DoomedChild& self) {
    std::atomic<bool> told{false};
    const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [&](const Pose&) {
      if (!told.exchange(true)) {
        self.report();
      }
    });
    test_support::wait_to_be_killed();
  });
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("here", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);

  ASSERT_GT(publish_until_reported(publisher, 1, child), 0u) << "the child got nothing";
  const auto until = std::chrono::steady_clock::now() + 2 * detail::kAnnouncementPeriod;
  for (std::uint32_t sequence = 0; std::chrono::steady_clock::now() < until; ++sequence) {
    publisher.publish(Pose{2, 0, sequence});
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_FALSE(receive(network, kSettle)) << "a message went over UDP to a subscriber here";
}

TEST_F(TwoDomainsTest, MessagesReachASubscriberFromAPublisherElsewhere) {
  const std::string topic = unique_topic("pose");
  DoomedChild elsewhere = fork_child(ShmView::kItsOwn, [topic](Node& node, DoomedChild& self) {
    Publisher<Pose> publisher = node.advertise<Pose>(topic);
    self.report();
    for (std::uint32_t sequence = 0;; ++sequence) {
      publisher.publish(Pose{1.5, -2.0, sequence});
      std::this_thread::sleep_for(milliseconds{1});
    }
  });
  ASSERT_TRUE(elsewhere.wait_for_report());
  Node node("here", options());
  test_support::Collector<Pose> received;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, [&](const Pose& pose) { received.add(pose); });

  const std::vector<Pose> poses = received.wait_until_count(3);

  for (std::size_t i = 0; i < poses.size(); ++i) {
    EXPECT_EQ(poses[i].x, 1.5);
    EXPECT_EQ(poses[i].y, -2.0);
    if (i > 0) {
      EXPECT_GT(poses[i].sequence, poses[i - 1].sequence);
    }
  }
}

// The publisher sends over UDP for the subscriber elsewhere. The one here shares its host,
// and must go on taking each message once, through shared memory only.
TEST_F(TwoDomainsTest, ASubscriberHereGetsEachMessageOnceWhileOneElsewhereGetsThemOverUdp) {
  const std::string topic = unique_topic("pose");
  DoomedChild elsewhere = fork_child(ShmView::kItsOwn, [topic](Node& node, DoomedChild& self) {
    std::atomic<bool> told{false};
    const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [&](const Pose&) {
      if (!told.exchange(true)) {
        self.report();
      }
    });
    test_support::wait_to_be_killed();
  });
  Node node("here", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  Received here;
  // After the publisher, so it is connected, and gets the very next message.
  const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, here.callback());

  const std::uint32_t published = publish_until_reported(publisher, 1, elsewhere);
  ASSERT_GT(published, 0u) << "the subscriber elsewhere got nothing";
  while (here.sequences_of(1).size() < published) {
    std::this_thread::sleep_for(milliseconds{1});
  }
  std::this_thread::sleep_for(kSettle);

  std::vector<std::uint32_t> sequences = here.sequences_of(1);
  std::sort(sequences.begin(), sequences.end());
  EXPECT_EQ(std::adjacent_find(sequences.begin(), sequences.end()), sequences.end())
      << "a message reached the subscriber here twice";
}

// A crash sends no goodbye: the publisher must stop once the subscriber's lease runs out.
TEST_F(TwoDomainsTest, UdpStopsOnceTheSubscriberElsewhereIsKilled) {
  const std::string topic = unique_topic("pose");
  DoomedChild elsewhere = fork_child(ShmView::kItsOwn, [topic](Node& node, DoomedChild& self) {
    std::atomic<bool> told{false};
    const Subscriber<Pose> subscriber = node.subscribe<Pose>(topic, [&](const Pose&) {
      if (!told.exchange(true)) {
        self.report();
      }
    });
    test_support::wait_to_be_killed();
  });
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("here", options());
  Publisher<Pose> publisher = node.advertise<Pose>(topic);
  ASSERT_GT(publish_until_reported(publisher, 1, elsewhere), 0u)
      << "the subscriber elsewhere got nothing";

  elsewhere.kill();
  // The lease runs out within one lease of the last renewal, and is noticed within a period.
  std::this_thread::sleep_for(2 * detail::kAnnouncementLease);
  forget_what_was_heard(network);
  for (std::uint32_t sequence = 0; sequence < 5; ++sequence) {
    publisher.publish(Pose{2, 0, sequence});
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_FALSE(receive(network, kSettle)) << "UDP went on after the subscriber was killed";
}

TEST_F(TwoDomainsTest, ReportsAPublisherElsewhereOfAnotherType) {
  const std::string topic = unique_topic("pose");
  DoomedChild elsewhere = fork_child(ShmView::kItsOwn, [topic](Node& node, DoomedChild& self) {
    const Publisher<int> publisher = node.advertise<int>(topic);
    self.report();
    test_support::wait_to_be_killed();
  });
  ASSERT_TRUE(elsewhere.wait_for_report());
  Node node("here", options());
  Errors errors;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, [](const Pose&) {}, errors.options());

  errors.wait_for_one();
  // Through renewals: told of once, not at every one.
  std::this_thread::sleep_for(2 * detail::kAnnouncementPeriod);

  EXPECT_EQ(errors.messages(),
            std::vector<std::string>{"a publisher elsewhere carries a different message type"});
}

// A publisher here and one elsewhere on the same topic, as two hosts that each start one
// would have. The subscriber is told, and keeps to the one here, though the one elsewhere is
// sending to it. The subscriber comes a moment after the publisher here, so that discovery
// has heard of it by then, as it would have in a running system.
TEST_F(TwoDomainsTest, ReportsTwoPublishersAndKeepsToTheOneHere) {
  const std::string topic = unique_topic("pose");
  DoomedChild elsewhere = fork_child(ShmView::kItsOwn, [topic](Node& node, DoomedChild& self) {
    Publisher<Pose> publisher = node.advertise<Pose>(topic);
    self.report();
    for (std::uint32_t sequence = 0;; ++sequence) {
      publisher.publish(Pose{2, 0, sequence});
      std::this_thread::sleep_for(milliseconds{1});
    }
  });
  ASSERT_TRUE(elsewhere.wait_for_report());
  const UdpSocket network = UdpSocket::join(detail::topic_endpoint(topic), loopback);
  Node node("here", options());
  Publisher<Pose> here = node.advertise<Pose>(topic);
  std::this_thread::sleep_for(kSettle);
  Received received;
  Errors errors;
  const Subscriber<Pose> subscriber =
      node.subscribe<Pose>(topic, received.callback(), errors.options());

  errors.wait_for_one();
  while (true) {
    const std::optional<std::vector<std::uint8_t>> datagram = receive(network, milliseconds{1000});
    if (!datagram) {
      FAIL() << "the publisher elsewhere sent nothing to the subscriber here";
    }
    if (pose_in(*datagram).x == 2) {
      break;
    }
  }
  for (std::uint32_t sequence = 0; received.sequences_of(1).empty(); ++sequence) {
    here.publish(Pose{1, 0, sequence});
    std::this_thread::sleep_for(milliseconds{1});
  }

  EXPECT_EQ(errors.messages(),
            std::vector<std::string>{"the topic has more than one live publisher"});
  EXPECT_TRUE(received.sequences_of(2).empty()) << "a pose from elsewhere got in";
}

}  // namespace
}  // namespace rtbus
