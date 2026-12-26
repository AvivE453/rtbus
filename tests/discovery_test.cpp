#include "rtbus/detail/discovery.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace rtbus::detail {
namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

const std::string loopback = "127.0.0.1";
// Port 0: each test gets a free port of its own, so tests running side by side, or a real
// rtbus process on port 7400, are not heard.
const Endpoint fresh_group{"239.255.0.1", 0};
constexpr std::uint64_t kTopic = 1;

Announcement alive(std::uint64_t id, Role role = Role::kPublisher, std::uint64_t topic = kTopic) {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.role = role;
  announcement.id = id;
  announcement.topic_id = topic;
  announcement.type_fingerprint = 2;
  announcement.shm_domain = 3;
  announcement.lease_ms = static_cast<std::uint32_t>(kAnnouncementLease.count());
  return announcement;
}

// What a watcher has been told about its topic, kept so a test can wait for it. It waits
// without a timeout, for the reason test_support::Collector gives.
class WatchedTopic {
 public:
  Discovery::TopicCallback callback() {
    return [this](const std::vector<Announcement>& alive, const Announcement* heard) {
      std::set<std::uint64_t> ids;
      for (const Announcement& announcement : alive) {
        ids.insert(announcement.id);
      }
      const std::lock_guard<std::mutex> lock(mutex_);
      heard_.push_back(heard != nullptr ? std::optional<std::uint64_t>(heard->id) : std::nullopt);
      ever_.insert(ids.begin(), ids.end());
      latest_ = std::move(ids);
      ++calls_;
      changed_.notify_all();
    };
  }

  // Waits until the watcher was last told that exactly `ids` are alive.
  void wait_until_alive(const std::set<std::uint64_t>& ids) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return latest_ == ids; });
  }

  std::set<std::uint64_t> alive() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return latest_;
  }

  // Every id the watcher was ever told of.
  std::set<std::uint64_t> ever() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return ever_;
  }

  int calls() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return calls_;
  }

  // For every call so far, the id of the announcement that brought it, or nullopt.
  std::vector<std::optional<std::uint64_t>> heard() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return heard_;
  }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<std::optional<std::uint64_t>> heard_;
  std::set<std::uint64_t> latest_;
  std::set<std::uint64_t> ever_;
  int calls_ = 0;
};

// The next announcement on `socket`, or nullopt if none arrives within a second.
std::optional<Announcement> receive_announcement(const UdpSocket& socket) {
  pollfd entry{socket.fd(), POLLIN, 0};
  if (::poll(&entry, 1, /*timeout_ms=*/1000) != 1) {
    return std::nullopt;
  }
  std::array<std::uint8_t, kAnnouncementWireSize> datagram{};
  const std::optional<std::size_t> size = socket.receive(datagram.data(), datagram.size());
  return decode_announcement(datagram.data(), size.value_or(0));
}

milliseconds since(Clock::time_point start) {
  return std::chrono::duration_cast<milliseconds>(Clock::now() - start);
}

// Throws away what `socket` has heard so far, once whatever was already sent has had time
// to arrive: what it hears next was sent after this call.
void forget_what_was_heard(const UdpSocket& socket) {
  std::this_thread::sleep_for(milliseconds{20});
  std::array<std::uint8_t, kAnnouncementWireSize> datagram{};
  while (socket.receive(datagram.data(), datagram.size())) {
  }
}

// The participants `socket` hears announced alive over two and a half periods: every
// participant still announced is heard at least twice.
std::set<std::uint64_t> announced_alive(const UdpSocket& socket) {
  std::set<std::uint64_t> heard;
  const Clock::time_point start = Clock::now();
  while (since(start) < kAnnouncementPeriod * 5 / 2) {
    const std::optional<Announcement> announcement = receive_announcement(socket);
    if (announcement && announcement->kind == AnnouncementKind::kAlive) {
      heard.insert(announcement->id);
    }
  }
  return heard;
}

// Half a period in, the thread's first tick is behind and its next one half a period away,
// so an announcement heard within a quarter period was sent by announce() itself.
TEST(DiscoveryTest, AnnouncesAPublisherAtOnce) {
  Discovery discovery(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(discovery.group(), loopback);
  std::this_thread::sleep_for(kAnnouncementPeriod / 2);

  const Clock::time_point announced = Clock::now();
  discovery.announce(alive(7));

  const std::optional<Announcement> heard = receive_announcement(listener);
  const milliseconds took = since(announced);
  if (!heard) {
    FAIL() << "nothing was announced";
  }
  EXPECT_EQ(heard->kind, AnnouncementKind::kAlive);
  EXPECT_EQ(heard->id, 7u);
  EXPECT_LT(took, kAnnouncementPeriod / 4);
}

// Not sooner than the period: a loop that forgot to move its next tick on would send
// without pause. Four, not three: the thread's first tick and, up to kAnswerGap later, the
// answer to its own announcement heard back as a newcomer may both send it again.
TEST(DiscoveryTest, AnnouncesAgainEveryPeriod) {
  Discovery discovery(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(discovery.group(), loopback);
  discovery.announce(alive(7));
  if (!receive_announcement(listener)) {
    FAIL() << "nothing was announced";
  }
  const Clock::time_point first = Clock::now();

  int more = 0;
  while (more < 3 && receive_announcement(listener)) {
    ++more;
  }

  EXPECT_EQ(more, 3);
  EXPECT_GE(since(first), kAnnouncementPeriod);
}

TEST(DiscoveryTest, AWatcherLearnsOfAnotherNodesPublishersAndSubscribers) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);

  publisher_side.announce(alive(7, Role::kPublisher));
  publisher_side.announce(alive(8, Role::kSubscriber));

  watched.wait_until_alive({7, 8});
  subscriber_side.unwatch(watch);
}

// The Node's own participants come back to it over multicast loopback, and a subscriber
// must hear of a publisher in its own process as it would of one elsewhere.
TEST(DiscoveryTest, AWatcherLearnsOfItsOwnNodesParticipants) {
  WatchedTopic watched;
  Discovery discovery(fresh_group, loopback);
  const std::uint64_t watch = discovery.watch(kTopic, watched.callback());

  discovery.announce(alive(7));

  watched.wait_until_alive({7});
  discovery.unwatch(watch);
}

TEST(DiscoveryTest, AWatcherIsToldOnlyOfItsOwnTopic) {
  WatchedTopic on_1;
  WatchedTopic on_2;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch_1 = subscriber_side.watch(1, on_1.callback());
  const std::uint64_t watch_2 = subscriber_side.watch(2, on_2.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);

  publisher_side.announce(alive(7, Role::kPublisher, 1));
  publisher_side.announce(alive(8, Role::kPublisher, 2));

  on_1.wait_until_alive({7});
  on_2.wait_until_alive({8});
  // Both were heard by now, and a renewal or two since: had topic 2 leaked into topic 1's
  // calls, it would show.
  std::this_thread::sleep_for(kAnnouncementPeriod * 3 / 2);
  EXPECT_EQ(on_1.ever(), std::set<std::uint64_t>{7});
  EXPECT_EQ(on_2.ever(), std::set<std::uint64_t>{8});
  subscriber_side.unwatch(watch_1);
  subscriber_side.unwatch(watch_2);
}

// A Node may well have both a publisher and a subscriber on one topic, or two subscribers.
TEST(DiscoveryTest, EveryWatcherOfATopicIsTold) {
  WatchedTopic first;
  WatchedTopic second;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t first_watch = subscriber_side.watch(kTopic, first.callback());
  const std::uint64_t second_watch = subscriber_side.watch(kTopic, second.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);

  publisher_side.announce(alive(7));

  first.wait_until_alive({7});
  second.wait_until_alive({7});
  subscriber_side.unwatch(first_watch);
  subscriber_side.unwatch(second_watch);
}

// Announcements of one publisher on kTopic, one every 200 us. It ends by itself after three
// seconds, so a Discovery that cannot close during a flood fails its test instead of hanging it.
class Flood {
 public:
  explicit Flood(const Endpoint& group)
      : sending_([this, group] {
          const UdpSocket sender = UdpSocket::multicast_sender(loopback);
          std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
          encode(alive(1000), bytes.data());
          const Clock::time_point start = Clock::now();
          while (!stop_ && since(start) < milliseconds{3000}) {
            static_cast<void>(sender.send_to(bytes.data(), bytes.size(), group));
            std::this_thread::sleep_for(std::chrono::microseconds{200});
          }
        }) {}
  ~Flood() {
    stop_ = true;
    sending_.join();
  }
  Flood(const Flood&) = delete;
  Flood& operator=(const Flood&) = delete;

 private:
  std::atomic<bool> stop_{false};
  std::thread sending_;
};

// A watcher that makes its Node handle announcements more slowly than a Flood sends them, so
// the socket is never empty. It stands in for a slow machine or a very large network.
Discovery::TopicCallback slow_watcher(std::atomic<int>& handled) {
  return [&handled](const std::vector<Announcement>& /*alive*/, const Announcement* heard) {
    if (heard != nullptr) {
      ++handled;
      std::this_thread::sleep_for(milliseconds{2});
    }
  };
}

void wait_until_behind(const std::atomic<int>& handled) {
  while (handled < 10) {
    std::this_thread::sleep_for(milliseconds{1});
  }
}

// Otherwise a Node that cannot keep up falls silent, and everyone takes its publishers and
// subscribers for dead.
TEST(DiscoveryTest, GoesOnAnnouncingWhileAnnouncementsComeFasterThanItHandlesThem) {
  std::atomic<int> handled{0};
  Discovery discovery(fresh_group, loopback);
  static_cast<void>(discovery.watch(kTopic, slow_watcher(handled)));
  discovery.announce(alive(7, Role::kPublisher, 2));
  const Flood flood(discovery.group());
  wait_until_behind(handled);
  const UdpSocket listener = UdpSocket::join(discovery.group(), loopback);

  int announced = 0;
  const Clock::time_point start = Clock::now();
  while (announced < 3 && since(start) < kAnnouncementPeriod * 10) {
    const std::optional<Announcement> heard = receive_announcement(listener);
    if (heard && heard->id == 7) {
      ++announced;
    }
  }

  EXPECT_EQ(announced, 3);
}

TEST(DiscoveryTest, ClosesWhileAnnouncementsComeFasterThanItHandlesThem) {
  std::atomic<int> handled{0};
  // In an optional, so the test chooses the moment it is destroyed: reset().
  std::optional<Discovery> discovery;
  discovery.emplace(fresh_group, loopback);
  static_cast<void>(discovery->watch(kTopic, slow_watcher(handled)));
  const Flood flood(discovery->group());
  wait_until_behind(handled);

  const Clock::time_point closing = Clock::now();
  discovery.reset();

  // At the next tick at the latest; the rest is room for a loaded machine.
  EXPECT_LT(since(closing), kAnnouncementPeriod * 5);
}

// A subscriber created after its publisher was discovered must not wait for the next
// announcement to learn of it.
TEST(DiscoveryTest, WatchTellsAtOnceWhoIsAlreadyKnown) {
  WatchedTopic first;
  WatchedTopic late;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t first_watch = subscriber_side.watch(kTopic, first.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);
  publisher_side.announce(alive(7));
  first.wait_until_alive({7});

  const std::uint64_t late_watch = subscriber_side.watch(kTopic, late.callback());

  EXPECT_EQ(late.calls(), 1);
  EXPECT_EQ(late.alive(), std::set<std::uint64_t>{7});
  subscriber_side.unwatch(first_watch);
  subscriber_side.unwatch(late_watch);
}

TEST(DiscoveryTest, WatchOnATopicNobodyIsOnTellsAtOnceThatNobodyIs) {
  WatchedTopic watched;
  Discovery discovery(fresh_group, loopback);

  const std::uint64_t watch = discovery.watch(kTopic, watched.callback());

  EXPECT_EQ(watched.calls(), 1);
  EXPECT_TRUE(watched.alive().empty());
  discovery.unwatch(watch);
}

// A renewal is a call too, though nothing changed: a subscriber tells a live publisher from a
// crashed one by it.
TEST(DiscoveryTest, AWatcherIsCalledOnEveryRenewal) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);
  publisher_side.announce(alive(7));
  watched.wait_until_alive({7});
  const int calls_before = watched.calls();

  std::this_thread::sleep_for(kAnnouncementPeriod * 5 / 2);

  EXPECT_GE(watched.calls() - calls_before, 2);
  EXPECT_EQ(watched.alive(), std::set<std::uint64_t>{7});
  subscriber_side.unwatch(watch);
}

// Far sooner than a lease: the goodbye, not the silence after it, tells the other side.
TEST(DiscoveryTest, AWithdrawnPublisherDepartsAtOnce) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);
  publisher_side.announce(alive(7));
  watched.wait_until_alive({7});

  const Clock::time_point withdrawn = Clock::now();
  publisher_side.withdraw(7);

  watched.wait_until_alive({});
  EXPECT_LT(since(withdrawn), kAnnouncementLease / 2);
  subscriber_side.unwatch(watch);
}

TEST(DiscoveryTest, WithdrawingOnePublisherLeavesTheOthersAnnounced) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);
  const UdpSocket listener = UdpSocket::join(subscriber_side.group(), loopback);
  for (const std::uint64_t id : {7, 8, 9}) {
    publisher_side.announce(alive(id));
  }
  watched.wait_until_alive({7, 8, 9});

  publisher_side.withdraw(8);

  watched.wait_until_alive({7, 9});
  forget_what_was_heard(listener);
  EXPECT_EQ(announced_alive(listener), (std::set<std::uint64_t>{7, 9}));
  subscriber_side.unwatch(watch);
}

// Meant for tsan: user threads change the list while the discovery thread sends it, and a
// missing lock is reported there even in a run where nothing happens to break. Each thread
// keeps its last few publishers announced, so the list is never empty when a tick reads it.
TEST(DiscoveryTest, PublishersComeAndGoFromManyThreadsWhileItAnnounces) {
  constexpr std::uint64_t kThreads = 4;
  constexpr std::uint64_t kKeptPerThread = 3;
  Discovery discovery(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(discovery.group(), loopback);
  std::vector<std::uint64_t> announced_per_thread(kThreads);

  std::vector<std::thread> users;
  for (std::uint64_t t = 0; t < kThreads; ++t) {
    users.emplace_back([&, t] {
      const std::uint64_t first_id = (t + 1) * 1'000'000;
      const Clock::time_point start = Clock::now();
      std::uint64_t count = 0;
      for (; since(start) < kAnnouncementPeriod * 3; ++count) {
        discovery.announce(alive(first_id + count));
        if (count >= kKeptPerThread) {
          discovery.withdraw(first_id + count - kKeptPerThread);
        }
      }
      announced_per_thread[t] = count;
    });
  }
  for (std::thread& user : users) {
    user.join();
  }

  std::set<std::uint64_t> still_announced;
  for (std::uint64_t t = 0; t < kThreads; ++t) {
    const std::uint64_t first_id = (t + 1) * 1'000'000;
    for (std::uint64_t i = announced_per_thread[t] - kKeptPerThread; i < announced_per_thread[t];
         ++i) {
      still_announced.insert(first_id + i);
    }
  }
  forget_what_was_heard(listener);
  EXPECT_EQ(announced_alive(listener), still_announced);
}

// A crashed publisher says no goodbye: one announcement, then silence. Three crash at once,
// so every lease that runs out in one tick is noticed, not only the first.
TEST(DiscoveryTest, PublishersThatFallSilentDepartWhenTheirLeasesRunOut) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  const UdpSocket crashed = UdpSocket::multicast_sender(loopback);

  const Clock::time_point last_heard = Clock::now();
  for (const std::uint64_t id : {7, 8, 9}) {
    std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
    encode(alive(id), bytes.data());
    ASSERT_TRUE(crashed.send_to(bytes.data(), bytes.size(), subscriber_side.group()));
  }
  watched.wait_until_alive({7, 8, 9});

  watched.wait_until_alive({});
  EXPECT_GE(since(last_heard), kAnnouncementLease);
  subscriber_side.unwatch(watch);
}

// What lets a watcher tell a renewal from a lease running out. One announcement, then silence,
// makes exactly three calls: watch() itself, the announcement, and the lease running out.
TEST(DiscoveryTest, AWatcherIsToldWhichAnnouncementBroughtEachCall) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  const UdpSocket crashed = UdpSocket::multicast_sender(loopback);
  std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
  encode(alive(7), bytes.data());
  ASSERT_TRUE(crashed.send_to(bytes.data(), bytes.size(), subscriber_side.group()));
  watched.wait_until_alive({7});

  watched.wait_until_alive({});

  EXPECT_EQ(watched.heard(),
            (std::vector<std::optional<std::uint64_t>>{std::nullopt, 7, std::nullopt}));
  subscriber_side.unwatch(watch);
}

TEST(DiscoveryTest, ClosingSaysGoodbyeForEveryParticipantWithoutWaitingForATick) {
  WatchedTopic watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(kTopic, watched.callback());
  // In an optional, so the test chooses the moment it is destroyed: reset().
  std::optional<Discovery> other_side;
  other_side.emplace(subscriber_side.group(), loopback);
  other_side->announce(alive(7, Role::kPublisher));
  other_side->announce(alive(8, Role::kSubscriber));
  watched.wait_until_alive({7, 8});

  const Clock::time_point closing = Clock::now();
  other_side.reset();
  const milliseconds closing_took = since(closing);

  watched.wait_until_alive({});
  const milliseconds departing_took = since(closing);
  // Woken by the stop signal, not by the next tick.
  EXPECT_LT(closing_took, kAnnouncementPeriod / 2);
  // Told by the goodbyes, not by the leases running out.
  EXPECT_LT(departing_took, kAnnouncementLease / 2);
  subscriber_side.unwatch(watch);
}

TEST(DiscoveryTest, AnUnwatchedCallbackIsNotCalledAgain) {
  WatchedTopic unwatched;
  WatchedTopic still_watched;
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t unwatched_id = subscriber_side.watch(kTopic, unwatched.callback());
  const std::uint64_t still_watched_id = subscriber_side.watch(kTopic, still_watched.callback());
  Discovery publisher_side(subscriber_side.group(), loopback);

  subscriber_side.unwatch(unwatched_id);
  publisher_side.announce(alive(7));

  // The other watcher heard of 7, so the unwatched one would have too.
  still_watched.wait_until_alive({7});
  EXPECT_EQ(unwatched.calls(), 1);
  EXPECT_TRUE(unwatched.ever().empty());
  subscriber_side.unwatch(still_watched_id);
}

// What lets a Publisher unwatch in its destructor and then free what its callback uses.
TEST(DiscoveryTest, UnwatchWaitsForACallbackThatIsRunning) {
  std::atomic<bool> running{false};
  Discovery subscriber_side(fresh_group, loopback);
  const std::uint64_t watch = subscriber_side.watch(
      kTopic, [&](const std::vector<Announcement>& alive, const Announcement* /*heard*/) {
        if (alive.empty()) {
          return;  // the call inside watch(), on this thread
        }
        running = true;
        std::this_thread::sleep_for(milliseconds{50});
        running = false;
      });
  Discovery publisher_side(subscriber_side.group(), loopback);
  publisher_side.announce(alive(7));
  while (!running) {
    std::this_thread::yield();
  }

  subscriber_side.unwatch(watch);

  EXPECT_FALSE(running);
}

// A newcomer hears of this Node's participants at once, not at its next tick. The second
// announcement of 7 is the first tick, or an answer just after it, so once it is heard the
// next tick is most of a period away.
TEST(DiscoveryTest, ANewcomerIsAnsweredAtOnce) {
  Discovery old_side(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(old_side.group(), loopback);
  old_side.announce(alive(7));
  if (!receive_announcement(listener) || !receive_announcement(listener)) {
    FAIL() << "7 was not announced twice";
  }
  forget_what_was_heard(listener);
  Discovery newcomer(old_side.group(), loopback);

  const Clock::time_point arrived = Clock::now();
  newcomer.announce(alive(8));

  std::optional<Announcement> heard;
  do {
    heard = receive_announcement(listener);
  } while (heard && heard->id != 7);
  const milliseconds took = since(arrived);
  if (!heard) {
    FAIL() << "7 was not announced again";
  }
  EXPECT_LT(took, kAnnouncementPeriod / 4);
}

// Twenty newcomers, a millisecond apart. The limit comes from the time it really took, so a slow
// machine cannot fail the test.
TEST(DiscoveryTest, ManyNewcomersTogetherShareAFewAnswers) {
  Discovery old_side(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(old_side.group(), loopback);
  old_side.announce(alive(7));
  forget_what_was_heard(listener);

  constexpr int kNewcomers = 20;
  const UdpSocket newcomers = UdpSocket::multicast_sender(loopback);
  const Clock::time_point start = Clock::now();
  for (std::uint64_t id = 100; id < 100 + kNewcomers; ++id) {
    std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
    encode(alive(id), bytes.data());
    ASSERT_TRUE(newcomers.send_to(bytes.data(), bytes.size(), old_side.group()));
    std::this_thread::sleep_for(milliseconds{1});
  }
  int answers = 0;
  std::array<std::uint8_t, kAnnouncementWireSize> datagram{};
  while (const std::optional<std::size_t> size =
             listener.receive(datagram.data(), datagram.size())) {
    const std::optional<Announcement> heard = decode_announcement(datagram.data(), *size);
    if (heard && heard->id == 7) {
      ++answers;
    }
  }

  const auto ticks = since(start) / kAnnouncementPeriod + 1;
  EXPECT_GE(answers, 1);
  EXPECT_LE(answers, since(start) / kAnswerGap + 1 + ticks);
}

// Right after an answer, a newcomer has to wait for the next one, but not for the next tick.
// Waits for the second announcement first, as in ANewcomerIsAnsweredAtOnce.
TEST(DiscoveryTest, ANewcomerRightAfterAnAnswerIsAnsweredToo) {
  Discovery old_side(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(old_side.group(), loopback);
  old_side.announce(alive(7));
  if (!receive_announcement(listener) || !receive_announcement(listener)) {
    FAIL() << "7 was not announced twice";
  }
  forget_what_was_heard(listener);

  const UdpSocket newcomers = UdpSocket::multicast_sender(loopback);
  const Clock::time_point start = Clock::now();
  for (const std::uint64_t id : {8, 9}) {
    std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
    encode(alive(id), bytes.data());
    ASSERT_TRUE(newcomers.send_to(bytes.data(), bytes.size(), old_side.group()));
    std::optional<Announcement> heard;
    do {
      heard = receive_announcement(listener);
    } while (heard && heard->id != 7);
    if (!heard) {
      FAIL() << id << " was not answered";
    }
  }

  EXPECT_LT(since(start), kAnnouncementPeriod / 2);
}

// While a newcomer waits out the gap after the last answer, participants already known go on
// renewing, and hearing them must not make the Node forget that it owes an answer. Waits for
// the second announcement first, as in ANewcomerIsAnsweredAtOnce.
TEST(DiscoveryTest, ANewcomerWaitingForItsAnswerIsNotForgottenWhenOthersRenew) {
  Discovery old_side(fresh_group, loopback);
  const UdpSocket listener = UdpSocket::join(old_side.group(), loopback);
  old_side.announce(alive(7));
  if (!receive_announcement(listener) || !receive_announcement(listener)) {
    FAIL() << "7 was not announced twice";
  }
  forget_what_was_heard(listener);
  const UdpSocket others = UdpSocket::multicast_sender(loopback);
  const auto send_alive = [&](std::uint64_t id) {
    std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
    encode(alive(id), bytes.data());
    ASSERT_TRUE(others.send_to(bytes.data(), bytes.size(), old_side.group()));
  };
  const auto hears_7 = [&] {
    std::optional<Announcement> heard;
    do {
      heard = receive_announcement(listener);
    } while (heard && heard->id != 7);
    return heard.has_value();
  };

  const Clock::time_point start = Clock::now();
  send_alive(8);
  ASSERT_TRUE(hears_7()) << "8 was not answered";
  send_alive(9);
  for (int renewal = 0; renewal < 5; ++renewal) {
    std::this_thread::sleep_for(milliseconds{1});
    send_alive(8);
  }
  ASSERT_TRUE(hears_7()) << "9 was not answered";

  EXPECT_LT(since(start), kAnnouncementPeriod / 2);
}

}  // namespace
}  // namespace rtbus::detail
