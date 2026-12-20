#include "rtbus/detail/discovery.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "collector.hpp"

namespace rtbus::detail {
namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

const std::string loopback = "127.0.0.1";
// Port 0: each test gets a free port of its own, so tests running side by side, or a real
// rtbus process on port 7400, are not heard.
const Endpoint fresh_group{"239.255.0.1", 0};

Announcement alive(std::uint64_t publisher_id) {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.publisher_id = publisher_id;
  announcement.topic_id = 1;
  announcement.type_fingerprint = 2;
  announcement.shm_domain = 3;
  announcement.lease_ms = static_cast<std::uint32_t>(kAnnouncementLease.count());
  return announcement;
}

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

// The publishers `socket` hears announced alive over two and a half periods: every
// publisher still announced is heard at least twice.
std::set<std::uint64_t> announced_alive(const UdpSocket& socket) {
  std::set<std::uint64_t> heard;
  const Clock::time_point start = Clock::now();
  while (since(start) < kAnnouncementPeriod * 5 / 2) {
    const std::optional<Announcement> announcement = receive_announcement(socket);
    if (announcement && announcement->kind == AnnouncementKind::kAlive) {
      heard.insert(announcement->publisher_id);
    }
  }
  return heard;
}

// Half a period in, the thread's first tick is behind and its next one half a period away,
// so an announcement heard within a quarter period was sent by announce() itself.
TEST(DiscoveryTest, AnnouncesAPublisherAtOnce) {
  Discovery discovery(fresh_group, loopback, [](std::uint64_t) {});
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
  EXPECT_EQ(heard->publisher_id, 7u);
  EXPECT_LT(took, kAnnouncementPeriod / 4);
}

// Not sooner than the period: a loop that forgot to move its next tick on would send
// without pause. Four, not three: the thread's first tick may come just after announce(),
// and send the same announcement again at once.
TEST(DiscoveryTest, AnnouncesAgainEveryPeriod) {
  Discovery discovery(fresh_group, loopback, [](std::uint64_t) {});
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

// Far sooner than a lease: the goodbye, not the silence after it, tells the other side.
TEST(DiscoveryTest, AWithdrawnPublisherDepartsAtOnce) {
  test_support::Collector<std::uint64_t> departed;
  Discovery subscriber_side(fresh_group, loopback, [&](std::uint64_t id) { departed.add(id); });
  Discovery publisher_side(subscriber_side.group(), loopback, [](std::uint64_t) {});
  publisher_side.announce(alive(7));

  const Clock::time_point withdrawn = Clock::now();
  publisher_side.withdraw(7);

  EXPECT_EQ(departed.wait_until_count(1), std::vector<std::uint64_t>{7});
  EXPECT_LT(since(withdrawn), kAnnouncementLease / 2);
}

TEST(DiscoveryTest, WithdrawingOnePublisherLeavesTheOthersAnnounced) {
  test_support::Collector<std::uint64_t> departed;
  Discovery subscriber_side(fresh_group, loopback, [&](std::uint64_t id) { departed.add(id); });
  Discovery publisher_side(subscriber_side.group(), loopback, [](std::uint64_t) {});
  const UdpSocket listener = UdpSocket::join(subscriber_side.group(), loopback);
  for (const std::uint64_t id : {7, 8, 9}) {
    publisher_side.announce(alive(id));
  }

  publisher_side.withdraw(8);

  EXPECT_EQ(departed.wait_until_count(1), std::vector<std::uint64_t>{8});
  forget_what_was_heard(listener);
  EXPECT_EQ(announced_alive(listener), (std::set<std::uint64_t>{7, 9}));
}

// Meant for tsan: user threads change the list while the discovery thread sends it, and a
// missing lock is reported there even in a run where nothing happens to break. Each thread
// keeps its last few publishers announced, so the list is never empty when a tick reads it.
TEST(DiscoveryTest, PublishersComeAndGoFromManyThreadsWhileItAnnounces) {
  constexpr std::uint64_t kThreads = 4;
  constexpr std::uint64_t kKeptPerThread = 3;
  Discovery discovery(fresh_group, loopback, [](std::uint64_t) {});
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
// so every lease that runs out in one tick is reported, not only the first.
TEST(DiscoveryTest, PublishersThatFallSilentDepartWhenTheirLeasesRunOut) {
  test_support::Collector<std::uint64_t> departed;
  Discovery subscriber_side(fresh_group, loopback, [&](std::uint64_t id) { departed.add(id); });
  const UdpSocket crashed = UdpSocket::multicast_sender(loopback);

  const Clock::time_point last_heard = Clock::now();
  for (const std::uint64_t id : {7, 8, 9}) {
    std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
    encode(alive(id), bytes.data());
    ASSERT_TRUE(crashed.send_to(bytes.data(), bytes.size(), subscriber_side.group()));
  }

  std::vector<std::uint64_t> ids = departed.wait_until_count(3);
  EXPECT_GE(since(last_heard), kAnnouncementLease);
  std::sort(ids.begin(), ids.end());
  EXPECT_EQ(ids, (std::vector<std::uint64_t>{7, 8, 9}));
}

TEST(DiscoveryTest, ClosingSaysGoodbyeForEveryPublisherWithoutWaitingForATick) {
  test_support::Collector<std::uint64_t> departed;
  Discovery subscriber_side(fresh_group, loopback, [&](std::uint64_t id) { departed.add(id); });
  // In an optional, so the test chooses the moment it is destroyed: reset().
  std::optional<Discovery> publisher_side;
  publisher_side.emplace(subscriber_side.group(), loopback, [](std::uint64_t) {});
  publisher_side->announce(alive(7));
  publisher_side->announce(alive(8));

  const Clock::time_point closing = Clock::now();
  publisher_side.reset();
  const milliseconds closing_took = since(closing);

  std::vector<std::uint64_t> ids = departed.wait_until_count(2);
  const milliseconds departing_took = since(closing);
  std::sort(ids.begin(), ids.end());
  EXPECT_EQ(ids, (std::vector<std::uint64_t>{7, 8}));
  // Woken by the stop signal, not by the next tick.
  EXPECT_LT(closing_took, kAnnouncementPeriod / 2);
  // Told by the goodbyes, not by the leases running out.
  EXPECT_LT(departing_took, kAnnouncementLease / 2);
}

}  // namespace
}  // namespace rtbus::detail
