#include "rtbus/detail/participant_table.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <vector>

#include "rtbus/detail/announcement.hpp"

namespace rtbus::detail {
namespace {

using Clock = ParticipantTable::Clock;

// A moment `ms` milliseconds after a fixed start: the table only compares times, so the
// tests pick them instead of reading the clock, and never sleep.
Clock::time_point at(int ms) { return Clock::time_point{} + std::chrono::milliseconds{ms}; }

Announcement alive(std::uint64_t publisher_id) {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.publisher_id = publisher_id;
  announcement.shm_domain = 0xAB;
  announcement.lease_ms = 300;
  return announcement;
}

Announcement goodbye(std::uint64_t publisher_id) {
  Announcement announcement = alive(publisher_id);
  announcement.kind = AnnouncementKind::kGoodbye;
  return announcement;
}

// expire() returns ids in the map's order, which is no order at all.
std::vector<std::uint64_t> sorted(std::vector<std::uint64_t> ids) {
  std::sort(ids.begin(), ids.end());
  return ids;
}

TEST(ParticipantTableTest, FindsAPublisherThatAnnouncedItself) {
  ParticipantTable table;

  table.on_announcement(alive(7), at(0));

  const std::optional<Announcement> found = table.find(7);
  if (!found) {
    FAIL() << "a publisher that just announced itself must be found";
  }
  EXPECT_EQ(found->publisher_id, 7u);
  EXPECT_EQ(found->shm_domain, 0xABu);
}

TEST(ParticipantTableTest, DoesNotFindAPublisherItNeverHeardFrom) {
  ParticipantTable table;
  table.on_announcement(alive(7), at(0));

  EXPECT_FALSE(table.find(8));
}

TEST(ParticipantTableTest, KeepsAPublisherUntilItsLeaseRunsOut) {
  ParticipantTable table;
  table.on_announcement(alive(7), at(0));

  EXPECT_TRUE(table.expire(at(299)).empty());
  EXPECT_TRUE(table.find(7));

  EXPECT_EQ(table.expire(at(300)), std::vector<std::uint64_t>{7});
  EXPECT_FALSE(table.find(7));
}

// The lease counts from the last announcement: 200 + 300, not 0 + 3 * 300.
TEST(ParticipantTableTest, ANewAnnouncementRenewsTheLease) {
  ParticipantTable table;
  table.on_announcement(alive(7), at(0));
  table.on_announcement(alive(7), at(100));
  table.on_announcement(alive(7), at(200));

  EXPECT_TRUE(table.expire(at(499)).empty());
  EXPECT_EQ(table.expire(at(500)), std::vector<std::uint64_t>{7});
}

TEST(ParticipantTableTest, AGoodbyeForgetsAPublisherAtOnce) {
  ParticipantTable table;
  table.on_announcement(alive(7), at(0));

  table.on_announcement(goodbye(7), at(10));

  EXPECT_FALSE(table.find(7));
  // Already gone, so its lease running out later does not report it a second time.
  EXPECT_TRUE(table.expire(at(1000)).empty());
}

// Erasing while walking the map: a loop that stepped past the entry after each one it
// erased would leave some of these behind.
TEST(ParticipantTableTest, ExpiresEveryPublisherThatWentQuietAtTheSameTime) {
  ParticipantTable table;
  for (std::uint64_t id = 1; id <= 8; ++id) {
    table.on_announcement(alive(id), at(0));
  }

  EXPECT_EQ(sorted(table.expire(at(300))), (std::vector<std::uint64_t>{1, 2, 3, 4, 5, 6, 7, 8}));
  for (std::uint64_t id = 1; id <= 8; ++id) {
    EXPECT_FALSE(table.find(id)) << "publisher " << id;
  }
}

TEST(ParticipantTableTest, ExpiresOnlyThePublishersThatWentQuiet) {
  ParticipantTable table;
  for (std::uint64_t id = 1; id <= 8; ++id) {
    table.on_announcement(alive(id), at(0));
  }
  for (const std::uint64_t id : {2, 4, 5, 7}) {
    table.on_announcement(alive(id), at(200));
  }

  EXPECT_EQ(sorted(table.expire(at(300))), (std::vector<std::uint64_t>{1, 3, 6, 8}));
  for (const std::uint64_t id : {2, 4, 5, 7}) {
    EXPECT_TRUE(table.find(id)) << "publisher " << id;
  }
}

}  // namespace
}  // namespace rtbus::detail
