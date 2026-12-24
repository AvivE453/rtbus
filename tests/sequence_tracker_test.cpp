#include "rtbus/detail/sequence_tracker.hpp"

#include <gtest/gtest.h>

#include <cstdint>

namespace rtbus::detail {
namespace {

using Verdict = SequenceTracker::Verdict;

constexpr std::uint64_t kPublisherA = 0xA;
constexpr std::uint64_t kPublisherB = 0xB;

TEST(SequenceTrackerTest, DeliversMessagesInOrderAndCountsNothingLost) {
  SequenceTracker tracker;

  EXPECT_EQ(tracker.on_message(kPublisherA, 0), Verdict::kDeliver);
  EXPECT_EQ(tracker.on_message(kPublisherA, 1), Verdict::kDeliver);
  EXPECT_EQ(tracker.on_message(kPublisherA, 2), Verdict::kDeliver);

  EXPECT_EQ(tracker.lost(), 0u);
  EXPECT_EQ(tracker.stale(), 0u);
}

TEST(SequenceTrackerTest, CountsEveryMessageSkippedOverAsLost) {
  SequenceTracker tracker;
  tracker.on_message(kPublisherA, 0);
  tracker.on_message(kPublisherA, 1);

  EXPECT_EQ(tracker.on_message(kPublisherA, 5), Verdict::kDeliver);

  EXPECT_EQ(tracker.lost(), 3u) << "2, 3 and 4 never arrived";
}

// Joining a publisher that has been running for a while is not a loss.
TEST(SequenceTrackerTest, CountsNothingBeforeTheFirstMessageAsLost) {
  SequenceTracker tracker;

  EXPECT_EQ(tracker.on_message(kPublisherA, 1000), Verdict::kDeliver);

  EXPECT_EQ(tracker.lost(), 0u);
}

// A restarted publisher counts from 0 again: measured against the old one's numbers, all
// its messages would look stale.
TEST(SequenceTrackerTest, FollowsANewPublisherFromItsOwnFirstMessage) {
  SequenceTracker tracker;
  tracker.on_message(kPublisherA, 41);
  tracker.on_message(kPublisherA, 42);

  EXPECT_EQ(tracker.on_message(kPublisherB, 0), Verdict::kDeliver);
  EXPECT_EQ(tracker.on_message(kPublisherB, 1), Verdict::kDeliver);

  EXPECT_EQ(tracker.lost(), 0u);
  EXPECT_EQ(tracker.stale(), 0u);
}

TEST(SequenceTrackerTest, KeepsTheCountWhenANewPublisherTakesOver) {
  SequenceTracker tracker;
  tracker.on_message(kPublisherA, 0);
  tracker.on_message(kPublisherA, 3);  // 1 and 2 are lost

  tracker.on_message(kPublisherB, 0);
  EXPECT_EQ(tracker.lost(), 2u);

  tracker.on_message(kPublisherB, 5);  // 1 to 4 are lost
  EXPECT_EQ(tracker.lost(), 6u);
}

TEST(SequenceTrackerTest, TreatsAMessageOlderThanTheLastDeliveredAsStale) {
  SequenceTracker tracker;
  tracker.on_message(kPublisherA, 0);
  tracker.on_message(kPublisherA, 2);

  EXPECT_EQ(tracker.on_message(kPublisherA, 1), Verdict::kStale);

  EXPECT_EQ(tracker.lost(), 1u);
  EXPECT_EQ(tracker.stale(), 1u);
}

TEST(SequenceTrackerTest, TreatsADuplicateAsStale) {
  SequenceTracker tracker;
  tracker.on_message(kPublisherA, 0);
  tracker.on_message(kPublisherA, 1);

  EXPECT_EQ(tracker.on_message(kPublisherA, 1), Verdict::kStale);

  EXPECT_EQ(tracker.stale(), 1u);
}

}  // namespace
}  // namespace rtbus::detail
