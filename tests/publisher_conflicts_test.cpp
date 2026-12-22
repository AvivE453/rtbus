#include "rtbus/detail/publisher_conflicts.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace rtbus::detail {
namespace {

constexpr std::uint64_t kHere = 10;
constexpr std::uint64_t kElsewhere = 20;
constexpr std::uint64_t kOurType = 100;
constexpr std::uint64_t kOtherType = 200;

Announcement publisher(std::uint64_t id, std::uint64_t shm_domain = kElsewhere,
                       std::uint64_t type = kOurType) {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.role = Role::kPublisher;
  announcement.id = id;
  announcement.type_fingerprint = type;
  announcement.shm_domain = shm_domain;
  return announcement;
}

Announcement subscriber(std::uint64_t id, std::uint64_t shm_domain, std::uint64_t type) {
  Announcement announcement = publisher(id, shm_domain, type);
  announcement.role = Role::kSubscriber;
  return announcement;
}

// Plays Discovery's calls of a watch: hears an announcement and passes it on with whoever
// is alive, as Discovery does.
class Watch {
 public:
  Watch() : conflicts_(kHere, kOurType) {}

  PublisherConflicts::Found start(const std::vector<Announcement>& alive) {
    alive_ = alive;
    return conflicts_.update(alive_, nullptr);
  }

  // A first Alive or a renewal.
  PublisherConflicts::Found hear(const Announcement& announcement) {
    bool known = false;
    for (Announcement& alive : alive_) {
      if (alive.id == announcement.id) {
        alive = announcement;
        known = true;
      }
    }
    if (!known) {
      alive_.push_back(announcement);
    }
    return conflicts_.update(alive_, &announcement);
  }

  // A goodbye, or the lease running out (`heard` false).
  PublisherConflicts::Found forget(std::uint64_t id, bool heard = false) {
    Announcement goodbye;
    for (auto it = alive_.begin(); it != alive_.end(); ++it) {
      if (it->id == id) {
        goodbye = *it;
        alive_.erase(it);
        break;
      }
    }
    goodbye.kind = AnnouncementKind::kGoodbye;
    return conflicts_.update(alive_, heard ? &goodbye : nullptr);
  }

 private:
  PublisherConflicts conflicts_;
  std::vector<Announcement> alive_;
};

TEST(PublisherConflictsTest, FindsAPublisherElsewhereOfAnotherType) {
  Watch watch;

  EXPECT_TRUE(watch.hear(publisher(1, kElsewhere, kOtherType)).another_type);
}

// Shared memory reports one of this shm domain, and a subscriber publishes nothing.
TEST(PublisherConflictsTest, LeavesOutAPublisherHereAndASubscriberOfAnotherType) {
  Watch watch;

  EXPECT_FALSE(watch.hear(publisher(1, kHere, kOtherType)).another_type);
  EXPECT_FALSE(watch.hear(subscriber(2, kElsewhere, kOtherType)).another_type);
}

TEST(PublisherConflictsTest, TellsOfAProblemOnceUntilItGoesAway) {
  Watch watch;
  ASSERT_TRUE(watch.hear(publisher(1, kElsewhere, kOtherType)).another_type);

  EXPECT_FALSE(watch.hear(publisher(1, kElsewhere, kOtherType)).another_type);
  EXPECT_FALSE(watch.forget(1).another_type);
  EXPECT_TRUE(watch.hear(publisher(2, kElsewhere, kOtherType)).another_type);
}

TEST(PublisherConflictsTest, FindsTwoPublishersOnceBothRenewAfterTheSecondAppears) {
  Watch watch;
  watch.hear(publisher(1));
  watch.hear(publisher(1));

  EXPECT_FALSE(watch.hear(publisher(2)).two_publishers);
  EXPECT_FALSE(watch.hear(publisher(2)).two_publishers);
  EXPECT_TRUE(watch.hear(publisher(1)).two_publishers);
}

// The trap: the crashed one stays alive here for a lease, beside its successor, which renews
// meanwhile. The crashed one never does.
TEST(PublisherConflictsTest, ACrashedPublisherBesideItsSuccessorIsNoConflict) {
  Watch watch;
  watch.hear(publisher(1));
  watch.hear(publisher(1));

  for (int renewal = 0; renewal < 5; ++renewal) {
    EXPECT_FALSE(watch.hear(publisher(2)).two_publishers);
  }
  EXPECT_FALSE(watch.forget(1).two_publishers);
}

// An Alive counts only if heard after both publishers were known, and a publisher's own first
// Alive never does: the first publisher's Alives were all heard before the second appeared,
// and say nothing about whether it lives on.
TEST(PublisherConflictsTest, APublisherHeardOnlyBeforeTheOtherAppearedDoesNotCount) {
  Watch watch;
  watch.hear(publisher(1));
  watch.hear(publisher(1));
  watch.hear(publisher(1));

  EXPECT_FALSE(watch.hear(publisher(2)).two_publishers);
  EXPECT_FALSE(watch.hear(publisher(2)).two_publishers);
}

// Known at the start, both may have been alive for long, or one may have just crashed: only
// renewals after the start tell.
TEST(PublisherConflictsTest, TwoPublishersAlreadyAliveCountOnceBothRenew) {
  Watch watch;
  watch.start({publisher(1), publisher(2)});

  EXPECT_FALSE(watch.hear(publisher(1)).two_publishers);
  EXPECT_FALSE(watch.hear(publisher(1)).two_publishers);
  EXPECT_TRUE(watch.hear(publisher(2)).two_publishers);
}

// Shared memory refuses a second publisher only within its own domain, so a publisher here
// and one elsewhere is the pair nothing else reports.
TEST(PublisherConflictsTest, APublisherHereAndOneElsewhereAreTwoPublishers) {
  Watch watch;
  watch.hear(publisher(1, kHere));
  watch.hear(publisher(2));
  watch.hear(publisher(1, kHere));

  EXPECT_TRUE(watch.hear(publisher(2)).two_publishers);
}

TEST(PublisherConflictsTest, TwoPublishersAreToldOfAgainOnlyAfterOneLeft) {
  Watch watch;
  watch.hear(publisher(1));
  watch.hear(publisher(2));
  watch.hear(publisher(1));
  ASSERT_TRUE(watch.hear(publisher(2)).two_publishers);

  EXPECT_FALSE(watch.hear(publisher(1)).two_publishers);
  EXPECT_FALSE(watch.forget(2, /*heard=*/true).two_publishers);
  watch.hear(publisher(3));
  watch.hear(publisher(1));
  EXPECT_TRUE(watch.hear(publisher(3)).two_publishers);
}

// A goodbye is an announcement heard, but not a sign of life.
TEST(PublisherConflictsTest, AGoodbyeIsNoRenewal) {
  Watch watch;
  watch.hear(publisher(1));
  watch.hear(publisher(2));
  watch.hear(publisher(2));
  Announcement goodbye = publisher(1);
  goodbye.kind = AnnouncementKind::kGoodbye;

  // As if the goodbye were heard while 1 still showed as alive.
  EXPECT_FALSE(watch.hear(goodbye).two_publishers);
}

}  // namespace
}  // namespace rtbus::detail
