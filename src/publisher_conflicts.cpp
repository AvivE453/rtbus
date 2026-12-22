#include "rtbus/detail/publisher_conflicts.hpp"

#include <algorithm>
#include <iterator>

namespace rtbus::detail {

PublisherConflicts::Found PublisherConflicts::update(const std::vector<Announcement>& alive,
                                                     const Announcement* heard) {
  track(alive, heard);
  const bool another_type_now = another_type(alive);
  const bool two_publishers_now = two_publishers();
  Found found;
  found.another_type = another_type_now && !another_type_;
  found.two_publishers = two_publishers_now && !two_publishers_;
  another_type_ = another_type_now;
  two_publishers_ = two_publishers_now;
  return found;
}

void PublisherConflicts::track(const std::vector<Announcement>& alive, const Announcement* heard) {
  ++now_;
  for (auto it = publishers_.begin(); it != publishers_.end();) {
    const bool still_alive =
        std::any_of(alive.begin(), alive.end(),
                    [&](const Announcement& announcement) { return announcement.id == it->first; });
    it = still_alive ? std::next(it) : publishers_.erase(it);
  }
  for (const Announcement& announcement : alive) {
    if (announcement.role == Role::kPublisher) {
      publishers_.try_emplace(announcement.id, Known{now_, now_});
    }
  }
  if (heard != nullptr && heard->kind == AnnouncementKind::kAlive) {
    const auto it = publishers_.find(heard->id);
    if (it != publishers_.end()) {
      it->second.last_heard = now_;
    }
  }
}

// One of this shm domain is found through shared memory, which reports it.
bool PublisherConflicts::another_type(const std::vector<Announcement>& alive) const {
  return std::any_of(alive.begin(), alive.end(), [this](const Announcement& announcement) {
    return announcement.role == Role::kPublisher && announcement.shm_domain != shm_domain_ &&
           announcement.type_fingerprint != type_fingerprint_;
  });
}

// Two publishers count only once both have been heard since both were known. A publisher
// that crashed and was replaced stays alive here until its lease runs out, with its
// successor beside it, but it never renews: without the rule, every crash would be
// reported as two publishers.
bool PublisherConflicts::two_publishers() const {
  for (auto a = publishers_.begin(); a != publishers_.end(); ++a) {
    for (auto b = std::next(a); b != publishers_.end(); ++b) {
      const std::uint64_t both_known = std::max(a->second.since, b->second.since);
      if (a->second.last_heard > both_known && b->second.last_heard > both_known) {
        return true;
      }
    }
  }
  return false;
}

}  // namespace rtbus::detail
