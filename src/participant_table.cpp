#include "rtbus/detail/participant_table.hpp"

namespace rtbus::detail {

void ParticipantTable::on_announcement(const Announcement& announcement, Clock::time_point now) {
  if (announcement.kind == AnnouncementKind::kGoodbye) {
    entries_.erase(announcement.id);
    return;
  }
  // Counted from this announcement, not added to the old lease: a participant that ran for
  // an hour has no hour of credit left when it crashes.
  const Clock::time_point lease_ends = now + std::chrono::milliseconds{announcement.lease_ms};
  entries_.insert_or_assign(announcement.id, Entry{announcement, lease_ends});
}

std::vector<Announcement> ParticipantTable::expire(Clock::time_point now) {
  std::vector<Announcement> expired;
  for (auto it = entries_.begin(); it != entries_.end();) {
    if (it->second.lease_ends <= now) {
      expired.push_back(it->second.announcement);
      it = entries_.erase(it);
    } else {
      ++it;
    }
  }
  return expired;
}

std::optional<Announcement> ParticipantTable::find(std::uint64_t id) const {
  const auto it = entries_.find(id);
  if (it == entries_.end()) {
    return std::nullopt;
  }
  return it->second.announcement;
}

std::vector<Announcement> ParticipantTable::alive_on(std::uint64_t topic_id) const {
  std::vector<Announcement> alive;
  for (const auto& id_and_entry : entries_) {
    const Announcement& announcement = id_and_entry.second.announcement;
    if (announcement.topic_id == topic_id) {
      alive.push_back(announcement);
    }
  }
  return alive;
}

}  // namespace rtbus::detail
