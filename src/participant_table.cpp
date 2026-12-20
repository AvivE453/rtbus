#include "rtbus/detail/participant_table.hpp"

namespace rtbus::detail {

void ParticipantTable::on_announcement(const Announcement& announcement, Clock::time_point now) {
  if (announcement.kind == AnnouncementKind::kGoodbye) {
    entries_.erase(announcement.publisher_id);
    return;
  }
  // Counted from this announcement, not added to the old lease: a publisher that ran for
  // an hour has no hour of credit left when it crashes.
  const Clock::time_point lease_ends = now + std::chrono::milliseconds{announcement.lease_ms};
  entries_.insert_or_assign(announcement.publisher_id, Entry{announcement, lease_ends});
}

std::vector<std::uint64_t> ParticipantTable::expire(Clock::time_point now) {
  std::vector<std::uint64_t> expired;
  for (auto it = entries_.begin(); it != entries_.end();) {
    if (it->second.lease_ends <= now) {
      expired.push_back(it->first);
      it = entries_.erase(it);
    } else {
      ++it;
    }
  }
  return expired;
}

std::optional<Announcement> ParticipantTable::find(std::uint64_t publisher_id) const {
  const auto it = entries_.find(publisher_id);
  if (it == entries_.end()) {
    return std::nullopt;
  }
  return it->second.announcement;
}

}  // namespace rtbus::detail
