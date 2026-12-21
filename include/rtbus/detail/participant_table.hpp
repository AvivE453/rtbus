#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <vector>

#include "rtbus/detail/announcement.hpp"

namespace rtbus::detail {

// The publishers and subscribers discovery has heard from and not yet given up on. The time comes
// in as `now` instead of being read here, so a test can move it forward without sleeping. Not
// thread-safe: one thread, the one reading the discovery socket, owns it.
class ParticipantTable {
 public:
  using Clock = std::chrono::steady_clock;

  // An Alive announcement adds its sender or renews its lease; a Goodbye forgets it.
  void on_announcement(const Announcement& announcement, Clock::time_point now);

  // Forgets everyone whose lease has run out by `now`, and returns their ids.
  std::vector<std::uint64_t> expire(Clock::time_point now);

  // The last announcement of a publisher or subscriber still alive, or nullopt.
  [[nodiscard]] std::optional<Announcement> find(std::uint64_t id) const;

 private:
  struct Entry {
    Announcement announcement;
    Clock::time_point lease_ends;
  };

  std::unordered_map<std::uint64_t, Entry> entries_;
};

}  // namespace rtbus::detail
