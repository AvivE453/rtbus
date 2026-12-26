#pragma once

#include <atomic>
#include <cstdint>
#include <optional>

namespace rtbus::detail {

// Decides, for each message that arrives, whether it is new enough to deliver, and counts
// the messages that never will be. Follows one publisher at a time.
class SequenceTracker {
 public:
  enum class Verdict : std::uint8_t { kDeliver, kStale };

  Verdict on_message(std::uint64_t publisher_id, std::uint64_t sequence);

  // Messages skipped over: a later one arrived first. Includes ones that arrive after all,
  // since those are not delivered. Any thread may ask.
  [[nodiscard]] std::uint64_t lost() const noexcept {
    return lost_.load(std::memory_order_relaxed);
  }
  // Messages that arrived after a later one, or twice, and were not delivered.
  [[nodiscard]] std::uint64_t stale() const noexcept { return stale_; }

 private:
  std::optional<std::uint64_t> publisher_id_;
  std::uint64_t next_sequence_ = 0;
  // Relaxed: a count read on its own, which hands over no other data.
  std::atomic<std::uint64_t> lost_{0};
  std::uint64_t stale_ = 0;
};

}  // namespace rtbus::detail
