#include "rtbus/detail/sequence_tracker.hpp"

namespace rtbus::detail {

SequenceTracker::Verdict SequenceTracker::on_message(std::uint64_t publisher_id,
                                                     std::uint64_t sequence) {
  // A subscriber that joins late, or a publisher that restarts, picks up wherever that
  // publisher is: what it sent before was never this subscriber's to lose.
  if (publisher_id_ != publisher_id) {
    publisher_id_ = publisher_id;
    next_sequence_ = sequence + 1;
    return Verdict::kDeliver;
  } else if (sequence < next_sequence_) {
    ++stale_;
    return Verdict::kStale;
  } else {
    lost_.fetch_add(sequence - next_sequence_, std::memory_order_relaxed);
    next_sequence_ = sequence + 1;
    return Verdict::kDeliver;
  }
}

}  // namespace rtbus::detail
