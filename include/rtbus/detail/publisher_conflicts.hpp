#pragma once

#include <cstdint>
#include <unordered_map>
#include <vector>

#include "rtbus/detail/announcement.hpp"

namespace rtbus::detail {

// What is wrong with a topic's publishers, as a subscriber's watch of the topic sees it: a
// publisher elsewhere of another message type, or two live publishers, which only shared
// memory forbids, so publishers in two shm domains can break the rule unnoticed. Fed every
// call of the watch, it tells when each problem appears, once, and again only after it has
// gone away. Not thread-safe: the watch's calls never overlap.
class PublisherConflicts {
 public:
  struct Found {
    bool another_type = false;
    bool two_publishers = false;
  };

  PublisherConflicts(std::uint64_t shm_domain, std::uint64_t type_fingerprint)
      : shm_domain_(shm_domain), type_fingerprint_(type_fingerprint) {}

  // The problems that appeared with this call: `alive` and `heard` as Discovery's
  // TopicCallback gets them.
  Found update(const std::vector<Announcement>& alive, const Announcement* heard);

 private:
  // Times count calls of update(), not clock time: what matters is what was heard after what.
  struct Known {
    std::uint64_t since;
    std::uint64_t last_heard;
  };

  void track(const std::vector<Announcement>& alive, const Announcement* heard);
  [[nodiscard]] bool another_type(const std::vector<Announcement>& alive) const;
  [[nodiscard]] bool two_publishers() const;

  const std::uint64_t shm_domain_;
  const std::uint64_t type_fingerprint_;
  std::uint64_t now_ = 0;
  // Every publisher alive on the topic, by id.
  std::unordered_map<std::uint64_t, Known> publishers_;
  bool another_type_ = false;
  bool two_publishers_ = false;
};

}  // namespace rtbus::detail
