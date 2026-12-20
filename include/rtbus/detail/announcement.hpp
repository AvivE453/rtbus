#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace rtbus::detail {

// An announcement on the wire, by byte offset:
//
//    0  magic             4   "RTBD"
//    4  version           1
//    5  kind              1
//    6  publisher_id      8
//   14  topic_id          8
//   22  type_fingerprint  8
//   30  shm_domain        8
//   38  lease_ms          4
//   42  (end)
inline constexpr std::uint32_t kAnnouncementMagic = 0x52544244;  // "RTBD" in ASCII
inline constexpr std::uint8_t kAnnouncementVersion = 1;
inline constexpr std::size_t kAnnouncementWireSize = 42;

// How often a publisher announces itself, and the lease it asks for: three periods, so a
// publisher is given up on only after three announcements in a row are lost.
inline constexpr std::chrono::milliseconds kAnnouncementPeriod{100};
inline constexpr std::chrono::milliseconds kAnnouncementLease = 3 * kAnnouncementPeriod;

enum class AnnouncementKind : std::uint8_t {
  kAlive = 0,
  // Sent by a publisher closing cleanly, so its subscribers need not wait for its lease to
  // run out.
  kGoodbye = 1,
};

// What a publisher tells the discovery group again and again while it lives: that it
// publishes topic_id with type_fingerprint, and which shared memory it can reach (see
// shm_domain()). A subscriber that hears nothing from it for lease_ms takes it for dead.
struct Announcement {
  AnnouncementKind kind = AnnouncementKind::kAlive;
  std::uint64_t publisher_id = 0;
  std::uint64_t topic_id = 0;
  std::uint64_t type_fingerprint = 0;
  std::uint64_t shm_domain = 0;
  std::uint32_t lease_ms = 0;
};

// Writes the announcement into out[0, kAnnouncementWireSize).
void encode(const Announcement& announcement, std::uint8_t* out);

// Reads a datagram of `size` bytes as an announcement. Returns nullopt for one that is not
// an announcement of this version, or whose kind is unknown.
[[nodiscard]] std::optional<Announcement> decode_announcement(const std::uint8_t* data,
                                                              std::size_t size);

}  // namespace rtbus::detail
