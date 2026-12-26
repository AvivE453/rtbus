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
//    6  role              1
//    7  id                8
//   15  topic_id          8
//   23  type_fingerprint  8
//   31  shm_domain        8
//   39  lease_ms          4
//   43  (end)
inline constexpr std::uint32_t kAnnouncementMagic = 0x52544244;  // "RTBD" in ASCII
inline constexpr std::uint8_t kAnnouncementVersion = 1;
inline constexpr std::size_t kAnnouncementWireSize = 43;

// How often a publisher or subscriber announces itself, and the lease it asks for: three
// periods. Whoever hears nothing from it for a lease gives up on it at its next tick. The
// lease ends just as the third announcement after the last one heard is due, so two lost in
// a row can be enough.
inline constexpr std::chrono::milliseconds kAnnouncementPeriod{100};
inline constexpr std::chrono::milliseconds kAnnouncementLease = 3 * kAnnouncementPeriod;

enum class AnnouncementKind : std::uint8_t {
  kAlive = 0,
  // Sent by a publisher or subscriber closing cleanly, so the others need not wait for its
  // lease to run out.
  kGoodbye = 1,
};

enum class Role : std::uint8_t {
  kPublisher = 0,
  // A subscriber announces itself so a publisher knows whether anyone outside its shm domain
  // listens, and sends over UDP only then.
  kSubscriber = 1,
};

// What a publisher or subscriber tells the discovery group again and again while it lives:
// that it publishes or subscribes to topic_id with type_fingerprint, and which shared memory
// it can reach (see shm_domain()). Whoever hears nothing from it for lease_ms takes it for
// dead. Publishers and subscribers draw their ids from one random 64-bit space.
struct Announcement {
  AnnouncementKind kind = AnnouncementKind::kAlive;
  Role role = Role::kPublisher;
  std::uint64_t id = 0;
  std::uint64_t topic_id = 0;
  std::uint64_t type_fingerprint = 0;
  std::uint64_t shm_domain = 0;
  std::uint32_t lease_ms = 0;
};

// A fresh id for a publisher or subscriber. Random, so processes on different hosts get
// different ids without coordinating, and a restarted publisher is told apart from the one
// it replaces.
[[nodiscard]] std::uint64_t random_id();

// Writes the announcement into out[0, kAnnouncementWireSize).
void encode(const Announcement& announcement, std::uint8_t* out);

// Reads a datagram of `size` bytes as an announcement. Returns nullopt for one that is not
// an announcement of this version, or whose kind or role is unknown.
[[nodiscard]] std::optional<Announcement> decode_announcement(const std::uint8_t* data,
                                                              std::size_t size);

}  // namespace rtbus::detail
