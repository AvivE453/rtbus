#include "rtbus/detail/announcement.hpp"

#include <random>

#include "rtbus/detail/big_endian.hpp"

namespace rtbus::detail {
namespace {

bool is_known_kind(std::uint8_t kind) {
  return kind == static_cast<std::uint8_t>(AnnouncementKind::kAlive) ||
         kind == static_cast<std::uint8_t>(AnnouncementKind::kGoodbye);
}

bool is_known_role(std::uint8_t role) {
  return role == static_cast<std::uint8_t>(Role::kPublisher) ||
         role == static_cast<std::uint8_t>(Role::kSubscriber);
}

}  // namespace

std::uint64_t random_id() {
  std::random_device device;
  return (static_cast<std::uint64_t>(device()) << 32) | device();
}

void encode(const Announcement& announcement, std::uint8_t* out) {
  write_big_endian(out + 0, kAnnouncementMagic, 4);
  out[4] = kAnnouncementVersion;
  out[5] = static_cast<std::uint8_t>(announcement.kind);
  out[6] = static_cast<std::uint8_t>(announcement.role);
  write_big_endian(out + 7, announcement.id, 8);
  write_big_endian(out + 15, announcement.topic_id, 8);
  write_big_endian(out + 23, announcement.type_fingerprint, 8);
  write_big_endian(out + 31, announcement.shm_domain, 8);
  write_big_endian(out + 39, announcement.lease_ms, 4);
}

std::optional<Announcement> decode_announcement(const std::uint8_t* data, std::size_t size) {
  // Anything can reach the discovery port, so a byte that is not one of our kinds or roles
  // must not become an enum value no code expects.
  if (size != kAnnouncementWireSize || read_big_endian(data, 4) != kAnnouncementMagic ||
      data[4] != kAnnouncementVersion || !is_known_kind(data[5]) || !is_known_role(data[6])) {
    return std::nullopt;
  }
  Announcement announcement;
  announcement.kind = static_cast<AnnouncementKind>(data[5]);
  announcement.role = static_cast<Role>(data[6]);
  announcement.id = read_big_endian(data + 7, 8);
  announcement.topic_id = read_big_endian(data + 15, 8);
  announcement.type_fingerprint = read_big_endian(data + 23, 8);
  announcement.shm_domain = read_big_endian(data + 31, 8);
  announcement.lease_ms = static_cast<std::uint32_t>(read_big_endian(data + 39, 4));
  return announcement;
}

}  // namespace rtbus::detail
