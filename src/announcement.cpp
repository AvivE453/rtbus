#include "rtbus/detail/announcement.hpp"

#include "rtbus/detail/big_endian.hpp"

namespace rtbus::detail {
namespace {

bool is_known_kind(std::uint8_t kind) {
  return kind == static_cast<std::uint8_t>(AnnouncementKind::kAlive) ||
         kind == static_cast<std::uint8_t>(AnnouncementKind::kGoodbye);
}

}  // namespace

void encode(const Announcement& announcement, std::uint8_t* out) {
  write_big_endian(out + 0, kAnnouncementMagic, 4);
  out[4] = kAnnouncementVersion;
  out[5] = static_cast<std::uint8_t>(announcement.kind);
  write_big_endian(out + 6, announcement.publisher_id, 8);
  write_big_endian(out + 14, announcement.topic_id, 8);
  write_big_endian(out + 22, announcement.type_fingerprint, 8);
  write_big_endian(out + 30, announcement.shm_domain, 8);
  write_big_endian(out + 38, announcement.lease_ms, 4);
}

std::optional<Announcement> decode_announcement(const std::uint8_t* data, std::size_t size) {
  // Anything can reach the discovery port, so a byte that is not one of our kinds must not
  // become an AnnouncementKind no code expects.
  if (size != kAnnouncementWireSize || read_big_endian(data, 4) != kAnnouncementMagic ||
      data[4] != kAnnouncementVersion || !is_known_kind(data[5])) {
    return std::nullopt;
  }
  Announcement announcement;
  announcement.kind = static_cast<AnnouncementKind>(data[5]);
  announcement.publisher_id = read_big_endian(data + 6, 8);
  announcement.topic_id = read_big_endian(data + 14, 8);
  announcement.type_fingerprint = read_big_endian(data + 22, 8);
  announcement.shm_domain = read_big_endian(data + 30, 8);
  announcement.lease_ms = static_cast<std::uint32_t>(read_big_endian(data + 38, 4));
  return announcement;
}

}  // namespace rtbus::detail
