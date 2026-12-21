#include "rtbus/detail/announcement.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <optional>
#include <vector>

namespace rtbus::detail {
namespace {

using AnnouncementBytes = std::array<std::uint8_t, kAnnouncementWireSize>;

// Every multi-byte field is different: the high digit names the field, the low digit the
// byte's place in it. A field written or read at the wrong offset, or in the wrong byte
// order, shows. Kind and role differ too, so neither can be written in the other's place.
Announcement distinct_announcement() {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.role = Role::kSubscriber;
  announcement.id = 0x1112131415161718;
  announcement.topic_id = 0x2122232425262728;
  announcement.type_fingerprint = 0x3132333435363738;
  announcement.shm_domain = 0x4142434445464748;
  announcement.lease_ms = 0x51525354;
  return announcement;
}

TEST(AnnouncementTest, EncodesEveryFieldAtItsOffsetMostSignificantByteFirst) {
  AnnouncementBytes bytes{};

  encode(distinct_announcement(), bytes.data());

  const AnnouncementBytes expected = {
      'R',  'T',  'B',  'D',                           // magic
      1,                                               // version
      0,                                               // kind: Alive
      1,                                               // role: subscriber
      0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18,  // id
      0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28,  // topic_id
      0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38,  // type_fingerprint
      0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48,  // shm_domain
      0x51, 0x52, 0x53, 0x54,                          // lease_ms
  };
  EXPECT_EQ(bytes, expected);
}

TEST(AnnouncementTest, DecodeReturnsEveryFieldThatWasEncodedForEveryKindAndRole) {
  for (const AnnouncementKind kind : {AnnouncementKind::kAlive, AnnouncementKind::kGoodbye}) {
    for (const Role role : {Role::kPublisher, Role::kSubscriber}) {
      Announcement original = distinct_announcement();
      original.kind = kind;
      original.role = role;
      AnnouncementBytes bytes{};
      encode(original, bytes.data());

      const std::optional<Announcement> decoded = decode_announcement(bytes.data(), bytes.size());

      if (!decoded) {
        FAIL() << "an announcement that was just encoded must decode";
      }
      EXPECT_EQ(decoded->kind, original.kind);
      EXPECT_EQ(decoded->role, original.role);
      EXPECT_EQ(decoded->id, original.id);
      EXPECT_EQ(decoded->topic_id, original.topic_id);
      EXPECT_EQ(decoded->type_fingerprint, original.type_fingerprint);
      EXPECT_EQ(decoded->shm_domain, original.shm_domain);
      EXPECT_EQ(decoded->lease_ms, original.lease_ms);
    }
  }
}

// What a message datagram starts with: one that reaches the discovery port is not ours.
TEST(AnnouncementTest, DecodeRejectsTheMagicOfAMessage) {
  AnnouncementBytes bytes{};
  encode(distinct_announcement(), bytes.data());
  bytes[3] = 'S';

  const std::optional<Announcement> decoded = decode_announcement(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

TEST(AnnouncementTest, DecodeRejectsAnotherVersion) {
  AnnouncementBytes bytes{};
  encode(distinct_announcement(), bytes.data());
  bytes[4] = 2;

  const std::optional<Announcement> decoded = decode_announcement(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

TEST(AnnouncementTest, DecodeRejectsAnUnknownKind) {
  AnnouncementBytes bytes{};
  encode(distinct_announcement(), bytes.data());
  bytes[5] = 2;

  const std::optional<Announcement> decoded = decode_announcement(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

TEST(AnnouncementTest, DecodeRejectsAnUnknownRole) {
  AnnouncementBytes bytes{};
  encode(distinct_announcement(), bytes.data());
  bytes[6] = 2;

  const std::optional<Announcement> decoded = decode_announcement(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

// One byte short, in a buffer of its own: under asan, a decode that read the missing byte
// anyway would fail here. One byte over is something else too, since nothing follows an
// announcement.
TEST(AnnouncementTest, DecodeRejectsADatagramOfAnyOtherSize) {
  AnnouncementBytes bytes{};
  encode(distinct_announcement(), bytes.data());
  const std::vector<std::uint8_t> short_by_one(bytes.begin(), bytes.end() - 1);
  std::vector<std::uint8_t> long_by_one(bytes.begin(), bytes.end());
  long_by_one.push_back(0);

  EXPECT_FALSE(decode_announcement(short_by_one.data(), short_by_one.size()));
  EXPECT_FALSE(decode_announcement(long_by_one.data(), long_by_one.size()));
}

}  // namespace
}  // namespace rtbus::detail
