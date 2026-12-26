#include "rtbus/detail/datagram_header.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <optional>
#include <vector>

namespace rtbus::detail {
namespace {

using HeaderBytes = std::array<std::uint8_t, kHeaderWireSize>;

// Every byte is different: the high digit names the field, the low digit the byte's place
// in it. A field written or read at the wrong offset, or in the wrong byte order, shows.
DatagramHeader distinct_header() {
  DatagramHeader header;
  header.topic_id = 0x1112131415161718;
  header.type_fingerprint = 0x2122232425262728;
  header.publisher_id = 0x3132333435363738;
  header.sequence = 0x4142434445464748;
  header.message_size = 0x51525354;
  header.fragment_index = 0x6162;
  header.fragment_count = 0x7172;
  header.checksum = 0x81828384;
  return header;
}

TEST(DatagramHeaderTest, EncodesEveryFieldAtItsOffsetMostSignificantByteFirst) {
  HeaderBytes bytes{};

  encode(distinct_header(), bytes.data());

  const HeaderBytes expected = {
      'R',  'T',  'B',  'S',                           // magic
      1,                                               // version
      0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18,  // topic_id
      0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28,  // type_fingerprint
      0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38,  // publisher_id
      0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48,  // sequence
      0x51, 0x52, 0x53, 0x54,                          // message_size
      0x61, 0x62,                                      // fragment_index
      0x71, 0x72,                                      // fragment_count
      0x81, 0x82, 0x83, 0x84,                          // checksum
  };
  EXPECT_EQ(bytes, expected);
}

TEST(DatagramHeaderTest, DecodeReturnsEveryFieldThatWasEncoded) {
  const DatagramHeader original = distinct_header();
  HeaderBytes bytes{};
  encode(original, bytes.data());

  const std::optional<DatagramHeader> decoded = decode(bytes.data(), bytes.size());

  if (!decoded) {
    FAIL() << "a header that was just encoded must decode";
  }
  EXPECT_EQ(decoded->topic_id, original.topic_id);
  EXPECT_EQ(decoded->type_fingerprint, original.type_fingerprint);
  EXPECT_EQ(decoded->publisher_id, original.publisher_id);
  EXPECT_EQ(decoded->sequence, original.sequence);
  EXPECT_EQ(decoded->message_size, original.message_size);
  EXPECT_EQ(decoded->fragment_index, original.fragment_index);
  EXPECT_EQ(decoded->fragment_count, original.fragment_count);
  EXPECT_EQ(decoded->checksum, original.checksum);
}

TEST(DatagramHeaderTest, DecodeRejectsAWrongMagic) {
  HeaderBytes bytes{};
  encode(distinct_header(), bytes.data());
  bytes[0] = 'P';

  const std::optional<DatagramHeader> decoded = decode(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

TEST(DatagramHeaderTest, DecodeRejectsAnotherVersion) {
  HeaderBytes bytes{};
  encode(distinct_header(), bytes.data());
  bytes[4] = 2;

  const std::optional<DatagramHeader> decoded = decode(bytes.data(), bytes.size());

  EXPECT_FALSE(decoded);
}

// Exactly one byte short, in a buffer of its own: under asan, a decode() that read the
// missing byte anyway would fail here, as it would on a short datagram from the network.
TEST(DatagramHeaderTest, DecodeRejectsADatagramTooShortForAHeader) {
  HeaderBytes bytes{};
  encode(distinct_header(), bytes.data());
  const std::vector<std::uint8_t> truncated(bytes.begin(), bytes.end() - 1);

  const std::optional<DatagramHeader> decoded = decode(truncated.data(), truncated.size());

  EXPECT_FALSE(decoded);
}

}  // namespace
}  // namespace rtbus::detail
