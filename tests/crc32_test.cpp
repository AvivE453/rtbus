#include "rtbus/detail/crc32.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace rtbus::detail {
namespace {

// The definition of the CRC-32, one bit at a time and without tables.
std::uint32_t crc32_bit_by_bit(const std::vector<std::uint8_t>& message) {
  std::uint32_t remainder = 0xFFFFFFFF;
  for (const std::uint8_t byte : message) {
    remainder ^= byte;
    for (int bit = 0; bit < 8; ++bit) {
      remainder = (remainder & 1U) != 0 ? (remainder >> 1) ^ 0xEDB88320 : remainder >> 1;
    }
  }
  return remainder ^ 0xFFFFFFFF;
}

// The check value every CRC-32 implementation publishes: matching it shows the polynomial,
// the bit order, the starting value and the final flip are all the standard's.
TEST(Crc32Test, MatchesTheStandardCheckValue) {
  const char* text = "123456789";

  EXPECT_EQ(crc32(text, std::strlen(text)), 0xCBF43926U);
}

// No byte enters the loop, so the final flip just undoes the starting 0xFFFFFFFF.
TEST(Crc32Test, AnEmptyMessageGivesZero) {
  const char* text = "";

  EXPECT_EQ(crc32(text, std::strlen(text)), 0U);
}

TEST(Crc32Test, FlippingOneBitChangesTheResult) {
  std::string text = "123456789";
  const std::uint32_t original = crc32(text.data(), text.size());

  text[4] ^= 0x01;  // '5' becomes '4': only the lowest bit differs

  EXPECT_NE(crc32(text.data(), text.size()), original);
}

// Eight bytes go in per round and the rest one at a time, so the lengths cover every remainder
// of a division by eight, after no whole round, one, and many.
TEST(Crc32Test, MatchesTheBitByBitDefinitionAtEveryLength) {
  std::vector<std::uint8_t> message;
  for (std::size_t size = 0; size <= 300; ++size) {
    ASSERT_EQ(crc32(message.data(), message.size()), crc32_bit_by_bit(message)) << size << " bytes";
    message.push_back(static_cast<std::uint8_t>(size * 131 + 7));
  }
}

}  // namespace
}  // namespace rtbus::detail
