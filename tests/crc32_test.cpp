#include "rtbus/detail/crc32.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <string>

namespace rtbus::detail {
namespace {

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

}  // namespace
}  // namespace rtbus::detail
