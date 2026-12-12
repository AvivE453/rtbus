#include "rtbus/detail/crc32.hpp"

#include <array>

namespace rtbus::detail {
namespace {

// The standard divisor 0x04C11DB7 written bit-reversed: the standard feeds each byte in
// from its lowest bit, so the division runs right to left.
constexpr std::uint32_t kPolynomial = 0xEDB88320;

// Entry b is the remainder of the single byte b: the long division done one bit per round.
constexpr std::array<std::uint32_t, 256> make_table() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t byte = 0; byte < 256; ++byte) {
    std::uint32_t remainder = byte;
    for (int bit = 0; bit < 8; ++bit) {
      if ((remainder & 1U) != 0) {
        remainder = (remainder >> 1) ^ kPolynomial;
      } else {
        remainder >>= 1;
      }
    }
    table[byte] = remainder;
  }
  return table;
}

constexpr std::array<std::uint32_t, 256> kTable = make_table();

}  // namespace

std::uint32_t crc32(const void* data, std::size_t size) {
  const auto* bytes = static_cast<const std::uint8_t*>(data);
  std::uint32_t remainder = 0xFFFFFFFF;
  for (std::size_t i = 0; i < size; ++i) {
    remainder = (remainder >> 8) ^ kTable[(remainder ^ bytes[i]) & 0xFFU];
  }
  return remainder ^ 0xFFFFFFFF;
}

}  // namespace rtbus::detail
