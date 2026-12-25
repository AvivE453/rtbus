#include "rtbus/detail/crc32.hpp"

#include <array>

namespace rtbus::detail {
namespace {

// The standard divisor 0x04C11DB7 written bit-reversed: the standard feeds each byte in
// from its lowest bit, so the division runs right to left.
constexpr std::uint32_t kPolynomial = 0xEDB88320;

// How many bytes one round of the main loop takes in.
constexpr std::size_t kStep = 8;

using Table = std::array<std::uint32_t, 256>;

// Entry b of table 0 is the remainder of the single byte b: the long division done one bit
// per round. Entry b of table n is the remainder of byte b followed by n zero bytes.
constexpr std::array<Table, kStep> make_tables() {
  std::array<Table, kStep> tables{};
  for (std::uint32_t byte = 0; byte < 256; ++byte) {
    std::uint32_t remainder = byte;
    for (int bit = 0; bit < 8; ++bit) {
      if ((remainder & 1U) != 0) {
        remainder = (remainder >> 1) ^ kPolynomial;
      } else {
        remainder >>= 1;
      }
    }
    tables[0][byte] = remainder;
  }
  for (std::size_t zeros = 1; zeros < kStep; ++zeros) {
    for (std::size_t byte = 0; byte < 256; ++byte) {
      const std::uint32_t shorter = tables[zeros - 1][byte];
      tables[zeros][byte] = (shorter >> 8) ^ tables[0][shorter & 0xFFU];
    }
  }
  return tables;
}

constexpr std::array<Table, kStep> kTables = make_tables();

// Slicing-by-8. The remainder of eight bytes is the XOR of the remainders of each byte alone,
// followed by as many zeros as there are bytes after it. The eight lookups do not wait for one
// another, as they do when bytes go in one at a time.
std::uint32_t add_eight_bytes(std::uint32_t remainder, const std::uint8_t* bytes) {
  return kTables[7][(remainder ^ bytes[0]) & 0xFFU] ^
         kTables[6][((remainder >> 8) ^ bytes[1]) & 0xFFU] ^
         kTables[5][((remainder >> 16) ^ bytes[2]) & 0xFFU] ^
         kTables[4][(remainder >> 24) ^ bytes[3]] ^ kTables[3][bytes[4]] ^ kTables[2][bytes[5]] ^
         kTables[1][bytes[6]] ^ kTables[0][bytes[7]];
}

std::uint32_t add_byte(std::uint32_t remainder, std::uint8_t byte) {
  return (remainder >> 8) ^ kTables[0][(remainder ^ byte) & 0xFFU];
}

}  // namespace

std::uint32_t crc32(const void* data, std::size_t size) {
  const auto* bytes = static_cast<const std::uint8_t*>(data);
  const std::size_t in_whole_steps = size - size % kStep;
  std::uint32_t remainder = 0xFFFFFFFF;
  for (std::size_t i = 0; i < in_whole_steps; i += kStep) {
    remainder = add_eight_bytes(remainder, bytes + i);
  }
  for (std::size_t i = in_whole_steps; i < size; ++i) {
    remainder = add_byte(remainder, bytes[i]);
  }
  return remainder ^ 0xFFFFFFFF;
}

}  // namespace rtbus::detail
