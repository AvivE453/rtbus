#pragma once

#include <cstddef>
#include <cstdint>

namespace rtbus::detail {

// Writes the low `size` bytes of `value` into out[0, size), most significant byte first.
inline void write_big_endian(std::uint8_t* out, std::uint64_t value, std::size_t size) {
  for (std::size_t i = 0; i < size; ++i) {
    out[i] = static_cast<std::uint8_t>(value >> (8 * (size - 1 - i)));
  }
}

// Reads in[0, size) as one number, most significant byte first.
inline std::uint64_t read_big_endian(const std::uint8_t* in, std::size_t size) {
  std::uint64_t value = 0;
  for (std::size_t i = 0; i < size; ++i) {
    value = (value << 8) | in[i];
  }
  return value;
}

}  // namespace rtbus::detail
