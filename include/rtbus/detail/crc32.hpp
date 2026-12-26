#pragma once

#include <cstddef>
#include <cstdint>

namespace rtbus::detail {

// The CRC-32 that Ethernet, zip and PNG use.
std::uint32_t crc32(const void* data, std::size_t size);

}  // namespace rtbus::detail
