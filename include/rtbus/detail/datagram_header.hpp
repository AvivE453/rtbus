#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>

namespace rtbus::detail {

// The header on the wire, by byte offset:
//
//    0  magic             4   "RTBS"
//    4  version           1
//    5  topic_id          8
//   13  type_fingerprint  8
//   21  publisher_id      8
//   29  sequence          8
//   37  message_size      4
//   41  fragment_index    2
//   43  fragment_count    2
//   45  checksum          4
//   49  (the fragment's bytes)
inline constexpr std::uint32_t kDatagramMagic = 0x52544253;  // "RTBS" in ASCII
inline constexpr std::uint8_t kDatagramVersion = 1;
inline constexpr std::size_t kHeaderWireSize = 49;

// The largest datagram that fits a 1500-byte Ethernet frame whole, after 20 bytes of IP
// header and 8 of UDP header: a larger one would be split by IP, and lost whole if any
// piece is lost.
inline constexpr std::size_t kMaxDatagramSize = 1472;
inline constexpr std::size_t kMaxFragmentSize = kMaxDatagramSize - kHeaderWireSize;
// fragment_count has 16 bits, which caps a message at 65535 fragments: about 93 MB.
inline constexpr std::size_t kMaxMessageSize =
    std::numeric_limits<std::uint16_t>::max() * kMaxFragmentSize;

// How many fragments a message of `size` bytes is split into: a division rounded up, so
// the bytes left over get a fragment of their own.
constexpr std::uint16_t fragments_for(std::size_t size) {
  return static_cast<std::uint16_t>((size + kMaxFragmentSize - 1) / kMaxFragmentSize);
}

// The size of fragment `index` of a message of `message_size` bytes: kMaxFragmentSize for
// all but the last, which holds what is left.
constexpr std::size_t fragment_size(std::size_t message_size, std::uint16_t index) {
  return std::min(kMaxFragmentSize, message_size - std::size_t{index} * kMaxFragmentSize);
}

// The fixed header at the start of every rtbus datagram, followed by one fragment of a
// message. This struct is only how the code holds it: on the wire every field sits at a
// fixed offset, most significant byte first, whatever the struct's layout in memory.
struct DatagramHeader {
  std::uint64_t topic_id = 0;
  std::uint64_t type_fingerprint = 0;
  // Random per publisher, so a restarted publisher's sequence numbers, which start again
  // at 0, are not mistaken for old or repeated messages.
  std::uint64_t publisher_id = 0;
  std::uint64_t sequence = 0;
  std::uint32_t message_size = 0;
  std::uint16_t fragment_index = 0;
  std::uint16_t fragment_count = 0;
  std::uint32_t checksum = 0;
};

// Writes the header into out[0, kHeaderWireSize).
void encode(const DatagramHeader& header, std::uint8_t* out);

// Reads the header at the start of a datagram of `size` bytes. Returns nullopt for one too
// short to hold a header, or one that is not an rtbus datagram of this version.
[[nodiscard]] std::optional<DatagramHeader> decode(const std::uint8_t* data, std::size_t size);

}  // namespace rtbus::detail
