#include "rtbus/detail/datagram_header.hpp"

#include "rtbus/detail/big_endian.hpp"

namespace rtbus::detail {

void encode(const DatagramHeader& header, std::uint8_t* out) {
  write_big_endian(out + 0, kDatagramMagic, 4);
  out[4] = kDatagramVersion;
  write_big_endian(out + 5, header.topic_id, 8);
  write_big_endian(out + 13, header.type_fingerprint, 8);
  write_big_endian(out + 21, header.publisher_id, 8);
  write_big_endian(out + 29, header.sequence, 8);
  write_big_endian(out + 37, header.message_size, 4);
  write_big_endian(out + 41, header.fragment_index, 2);
  write_big_endian(out + 43, header.fragment_count, 2);
  write_big_endian(out + 45, header.checksum, 4);
}

std::optional<DatagramHeader> decode(const std::uint8_t* data, std::size_t size) {
  if (size < kHeaderWireSize || read_big_endian(data, 4) != kDatagramMagic ||
      data[4] != kDatagramVersion) {
    return std::nullopt;
  }
  DatagramHeader header;
  header.topic_id = read_big_endian(data + 5, 8);
  header.type_fingerprint = read_big_endian(data + 13, 8);
  header.publisher_id = read_big_endian(data + 21, 8);
  header.sequence = read_big_endian(data + 29, 8);
  header.message_size = static_cast<std::uint32_t>(read_big_endian(data + 37, 4));
  header.fragment_index = static_cast<std::uint16_t>(read_big_endian(data + 41, 2));
  header.fragment_count = static_cast<std::uint16_t>(read_big_endian(data + 43, 2));
  header.checksum = static_cast<std::uint32_t>(read_big_endian(data + 45, 4));
  return header;
}

}  // namespace rtbus::detail
