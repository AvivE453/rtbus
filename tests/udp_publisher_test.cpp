#include "rtbus/detail/udp_publisher.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "rtbus/detail/crc32.hpp"

namespace rtbus::detail {
namespace {

const std::string loopback = "127.0.0.1";
const MessageType int_type = message_type<int>();

// A member of a fresh group on loopback, to catch what a publisher sends.
UdpSocket listen() { return UdpSocket::join({"239.255.0.1", 0}, loopback); }

// The next datagram, or an empty vector if none arrives within a second.
std::vector<std::uint8_t> receive_datagram(const UdpSocket& socket) {
  pollfd entry{socket.fd(), POLLIN, 0};
  if (::poll(&entry, 1, /*timeout_ms=*/1000) != 1) {
    return {};
  }
  std::vector<std::uint8_t> datagram(kMaxDatagramSize);
  const std::optional<std::size_t> size = socket.receive(datagram.data(), datagram.size());
  datagram.resize(size.value_or(0));
  return datagram;
}

std::optional<DatagramHeader> receive_header(const UdpSocket& socket) {
  const std::vector<std::uint8_t> datagram = receive_datagram(socket);
  return decode(datagram.data(), datagram.size());
}

// A Publisher sends over UDP after shared memory has delivered the message, so a refusal
// must not throw out of publish(). Broadcast plays the refusal: without SO_BROADCAST, the
// kernel refuses every datagram to 255.255.255.255.
TEST(UdpPublisherTest, CountsAMessageTheKernelRefusesAsUnsent) {
  UdpPublisher publisher("pose", int_type, {"255.255.255.255", 9}, loopback);
  const int value = 42;

  EXPECT_NO_THROW(publisher.publish(&value, sizeof(value)));
  EXPECT_NO_THROW(publisher.publish(&value, sizeof(value)));

  EXPECT_EQ(publisher.unsent(), 2u);
}

TEST(UdpPublisherTest, SendsTheHeaderAndTheMessageInOneDatagram) {
  const UdpSocket listener = listen();
  UdpPublisher publisher("pose", int_type, listener.local_endpoint(), loopback);
  const int value = 42;

  publisher.publish(&value, sizeof(value));

  const std::vector<std::uint8_t> datagram = receive_datagram(listener);
  ASSERT_EQ(datagram.size(), kHeaderWireSize + sizeof(value));
  const std::optional<DatagramHeader> header = decode(datagram.data(), datagram.size());
  if (!header) {
    FAIL() << "the datagram does not start with a valid header";
  }
  EXPECT_EQ(header->topic_id, fnv1a("pose", 4));
  EXPECT_EQ(header->type_fingerprint, int_type.fingerprint);
  EXPECT_EQ(header->sequence, 0u);
  EXPECT_EQ(header->message_size, sizeof(value));
  EXPECT_EQ(header->fragment_index, 0u);
  EXPECT_EQ(header->fragment_count, 1u);
  int received = 0;
  std::memcpy(&received, datagram.data() + kHeaderWireSize, sizeof(received));
  EXPECT_EQ(received, 42);
}

TEST(UdpPublisherTest, NumbersItsMessagesFromZeroUnderOnePublisherId) {
  const UdpSocket listener = listen();
  UdpPublisher publisher("pose", int_type, listener.local_endpoint(), loopback);
  const int value = 0;

  for (int i = 0; i < 3; ++i) {
    publisher.publish(&value, sizeof(value));
  }

  const std::optional<DatagramHeader> first = receive_header(listener);
  const std::optional<DatagramHeader> second = receive_header(listener);
  const std::optional<DatagramHeader> third = receive_header(listener);
  if (!first || !second || !third) {
    FAIL() << "three messages were published, fewer arrived";
  }
  EXPECT_EQ(first->sequence, 0u);
  EXPECT_EQ(second->sequence, 1u);
  EXPECT_EQ(third->sequence, 2u);
  EXPECT_EQ(second->publisher_id, first->publisher_id);
  EXPECT_EQ(third->publisher_id, first->publisher_id);
}

// Two full fragments and a short last one.
struct Image {
  std::array<std::uint8_t, 2 * kMaxFragmentSize + 154> pixels;
};

TEST(UdpPublisherTest, SplitsALargeMessageIntoFragmentsUnderOneSequenceNumber) {
  const UdpSocket listener = listen();
  UdpPublisher publisher("camera", message_type<Image>(), listener.local_endpoint(), loopback);
  Image image{};
  for (std::size_t i = 0; i < image.pixels.size(); ++i) {
    image.pixels[i] = static_cast<std::uint8_t>(i % 251);
  }

  publisher.publish(&image, sizeof(image));

  const std::array<std::size_t, 3> fragment_sizes{kMaxFragmentSize, kMaxFragmentSize, 154};
  std::vector<std::uint8_t> joined;
  for (std::uint16_t index = 0; index < 3; ++index) {
    const std::vector<std::uint8_t> datagram = receive_datagram(listener);
    const std::optional<DatagramHeader> header = decode(datagram.data(), datagram.size());
    if (!header) {
      FAIL() << "fragment " << index << " did not arrive";
    }
    EXPECT_EQ(datagram.size(), kHeaderWireSize + fragment_sizes.at(index));
    EXPECT_EQ(header->sequence, 0u);
    EXPECT_EQ(header->fragment_index, index);
    EXPECT_EQ(header->fragment_count, 3u);
    EXPECT_EQ(header->message_size, sizeof(image));
    EXPECT_EQ(header->checksum, crc32(&image, sizeof(image)));
    joined.insert(joined.end(), datagram.begin() + kHeaderWireSize, datagram.end());
  }
  EXPECT_EQ(joined, std::vector<std::uint8_t>(image.pixels.begin(), image.pixels.end()));
}

// A rejected message is not sent and uses up no sequence number: subscribers must not count
// it as lost.
TEST(UdpPublisherTest, RejectsAMessageLargerThanTheHeaderCanNumber) {
  const UdpSocket listener = listen();
  UdpPublisher publisher("pose", int_type, listener.local_endpoint(), loopback);
  const int value = 0;
  const std::vector<std::uint8_t> too_large(kMaxMessageSize + 1);

  EXPECT_NO_THROW(publisher.publish(&value, sizeof(value)));
  EXPECT_THROW(publisher.publish(too_large.data(), too_large.size()), std::invalid_argument);
  EXPECT_NO_THROW(publisher.publish(&value, sizeof(value)));

  const std::optional<DatagramHeader> first = receive_header(listener);
  const std::optional<DatagramHeader> second = receive_header(listener);
  if (!first || !second) {
    FAIL() << "two messages fit, fewer arrived";
  }
  EXPECT_EQ(first->sequence, 0u);
  EXPECT_EQ(second->sequence, 1u);
}

// A publisher that replaces a dead one numbers from 0 again: only its id tells the two apart.
TEST(UdpPublisherTest, TwoPublishersGetDifferentIds) {
  const int value = 0;
  const UdpSocket listener = listen();
  {
    UdpPublisher first("pose", int_type, listener.local_endpoint(), loopback);
    first.publish(&value, sizeof(value));
  }  // first is destroyed here, like the driver that crashed
  UdpPublisher second("pose", int_type, listener.local_endpoint(), loopback);
  second.publish(&value, sizeof(value));

  const std::optional<DatagramHeader> first_h = receive_header(listener);
  const std::optional<DatagramHeader> second_h = receive_header(listener);
  if (!first_h || !second_h) {
    FAIL() << "two messages were published, fewer arrived";
  }
  EXPECT_EQ(first_h->sequence, 0u);
  EXPECT_EQ(second_h->sequence, 0u);
  EXPECT_NE(second_h->publisher_id, first_h->publisher_id);
}

// The ids are compared with a real message's header, not with fixed values: a subscriber
// will tie the two together by them.
TEST(UdpPublisherTest, AnnouncesTheIdsItsMessagesCarry) {
  const UdpSocket listener = listen();
  UdpPublisher publisher("pose", int_type, listener.local_endpoint(), loopback);
  const int value = 0;
  publisher.publish(&value, sizeof(value));
  const std::optional<DatagramHeader> header = receive_header(listener);
  if (!header) {
    FAIL() << "a message was published, none arrived";
  }

  const Announcement announcement = publisher.announcement(AnnouncementKind::kGoodbye, 0xD0);

  EXPECT_EQ(announcement.kind, AnnouncementKind::kGoodbye);
  EXPECT_EQ(announcement.role, Role::kPublisher);
  EXPECT_EQ(announcement.id, header->publisher_id);
  EXPECT_EQ(announcement.topic_id, header->topic_id);
  EXPECT_EQ(announcement.type_fingerprint, header->type_fingerprint);
  EXPECT_EQ(announcement.shm_domain, 0xD0u);
  EXPECT_EQ(announcement.lease_ms, 300u);
}

}  // namespace
}  // namespace rtbus::detail
