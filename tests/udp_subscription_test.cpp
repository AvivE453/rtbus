#include "rtbus/detail/udp_subscription.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "rtbus/detail/crc32.hpp"
#include "rtbus/detail/udp_publisher.hpp"

namespace rtbus::detail {
namespace {

const std::string loopback = "127.0.0.1";
const MessageType int_type = message_type<int>();

// A subscription to "pose" on a fresh group on loopback, that appends each message it
// delivers to `received`.
UdpSubscription subscribe(std::vector<int>& received) {
  return UdpSubscription(
      "pose", int_type, {"239.255.0.1", 0}, loopback,
      [&received](const void* message) { received.push_back(*static_cast<const int*>(message)); });
}

// The header a publisher of "pose" would send for `value` with this sequence number.
DatagramHeader pose_header(std::uint64_t sequence, int value) {
  DatagramHeader header;
  header.topic_id = fnv1a("pose", 4);
  header.type_fingerprint = int_type.fingerprint;
  header.publisher_id = 1;
  header.sequence = sequence;
  header.message_size = sizeof(int);
  header.fragment_count = 1;
  header.checksum = crc32(&value, sizeof(value));
  return header;
}

// Sends a datagram built by hand, so a test can pick sequence numbers no real publisher
// would send, or add bytes that do not belong there.
void send(const UdpSubscription& subscription, const DatagramHeader& header, int value,
          std::size_t extra_bytes = 0) {
  std::vector<std::uint8_t> datagram(kHeaderWireSize + sizeof(int) + extra_bytes);
  encode(header, datagram.data());
  std::memcpy(datagram.data() + kHeaderWireSize, &value, sizeof(value));
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  ASSERT_TRUE(sender.send_to(datagram.data(), datagram.size(), subscription.local_endpoint()));
}

// Hands the subscription every datagram that arrives, until none has come for 100 ms.
void receive_until_quiet(UdpSubscription& subscription) {
  pollfd entry{subscription.fd(), POLLIN, 0};
  while (::poll(&entry, 1, /*timeout_ms=*/100) == 1) {
    subscription.receive_some();
  }
}

// Two full fragments and a short last one.
struct Image {
  std::array<std::uint8_t, 2 * kMaxFragmentSize + 154> pixels;
};
const MessageType image_type = message_type<Image>();

// Neighbouring bytes differ, so a fragment put in the wrong place shows; `seed` tells
// images apart.
Image make_image(std::uint8_t seed) {
  Image image{};
  for (std::size_t i = 0; i < image.pixels.size(); ++i) {
    image.pixels[i] = static_cast<std::uint8_t>((i + seed) % 251);
  }
  return image;
}

UdpSubscription subscribe_to_images(std::vector<Image>& received) {
  return UdpSubscription("camera", image_type, {"239.255.0.1", 0}, loopback,
                         [&received](const void* message) {
                           received.push_back(*static_cast<const Image*>(message));
                         });
}

// Sends one fragment of `image` by hand, as message `sequence` of `publisher_id`, so a test
// can choose which fragments arrive and in what order.
void send_fragment(const UdpSubscription& subscription, std::uint64_t sequence, const Image& image,
                   std::uint16_t index, std::uint64_t publisher_id = 1) {
  DatagramHeader header;
  header.topic_id = fnv1a("camera", 6);
  header.type_fingerprint = image_type.fingerprint;
  header.publisher_id = publisher_id;
  header.sequence = sequence;
  header.message_size = sizeof(Image);
  header.fragment_index = index;
  header.fragment_count = fragments_for(sizeof(Image));
  header.checksum = crc32(&image, sizeof(image));
  const std::size_t length = fragment_size(sizeof(Image), index);
  std::array<std::uint8_t, kMaxDatagramSize> datagram{};
  encode(header, datagram.data());
  std::memcpy(datagram.data() + kHeaderWireSize,
              image.pixels.data() + std::size_t{index} * kMaxFragmentSize, length);
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  ASSERT_TRUE(
      sender.send_to(datagram.data(), kHeaderWireSize + length, subscription.local_endpoint()));
}

TEST(UdpSubscriptionTest, DeliversEveryMessageAPublisherSendsInOrder) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  UdpPublisher publisher("pose", int_type, subscription.local_endpoint(), loopback);
  subscription.accept_only(publisher.id());

  for (const int value : {7, 8, 9}) {
    publisher.publish(&value, sizeof(value));
  }
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{7, 8, 9}));
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.stale(), 0u);
  EXPECT_EQ(subscription.rejected(), 0u);
}

// Its owner checks between messages whether it was asked to stop.
TEST(UdpSubscriptionTest, DeliversOneMessageAtATime) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);
  for (const int value : {0, 1, 2}) {
    send(subscription, pose_header(static_cast<std::uint64_t>(value), value), value);
  }
  pollfd entry{subscription.fd(), POLLIN, 0};
  ASSERT_EQ(::poll(&entry, 1, /*timeout_ms=*/1000), 1);

  subscription.receive_some();

  EXPECT_EQ(received, (std::vector<int>{0}));
  receive_until_quiet(subscription);
  EXPECT_EQ(received, (std::vector<int>{0, 1, 2}));
}

// The same when nothing is delivered: datagrams that are all thrown away could come without end
// too.
TEST(UdpSubscriptionTest, TakesALimitedNumberOfDatagramsAtOnce) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);
  DatagramHeader stranger = pose_header(0, 10);
  stranger.publisher_id = 2;
  constexpr std::uint64_t kSent = UdpSubscription::kMaxDatagramsAtOnce + 10;
  for (std::uint64_t i = 0; i < kSent; ++i) {
    send(subscription, stranger, 10);
  }
  pollfd entry{subscription.fd(), POLLIN, 0};
  ASSERT_EQ(::poll(&entry, 1, /*timeout_ms=*/1000), 1);

  subscription.receive_some();

  EXPECT_LE(subscription.rejected(), std::uint64_t{UdpSubscription::kMaxDatagramsAtOnce});
  receive_until_quiet(subscription);
  EXPECT_EQ(subscription.rejected(), kSent);
}

TEST(UdpSubscriptionTest, CountsTheMessagesSkippedOverAsLost) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);

  send(subscription, pose_header(0, 10), 10);
  send(subscription, pose_header(3, 13), 13);
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{10, 13}));
  EXPECT_EQ(subscription.lost(), 2u);
  EXPECT_EQ(subscription.stale(), 0u);
}

TEST(UdpSubscriptionTest, DropsAMessageOlderThanTheLastDelivered) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);

  send(subscription, pose_header(5, 15), 15);
  send(subscription, pose_header(2, 12), 12);
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{15}));
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.stale(), 1u);
}

TEST(UdpSubscriptionTest, RejectsADatagramOfAnotherTopic) {
  std::vector<int> received;
  UdpSubscription sub = subscribe(received);
  sub.accept_only(1);
  DatagramHeader header = pose_header(5, 99);
  header.topic_id = fnv1a("speed", 5);
  send(sub, header, 99);
  send(sub, pose_header(0, 10), 10);
  receive_until_quiet(sub);

  EXPECT_EQ(received, (std::vector<int>{10}));
  EXPECT_EQ(sub.lost(), 0u);
  EXPECT_EQ(sub.rejected(), 1u);
  EXPECT_EQ(sub.stale(), 0u);
}

TEST(UdpSubscriptionTest, PutsAMessageOfSeveralFragmentsBackTogether) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  UdpPublisher publisher("camera", image_type, subscription.local_endpoint(), loopback);
  subscription.accept_only(publisher.id());
  const Image image = make_image(0);

  publisher.publish(&image, sizeof(image));
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.corrupted(), 0u);
  EXPECT_EQ(subscription.rejected(), 0u);
}

TEST(UdpSubscriptionTest, PutsEachFragmentInItsPlaceWhateverOrderTheyArriveIn) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image image = make_image(7);

  for (const std::uint16_t index : std::array<std::uint16_t, 3>{2, 1, 0}) {
    send_fragment(subscription, 0, image, index);
  }
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
  EXPECT_EQ(subscription.corrupted(), 0u);
}

TEST(UdpSubscriptionTest, GivesUpAMessageMissingAFragmentAndCountsItLost) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image first = make_image(1);
  const Image second = make_image(2);
  const Image third = make_image(3);

  for (const std::uint16_t index : std::array<std::uint16_t, 3>{0, 1, 2}) {
    send_fragment(subscription, 0, first, index);
  }
  send_fragment(subscription, 1, second, 0);
  send_fragment(subscription, 1, second, 1);  // fragment 2 never comes
  for (const std::uint16_t index : std::array<std::uint16_t, 3>{0, 1, 2}) {
    send_fragment(subscription, 2, third, index);
  }
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 2u);
  EXPECT_EQ(received[0].pixels, first.pixels);
  EXPECT_EQ(received[1].pixels, third.pixels);
  EXPECT_EQ(subscription.lost(), 1u);
}

TEST(UdpSubscriptionTest, DropsAMessageWhoseChecksumDoesNotMatch) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);

  send(subscription, pose_header(0, 10), 11);  // the header's checksum is for 10
  receive_until_quiet(subscription);

  EXPECT_TRUE(received.empty());
  EXPECT_EQ(subscription.corrupted(), 1u);
}

TEST(UdpSubscriptionTest, ALateFragmentOfAnOlderMessageDoesNotInterruptANewerOne) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image first = make_image(1);
  const Image second = make_image(2);

  send_fragment(subscription, 0, first, 0);
  send_fragment(subscription, 0, first, 1);
  send_fragment(subscription, 1, second, 0);
  send_fragment(subscription, 0, first, 2);  // late: message 0 was already given up
  send_fragment(subscription, 1, second, 1);
  send_fragment(subscription, 1, second, 2);
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, second.pixels);
}

TEST(UdpSubscriptionTest, ADatagramOfAnotherTopicDoesNotInterruptAMessage) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image image = make_image(4);

  send_fragment(subscription, 0, image, 0);
  send(subscription, pose_header(5, 5), 5);  // "pose", not "camera"
  send_fragment(subscription, 0, image, 1);
  send_fragment(subscription, 0, image, 2);
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
  EXPECT_EQ(subscription.rejected(), 1u);
}

TEST(UdpSubscriptionTest, TakesNothingFromAPublisherItWasNotToldToAccept) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);
  DatagramHeader stranger = pose_header(0, 10);
  stranger.publisher_id = 2;

  send(subscription, stranger, 10);
  receive_until_quiet(subscription);

  EXPECT_TRUE(received.empty());
  EXPECT_EQ(subscription.rejected(), 1u);
  EXPECT_EQ(subscription.lost(), 0u);
}

// 0 stands for no publisher, so a datagram that carries it must not match.
TEST(UdpSubscriptionTest, TakesNothingWhileItAcceptsNoPublisher) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  DatagramHeader from_nobody = pose_header(0, 10);
  from_nobody.publisher_id = 0;

  send(subscription, from_nobody, 10);
  receive_until_quiet(subscription);

  EXPECT_TRUE(received.empty());
  EXPECT_EQ(subscription.rejected(), 1u);
}

// A publisher accepted from scratch starts the tracker over: its first message is not
// compared with the sequence numbers of the one before.
TEST(UdpSubscriptionTest, TakesMessagesFromANewlyAcceptedPublisherOnly) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);
  send(subscription, pose_header(5, 15), 15);
  receive_until_quiet(subscription);
  DatagramHeader successor = pose_header(0, 20);
  successor.publisher_id = 2;

  subscription.accept_only(2);
  send(subscription, successor, 20);
  send(subscription, pose_header(6, 16), 16);
  receive_until_quiet(subscription);

  EXPECT_EQ(received, (std::vector<int>{15, 20}));
  EXPECT_EQ(subscription.rejected(), 1u);
  EXPECT_EQ(subscription.lost(), 0u);
  EXPECT_EQ(subscription.stale(), 0u);
}

// The publisher check comes before assembly: a stranger's fragment that would otherwise
// start a message of its own must not throw away the accepted one's half-built message.
TEST(UdpSubscriptionTest, AStrangersFragmentDoesNotInterruptAMessage) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image image = make_image(3);
  send_fragment(subscription, 0, image, 0);
  DatagramHeader stranger;
  stranger.topic_id = fnv1a("camera", 6);
  stranger.type_fingerprint = image_type.fingerprint;
  stranger.publisher_id = 2;
  stranger.message_size = sizeof(Image);
  stranger.fragment_count = fragments_for(sizeof(Image));
  std::array<std::uint8_t, kMaxDatagramSize> datagram{};
  encode(stranger, datagram.data());
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  ASSERT_TRUE(sender.send_to(datagram.data(), kHeaderWireSize + kMaxFragmentSize,
                             subscription.local_endpoint()));

  send_fragment(subscription, 0, image, 1);
  send_fragment(subscription, 0, image, 2);
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
}

// A publisher that crashes in the middle of a large message and is restarted counts from 0
// again. After sequence 5 its successor's message looks like an older one, and after 0 like
// the same one: only the publisher's id tells them apart.
TEST(UdpSubscriptionTest, AMessageTheOldPublisherLeftUnfinishedDoesNotHoldBackTheNewOne) {
  for (const std::uint64_t unfinished : {5, 0}) {
    SCOPED_TRACE("unfinished message " + std::to_string(unfinished));
    std::vector<Image> received;
    UdpSubscription subscription = subscribe_to_images(received);
    subscription.accept_only(1);
    send_fragment(subscription, unfinished, make_image(1), 0);
    receive_until_quiet(subscription);

    subscription.accept_only(2);
    const Image image = make_image(2);
    for (const std::uint16_t index : std::array<std::uint16_t, 3>{0, 1, 2}) {
      send_fragment(subscription, 0, image, index, /*publisher_id=*/2);
    }
    receive_until_quiet(subscription);

    ASSERT_EQ(received.size(), 1u);
    EXPECT_EQ(received[0].pixels, image.pixels);
    EXPECT_EQ(subscription.corrupted(), 0u);
  }
}

// The index comes from the network and says where in the message the bytes go. Full size: past
// the last fragment, fragment_size() wraps around and asks for that much.
TEST(UdpSubscriptionTest, RejectsAFragmentPastTheLastOne) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image image = make_image(5);
  DatagramHeader past_the_end;
  past_the_end.topic_id = fnv1a("camera", 6);
  past_the_end.type_fingerprint = image_type.fingerprint;
  past_the_end.publisher_id = 1;
  past_the_end.message_size = sizeof(Image);
  past_the_end.fragment_count = fragments_for(sizeof(Image));
  past_the_end.fragment_index = past_the_end.fragment_count;
  std::array<std::uint8_t, kMaxDatagramSize> datagram{};
  encode(past_the_end, datagram.data());
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  ASSERT_TRUE(sender.send_to(datagram.data(), datagram.size(), subscription.local_endpoint()));

  for (const std::uint16_t index : std::array<std::uint16_t, 3>{0, 1, 2}) {
    send_fragment(subscription, 0, image, index);
  }
  receive_until_quiet(subscription);

  EXPECT_EQ(subscription.rejected(), 1u);
  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
}

TEST(UdpSubscriptionTest, AFragmentThatArrivesTwiceDoesNotStandInForAMissingOne) {
  std::vector<Image> received;
  UdpSubscription subscription = subscribe_to_images(received);
  subscription.accept_only(1);
  const Image image = make_image(6);

  for (const std::uint16_t index : std::array<std::uint16_t, 4>{0, 0, 1, 2}) {
    send_fragment(subscription, 0, image, index);
  }
  receive_until_quiet(subscription);

  ASSERT_EQ(received.size(), 1u);
  EXPECT_EQ(received[0].pixels, image.pixels);
  EXPECT_EQ(subscription.corrupted(), 0u);
}

// The checksum is right in every case, so nothing but the check of that one field keeps the
// datagram from being delivered.
TEST(UdpSubscriptionTest, RejectsADatagramThatDoesNotFitTheMessageType) {
  std::vector<int> received;
  UdpSubscription subscription = subscribe(received);
  subscription.accept_only(1);

  DatagramHeader another_type = pose_header(0, 10);
  another_type.type_fingerprint = message_type<float>().fingerprint;
  send(subscription, another_type, 10);
  DatagramHeader another_size = pose_header(1, 10);
  another_size.message_size = 2 * sizeof(int);
  send(subscription, another_size, 10);
  DatagramHeader another_count = pose_header(2, 10);
  another_count.fragment_count = 2;
  send(subscription, another_count, 10);
  send(subscription, pose_header(3, 10), 10, /*extra_bytes=*/1);
  receive_until_quiet(subscription);

  EXPECT_TRUE(received.empty());
  EXPECT_EQ(subscription.rejected(), 4u);
  EXPECT_EQ(subscription.corrupted(), 0u);
}

}  // namespace
}  // namespace rtbus::detail
