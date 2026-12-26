#include "rtbus/detail/udp_socket.hpp"

#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <fstream>
#include <stdexcept>
#include <string>

namespace rtbus::detail {
namespace {

const Endpoint any_loopback_port{"127.0.0.1", 0};

// The socket never blocks, so a test that expects a datagram waits for it here.
bool wait_readable(const UdpSocket& socket) {
  pollfd entry{socket.fd(), POLLIN, 0};
  return ::poll(&entry, 1, /*timeout_ms=*/1000) == 1;
}

std::string receive_text(const UdpSocket& socket) {
  if (!wait_readable(socket)) {
    return "<nothing arrived>";
  }
  std::array<char, 64> buffer{};
  const std::optional<std::size_t> size = socket.receive(buffer.data(), buffer.size());
  return size ? std::string(buffer.data(), *size) : "<nothing to receive>";
}

TEST(UdpSocketTest, KernelPicksAFreePortForPortZero) {
  const auto socket = UdpSocket::bind(any_loopback_port);

  EXPECT_EQ(socket.local_endpoint().address, "127.0.0.1");
  EXPECT_NE(socket.local_endpoint().port, 0);
}

TEST(UdpSocketTest, DatagramArrivesWhole) {
  const auto receiver = UdpSocket::bind(any_loopback_port);
  const auto sender = UdpSocket::bind(any_loopback_port);
  const std::string message = "hello";

  ASSERT_TRUE(sender.send_to(message.data(), message.size(), receiver.local_endpoint()));

  EXPECT_EQ(receive_text(receiver), "hello");
}

// Unlike a TCP stream, each send is received as its own datagram, never merged or split.
TEST(UdpSocketTest, DatagramsKeepTheirBoundaries) {
  const auto receiver = UdpSocket::bind(any_loopback_port);
  const auto sender = UdpSocket::bind(any_loopback_port);

  ASSERT_TRUE(sender.send_to("ab", 2, receiver.local_endpoint()));
  ASSERT_TRUE(sender.send_to("cde", 3, receiver.local_endpoint()));

  EXPECT_EQ(receive_text(receiver), "ab");
  EXPECT_EQ(receive_text(receiver), "cde");
}

// Linux cuts the size asked for, 2 MB, to rmem_max, and doubles it.
TEST(UdpSocketTest, AGroupSocketHasAsMuchRoomForDatagramsAsTheHostAllows) {
  int most_allowed = 0;
  ASSERT_TRUE(std::ifstream("/proc/sys/net/core/rmem_max") >> most_allowed);
  const auto socket = UdpSocket::join({"239.255.0.1", 0}, "127.0.0.1");

  int size = 0;
  socklen_t length = sizeof(size);
  ASSERT_EQ(::getsockopt(socket.fd(), SOL_SOCKET, SO_RCVBUF, &size, &length), 0);

  EXPECT_EQ(size, 2 * std::min(most_allowed, 2 * 1024 * 1024));
}

TEST(UdpSocketTest, ReceiveReturnsNothingWhenNoDatagramWaits) {
  const auto socket = UdpSocket::bind(any_loopback_port);
  std::array<char, 64> buffer{};

  EXPECT_FALSE(socket.receive(buffer.data(), buffer.size()));
}

// Broadcast needs SO_BROADCAST, which rtbus never sets, so the kernel refuses it (EACCES):
// an error other than a full send queue, which used to throw.
TEST(UdpSocketTest, ADatagramTheKernelRefusesIsReportedAsNotSent) {
  const auto sender = UdpSocket::bind(any_loopback_port);

  EXPECT_FALSE(sender.send_to("hello", 5, {"255.255.255.255", 9}));
}

TEST(UdpSocketTest, RejectsAnAddressThatIsNotIpv4) {
  EXPECT_THROW(static_cast<void>(UdpSocket::bind({"localhost", 0})), std::invalid_argument);
}

const std::string loopback = "127.0.0.1";

TEST(UdpSocketTest, EveryMemberOfAGroupReceivesItsOwnCopy) {
  // Port 0 for the first member only: the others join on the port the kernel picked for it.
  const auto first = UdpSocket::join({"239.255.0.1", 0}, loopback);
  const Endpoint group = first.local_endpoint();
  const auto second = UdpSocket::join(group, loopback);
  const auto sender = UdpSocket::multicast_sender(loopback);

  ASSERT_TRUE(sender.send_to("hello", 5, group));

  EXPECT_EQ(receive_text(first), "hello");
  EXPECT_EQ(receive_text(second), "hello");
}

TEST(UdpSocketTest, MemberReceivesNothingSentToAnotherGroupOnTheSamePort) {
  const auto member = UdpSocket::join({"239.255.0.1", 0}, loopback);
  const Endpoint other_group{"239.255.0.2", member.local_endpoint().port};
  const auto other_member = UdpSocket::join(other_group, loopback);
  const auto sender = UdpSocket::multicast_sender(loopback);

  ASSERT_TRUE(sender.send_to("hello", 5, other_group));

  // Both members' copies are queued in the same pass, so once one has arrived, a copy for
  // the other would already be waiting.
  EXPECT_EQ(receive_text(other_member), "hello");
  std::array<char, 64> buffer{};
  EXPECT_FALSE(member.receive(buffer.data(), buffer.size()));
}

}  // namespace
}  // namespace rtbus::detail
