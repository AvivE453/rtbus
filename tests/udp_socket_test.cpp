#include "rtbus/detail/udp_socket.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include <array>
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

  sender.send_to(message.data(), message.size(), receiver.local_endpoint());

  EXPECT_EQ(receive_text(receiver), "hello");
}

// Unlike a TCP stream, each send is received as its own datagram, never merged or split.
TEST(UdpSocketTest, DatagramsKeepTheirBoundaries) {
  const auto receiver = UdpSocket::bind(any_loopback_port);
  const auto sender = UdpSocket::bind(any_loopback_port);

  sender.send_to("ab", 2, receiver.local_endpoint());
  sender.send_to("cde", 3, receiver.local_endpoint());

  EXPECT_EQ(receive_text(receiver), "ab");
  EXPECT_EQ(receive_text(receiver), "cde");
}

TEST(UdpSocketTest, ReceiveReturnsNothingWhenNoDatagramWaits) {
  const auto socket = UdpSocket::bind(any_loopback_port);
  std::array<char, 64> buffer{};

  EXPECT_FALSE(socket.receive(buffer.data(), buffer.size()));
}

TEST(UdpSocketTest, RejectsAnAddressThatIsNotIpv4) {
  EXPECT_THROW(static_cast<void>(UdpSocket::bind({"localhost", 0})), std::invalid_argument);
}

}  // namespace
}  // namespace rtbus::detail
