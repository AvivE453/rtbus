#include "rtbus/detail/udp_socket.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cerrno>
#include <stdexcept>
#include <system_error>

namespace rtbus::detail {
namespace {

[[noreturn]] void throw_errno(const std::string& what) {
  throw std::system_error(errno, std::generic_category(), what);
}

sockaddr_in to_sockaddr(const Endpoint& endpoint) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(endpoint.port);
  if (::inet_pton(AF_INET, endpoint.address.c_str(), &address.sin_addr) != 1) {
    throw std::invalid_argument("rtbus: not an IPv4 address: " + endpoint.address);
  }
  return address;
}

}  // namespace

UdpSocket UdpSocket::bind(const Endpoint& local) {
  FileDescriptor fd(::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0));
  if (!fd.valid()) {
    throw_errno("socket");
  }
  const sockaddr_in address = to_sockaddr(local);
  if (::bind(fd.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
    throw_errno("bind(" + local.address + ":" + std::to_string(local.port) + ")");
  }
  return UdpSocket(std::move(fd));
}

void UdpSocket::send_to(const void* data, std::size_t size, const Endpoint& to) const {
  const sockaddr_in address = to_sockaddr(to);
  if (::sendto(fd_.get(), data, size, 0, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) < 0) {
    throw_errno("sendto(" + to.address + ":" + std::to_string(to.port) + ")");
  }
}

std::optional<std::size_t> UdpSocket::receive(void* buffer, std::size_t capacity) const {
  const ssize_t received = ::recv(fd_.get(), buffer, capacity, 0);
  if (received < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return std::nullopt;
    }
    throw_errno("recv");
  }
  return static_cast<std::size_t>(received);
}

Endpoint UdpSocket::local_endpoint() const {
  sockaddr_in address{};
  socklen_t length = sizeof(address);
  if (::getsockname(fd_.get(), reinterpret_cast<sockaddr*>(&address), &length) != 0) {
    throw_errno("getsockname");
  }
  char text[INET_ADDRSTRLEN];
  ::inet_ntop(AF_INET, &address.sin_addr, text, sizeof(text));
  return Endpoint{text, ntohs(address.sin_port)};
}

}  // namespace rtbus::detail
