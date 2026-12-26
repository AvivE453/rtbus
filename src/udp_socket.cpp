#include "rtbus/detail/udp_socket.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cerrno>
#include <stdexcept>
#include <system_error>

namespace rtbus::detail {
namespace {

// A message of many fragments arrives in one burst, and those that find the receive buffer full
// are lost. Linux doubles the size asked for, to allow for its own bookkeeping, and 4 MB holds a
// 1 MB message with room to spare. It is a limit, not memory set aside.
constexpr int kReceiveBufferRequest = 2 * 1024 * 1024;

[[noreturn]] void throw_errno(const std::string& what) {
  throw std::system_error(errno, std::generic_category(), what);
}

in_addr to_in_addr(const std::string& text) {
  in_addr address{};
  if (::inet_pton(AF_INET, text.c_str(), &address) != 1) {
    throw std::invalid_argument("rtbus: not an IPv4 address: " + text);
  }
  return address;
}

sockaddr_in to_sockaddr(const Endpoint& endpoint) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(endpoint.port);
  address.sin_addr = to_in_addr(endpoint.address);
  return address;
}

FileDescriptor open_socket() {
  FileDescriptor fd(::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0));
  if (!fd.valid()) {
    throw_errno("socket");
  }
  return fd;
}

void bind_to(const FileDescriptor& fd, const Endpoint& local) {
  const sockaddr_in address = to_sockaddr(local);
  if (::bind(fd.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
    throw_errno("bind(" + local.address + ":" + std::to_string(local.port) + ")");
  }
}

}  // namespace

UdpSocket UdpSocket::bind(const Endpoint& local) {
  FileDescriptor fd = open_socket();
  bind_to(fd, local);
  return UdpSocket(std::move(fd));
}

UdpSocket UdpSocket::join(const Endpoint& group, const std::string& interface_address) {
  FileDescriptor fd = open_socket();
  const int reuse = 1;
  if (::setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
    throw_errno("setsockopt(SO_REUSEADDR)");
  }
  // Asking for more than net.core.rmem_max is no error: Linux gives as much as it allows.
  if (::setsockopt(fd.get(), SOL_SOCKET, SO_RCVBUF, &kReceiveBufferRequest,
                   sizeof(kReceiveBufferRequest)) != 0) {
    throw_errno("setsockopt(SO_RCVBUF)");
  }
  // Bound to the group's address, not to any address, the socket receives only this group's
  // datagrams for the port, even if other groups on the same port are joined on this host.
  bind_to(fd, group);
  ip_mreq membership{};
  membership.imr_multiaddr = to_in_addr(group.address);
  membership.imr_interface = to_in_addr(interface_address);
  if (::setsockopt(fd.get(), IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership, sizeof(membership)) != 0) {
    throw_errno("setsockopt(IP_ADD_MEMBERSHIP, " + group.address + ")");
  }
  return UdpSocket(std::move(fd));
}

UdpSocket UdpSocket::multicast_sender(const std::string& interface_address) {
  FileDescriptor fd = open_socket();
  const in_addr out = to_in_addr(interface_address);
  if (::setsockopt(fd.get(), IPPROTO_IP, IP_MULTICAST_IF, &out, sizeof(out)) != 0) {
    throw_errno("setsockopt(IP_MULTICAST_IF, " + interface_address + ")");
  }
  // On by default in Linux; set explicitly because members on this host depend on it.
  const int loop = 1;
  if (::setsockopt(fd.get(), IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop)) != 0) {
    throw_errno("setsockopt(IP_MULTICAST_LOOP)");
  }
  return UdpSocket(std::move(fd));
}

bool UdpSocket::send_to(const void* data, std::size_t size, const Endpoint& to) const {
  const sockaddr_in address = to_sockaddr(to);
  return ::sendto(fd_.get(), data, size, 0, reinterpret_cast<const sockaddr*>(&address),
                  sizeof(address)) >= 0;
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
