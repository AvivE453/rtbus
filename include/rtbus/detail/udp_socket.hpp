#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "rtbus/file_descriptor.hpp"

namespace rtbus::detail {

// An IPv4 address, such as "127.0.0.1", and a port.
struct Endpoint {
  std::string address;
  std::uint16_t port = 0;
};

// A non-blocking UDP socket: receive() never waits, so one thread can serve many sockets.
class UdpSocket {
 public:
  // Receives datagrams sent to `local`. Port 0 lets the kernel pick a free one.
  [[nodiscard]] static UdpSocket bind(const Endpoint& local);

  // Receives datagrams sent to the multicast `group` that arrive on the network interface
  // whose address is `interface_address`. Any number of sockets, in any processes, can join
  // the same group and port, and each receives its own copy.
  [[nodiscard]] static UdpSocket join(const Endpoint& group, const std::string& interface_address);

  // Sends multicast out of the network interface whose address is `interface_address`.
  // Members on this host receive what it sends too.
  [[nodiscard]] static UdpSocket multicast_sender(const std::string& interface_address);

  // Sends one datagram. Returns false if it was not sent: the kernel's send queue is full,
  // or the kernel refuses it, such as with no route to the network. It never throws: a
  // Publisher sends after shared memory has delivered the message, and an exception would
  // tell its caller the message went nowhere.
  [[nodiscard]] bool send_to(const void* data, std::size_t size, const Endpoint& to) const;

  // Takes the next datagram, or returns nullopt if none is waiting. A datagram larger than
  // `capacity` is cut short.
  [[nodiscard]] std::optional<std::size_t> receive(void* buffer, std::size_t capacity) const;

  [[nodiscard]] Endpoint local_endpoint() const;
  [[nodiscard]] int fd() const noexcept { return fd_.get(); }

 private:
  explicit UdpSocket(FileDescriptor fd) noexcept : fd_(std::move(fd)) {}

  FileDescriptor fd_;
};

}  // namespace rtbus::detail
