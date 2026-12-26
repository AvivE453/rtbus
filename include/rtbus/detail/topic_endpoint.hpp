#pragma once

#include <string>

#include "rtbus/detail/udp_socket.hpp"

namespace rtbus::detail {

// Where a topic's datagrams go: a multicast group and a port, both worked out from the topic
// name alone, so a publisher and its subscribers reach the same place without asking each
// other. Two topics can land on the same group; each datagram carries its topic id, so a
// subscriber still drops the other topic's.
[[nodiscard]] Endpoint topic_endpoint(const std::string& topic);

}  // namespace rtbus::detail
