#pragma once

#include <cstdint>
#include <string>

namespace rtbus {

struct NodeOptions {
  // The IPv4 address of the network interface UDP traffic goes out of and comes in on. The
  // loopback default always works, but reaches only processes on this host that share its
  // network namespace; to reach other hosts or containers, give a real interface's address.
  std::string interface_address = "127.0.0.1";
  // Nodes discover each other only on the same port, so separate systems on one network can
  // keep apart by using different ports. 7400 is the port DDS starts its own discovery at.
  std::uint16_t discovery_port = 7400;
};

}  // namespace rtbus
