// What share of the messages sent over UDP arrives, by message size.
//
//   rtbus_delivery <loss percent>
//
// The loss is the one the network is set to, so the share can be put beside the one the loss
// alone would leave: (1 - p)^n for a message of n fragments. Run it through delivery.sh, which
// sets the loss up.

#include <poll.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/datagram_header.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/udp_publisher.hpp"
#include "rtbus/detail/udp_subscription.hpp"

namespace {

using namespace rtbus::detail;

const std::string loopback = "127.0.0.1";

struct Case {
  std::size_t size;
  int messages;
  int per_second;
};

// Slower for larger messages, as sensors are: a camera sends 30 frames a second, not 1000.
constexpr std::size_t kKiB = 1024;
constexpr Case kCases[] = {
    {64, 5000, 1000},       {4 * kKiB, 5000, 1000}, {16 * kKiB, 2500, 500},
    {64 * kKiB, 1000, 200}, {256 * kKiB, 500, 100}, {1024 * kKiB, 300, 30},
};

// Datagrams this network namespace's sockets had no room for, since it was created.
long receive_buffer_drops() {
  std::ifstream snmp("/proc/self/net/snmp");
  std::string names;
  std::string values;
  std::string line;
  while (std::getline(snmp, line)) {
    if (line.rfind("Udp:", 0) == 0) {
      (names.empty() ? names : values) = line;
    }
  }
  std::istringstream name_stream(names);
  std::istringstream value_stream(values);
  std::string name;
  std::string value;
  while (name_stream >> name && value_stream >> value) {
    if (name == "RcvbufErrors") {
      return std::stol(value);
    }
  }
  return 0;
}

void run(const Case& test, double loss) {
  const MessageType type{0x64656c6976657279, test.size};
  std::atomic<int> delivered{0};
  UdpSubscription subscription("delivery", type, {"239.255.77.77", 0}, loopback,
                               [&delivered](const void*) { ++delivered; });
  UdpPublisher publisher("delivery", type, subscription.local_endpoint(), loopback);
  subscription.accept_only(publisher.id());
  const long drops_before = receive_buffer_drops();

  // Receives the way a Subscriber's UDP thread does.
  std::atomic<bool> stop{false};
  std::thread receiver([&] {
    pollfd entry{subscription.fd(), POLLIN, 0};
    while (!stop) {
      if (::poll(&entry, 1, /*timeout_ms=*/50) == 1) {
        subscription.receive_available();
      }
    }
  });

  const std::vector<std::uint8_t> message(test.size, 7);
  auto next = std::chrono::steady_clock::now();
  for (int i = 0; i < test.messages; ++i) {
    publisher.publish(message.data(), message.size());
    next += std::chrono::nanoseconds{1'000'000'000 / test.per_second};
    std::this_thread::sleep_until(next);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds{200});
  stop = true;
  receiver.join();

  const int fragments = fragments_for(test.size);
  std::printf(
      "%8zu %10d %6d %6d %10.1f%% %8.1f%% %8llu %14ld\n", test.size, fragments, test.per_second,
      test.messages, 100.0 * delivered / test.messages, 100.0 * std::pow(1 - loss / 100, fragments),
      static_cast<unsigned long long>(publisher.unsent()), receive_buffer_drops() - drops_before);
  std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const double loss = argc > 1 ? std::atof(argv[1]) : 0;
    std::printf("loss %g%%\n", loss);
    std::printf("%8s %10s %6s %6s %11s %9s %8s %14s\n", "bytes", "fragments", "per s", "sent",
                "delivered", "formula", "unsent", "no room (dgr)");
    for (const Case& test : kCases) {
      run(test, loss);
    }
  } catch (const std::exception& error) {
    std::fprintf(stderr, "rtbus_delivery: %s\n", error.what());
    return 1;
  }
}
