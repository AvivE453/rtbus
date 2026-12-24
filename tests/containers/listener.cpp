// Receives talker's poses, and once a second prints how many arrived and how many the network
// lost or damaged, until it is killed.
//
//   listener [interface address]
//
// The address is that of the network interface to receive on; without it, 127.0.0.1.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <thread>

#include "pose.hpp"
#include "rtbus/node.hpp"

int main(int argc, char** argv) {
  try {
    rtbus::NodeOptions options;
    if (argc > 1) {
      options.interface_address = argv[1];
    }
    rtbus::Node node("listener", options);
    std::atomic<std::uint64_t> received{0};
    const rtbus::Subscriber<Pose> subscriber =
        node.subscribe<Pose>(kTopic, [&received](const Pose&) { ++received; });

    for (;;) {
      std::this_thread::sleep_for(std::chrono::seconds{1});
      // Flushed: into a pipe or a container's log, a line would otherwise wait in the buffer.
      std::cout << "received " << received << "   lost " << subscriber.lost() << "   corrupted "
                << subscriber.corrupted() << '\n'
                << std::flush;
    }
  } catch (const std::exception& error) {
    std::cerr << "listener: " << error.what() << '\n';
    return 1;
  }
}
