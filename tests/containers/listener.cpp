// Receives talker's poses, and once a second prints how many arrived, how many are missing by
// the numbers inside them, and how many the library says were lost or damaged, until it is
// killed. The missing ones are counted without the library's help, to check lost() against.
// The count makes sense for one talker: a second one starts its numbers over.
//
//   listener [interface address]
//
// The address is that of the network interface to receive on; without it, 127.0.0.1.

#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <mutex>
#include <thread>

#include "pose.hpp"
#include "rtbus/node.hpp"

namespace {

// Counts the poses that arrive, on the subscriber's thread, while main() reads the counts.
class Tally {
 public:
  void add(const Pose& pose) {
    const std::lock_guard<std::mutex> lock(mutex_);
    if (received_ == 0) {
      first_ = pose.sequence;
    }
    last_ = pose.sequence;
    ++received_;
  }

  [[nodiscard]] std::int64_t received() const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return received_;
  }

  // Those sent from the first pose received to the last, less those received.
  [[nodiscard]] std::int64_t missing() const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return received_ == 0 ? 0 : last_ - first_ + 1 - received_;
  }

 private:
  mutable std::mutex mutex_;
  std::int64_t first_ = 0;
  std::int64_t last_ = 0;
  std::int64_t received_ = 0;
};

}  // namespace

int main(int argc, char** argv) {
  try {
    rtbus::NodeOptions options;
    if (argc > 1) {
      options.interface_address = argv[1];
    }
    rtbus::Node node("listener", options);
    Tally tally;
    const rtbus::Subscriber<Pose> subscriber =
        node.subscribe<Pose>(kTopic, [&tally](const Pose& pose) { tally.add(pose); });

    for (;;) {
      std::this_thread::sleep_for(std::chrono::seconds{1});
      // Flushed: into a pipe or a container's log, a line would otherwise wait in the buffer.
      std::cout << "received " << tally.received() << "   missing " << tally.missing() << "   lost "
                << subscriber.lost() << "   corrupted " << subscriber.corrupted() << '\n'
                << std::flush;
    }
  } catch (const std::exception& error) {
    std::cerr << "listener: " << error.what() << '\n';
    return 1;
  }
}
