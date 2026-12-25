// Receives talker's poses and frames, and once a second prints, for each, how many arrived, how
// many are missing by the numbers inside them, and how many the library says were lost or
// corrupted, until it is killed. The missing ones are counted without the library's help, to
// check lost() against. So are the damaged frames, those delivered with a wrong pixel: there
// must be none.
// The count makes sense for one talker: a second one starts its numbers over.
//
//   listener [interface address]
//
// The address is that of the network interface to receive on; without it, 127.0.0.1.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <mutex>
#include <thread>

#include "messages.hpp"
#include "rtbus/node.hpp"

namespace {

// Counts the messages of one topic that arrive, on the subscriber's thread, while main() reads the
// counts.
class Tally {
 public:
  void add(std::uint32_t sequence) {
    const std::lock_guard<std::mutex> lock(mutex_);
    if (received_ == 0) {
      first_ = sequence;
    }
    last_ = sequence;
    ++received_;
  }

  [[nodiscard]] std::int64_t received() const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return received_;
  }

  // Those sent from the first message received to the last, less those received.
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

// Prints everything but the end of the line.
template <typename T>
void print(const char* name, const Tally& tally, const rtbus::Subscriber<T>& subscriber) {
  std::cout << name << "   received " << tally.received() << "   missing " << tally.missing()
            << "   lost " << subscriber.lost() << "   corrupted " << subscriber.corrupted();
}

}  // namespace

int main(int argc, char** argv) {
  try {
    rtbus::NodeOptions options;
    if (argc > 1) {
      options.interface_address = argv[1];
    }
    rtbus::Node node("listener", options);
    Tally pose_tally;
    Tally frame_tally;
    std::atomic<std::uint64_t> damaged{0};
    const rtbus::Subscriber<Pose> poses = node.subscribe<Pose>(
        kPoseTopic, [&pose_tally](const Pose& pose) { pose_tally.add(pose.sequence); });
    const rtbus::Subscriber<Frame> frames =
        node.subscribe<Frame>(kFrameTopic, [&frame_tally, &damaged](const Frame& frame) {
          frame_tally.add(frame.sequence);
          if (!is_intact(frame)) {
            ++damaged;
          }
        });

    for (;;) {
      std::this_thread::sleep_for(std::chrono::seconds{1});
      print("poses ", pose_tally, poses);
      std::cout << '\n';
      print("frames", frame_tally, frames);
      // Flushed: into a pipe or a container's log, a line would otherwise wait in the buffer.
      std::cout << "   damaged " << damaged << '\n' << std::flush;
    }
  } catch (const std::exception& error) {
    std::cerr << "listener: " << error.what() << '\n';
    return 1;
  }
}
