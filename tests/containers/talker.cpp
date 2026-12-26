// Publishes a Pose and a Frame 100 times a second until it is killed.
//
//   talker [interface address]
//
// The address is that of the network interface to send on; without it, 127.0.0.1.

#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <thread>

#include "messages.hpp"
#include "rtbus/node.hpp"

int main(int argc, char** argv) {
  try {
    rtbus::NodeOptions options;
    if (argc > 1) {
      options.interface_address = argv[1];
    }
    rtbus::Node node("talker", options);
    rtbus::Publisher<Pose> poses = node.advertise<Pose>(kPoseTopic);
    rtbus::Publisher<Frame> frames = node.advertise<Frame>(kFrameTopic);
    std::cout << "publishing on " << options.interface_address << '\n' << std::flush;

    // Plays a sensor, which measures at a steady rate: without the sleep, the loop would publish
    // as fast as it can, more than a listener can take. Sleeping until a set time, not for a set
    // time, keeps the time publish() takes from slowing the rate.
    Frame frame;
    auto next = std::chrono::steady_clock::now();
    for (std::uint32_t sequence = 0;; ++sequence) {
      poses.publish(Pose{1.0, 2.0, sequence});
      paint(frame, sequence);
      frames.publish(frame);
      next += std::chrono::milliseconds{10};
      std::this_thread::sleep_until(next);
    }
  } catch (const std::exception& error) {
    std::cerr << "talker: " << error.what() << '\n';
    return 1;
  }
}
