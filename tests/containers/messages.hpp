#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

// What talker sends and listener receives: a pose, which fits in one datagram, and a camera
// frame, which takes ten and arrives only if all ten do.

struct Pose {
  double x = 0;
  double y = 0;
  std::uint32_t sequence = 0;
};

struct Frame {
  std::uint32_t sequence = 0;
  std::array<std::uint8_t, 14000> pixels{};
};

inline constexpr const char* kPoseTopic = "containers.pose";
inline constexpr const char* kFrameTopic = "containers.frame";

// The pixel that belongs at `index` of frame `sequence`. Neighbouring pixels differ, and so do
// neighbouring frames, so a fragment in the wrong place, or of another frame, shows.
inline std::uint8_t expected_pixel(std::uint32_t sequence, std::size_t index) {
  return static_cast<std::uint8_t>((std::size_t{sequence} * 31 + index) % 251);
}

inline void paint(Frame& frame, std::uint32_t sequence) {
  frame.sequence = sequence;
  for (std::size_t i = 0; i < frame.pixels.size(); ++i) {
    frame.pixels[i] = expected_pixel(sequence, i);
  }
}

inline bool is_intact(const Frame& frame) {
  for (std::size_t i = 0; i < frame.pixels.size(); ++i) {
    if (frame.pixels[i] != expected_pixel(frame.sequence, i)) {
      return false;
    }
  }
  return true;
}
