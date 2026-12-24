#pragma once

#include <cstdint>

// What talker sends and listener receives.
struct Pose {
  double x = 0;
  double y = 0;
  std::uint32_t sequence = 0;
};

inline constexpr const char* kTopic = "containers.pose";
