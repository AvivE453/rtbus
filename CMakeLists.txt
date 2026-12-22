cmake_minimum_required(VERSION 3.21)
project(rtbus VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Linked PRIVATE into our own targets only, so -Werror never applies to
# third-party code pulled in by FetchContent.
add_library(rtbus_warnings INTERFACE)
target_compile_options(rtbus_warnings INTERFACE -Wall -Wextra -Wpedantic -Werror)

add_library(rtbus
  src/announcement.cpp
  src/byte_lock.cpp
  src/crc32.cpp
  src/datagram_header.cpp
  src/discovery.cpp
  src/file_descriptor.cpp
  src/network_publisher.cpp
  src/network_subscription.cpp
  src/participant_table.cpp
  src/publisher_conflicts.cpp
  src/segment.cpp
  src/segment_connection.cpp
  src/sequence_tracker.cpp
  src/shared_memory_region.cpp
  src/shm_publisher.cpp
  src/shm_domain.cpp
  src/shm_subscription.cpp
  src/topic_endpoint.cpp
  src/udp_publisher.cpp
  src/udp_socket.cpp
  src/udp_subscription.cpp
  src/wake_signal.cpp
)
add_library(rtbus::rtbus ALIAS rtbus)
target_include_directories(rtbus PUBLIC include)
# librt provides shm_open on glibc < 2.34 (Ubuntu 20.04 ships 2.31). Threads is public:
# every subscriber runs a std::thread.
find_package(Threads REQUIRED)
target_link_libraries(rtbus PUBLIC Threads::Threads PRIVATE rtbus_warnings rt)

option(RTBUS_BUILD_TESTS "Build the rtbus test suite" ON)
if(RTBUS_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

# Numbers from an unoptimized or sanitized build mean nothing, so only the release preset
# turns this on.
option(RTBUS_BUILD_BENCHMARKS "Build the latency harness and the microbenchmarks" OFF)
if(RTBUS_BUILD_BENCHMARKS)
  add_subdirectory(bench)
endif()
