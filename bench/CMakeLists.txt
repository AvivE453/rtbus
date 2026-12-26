include(FetchContent)

# CMake 3.24 and later warn without this option, and earlier versions fail on it.
if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.24)
  set(extract_timestamp DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
endif()
FetchContent_Declare(benchmark
  URL https://github.com/google/benchmark/archive/refs/tags/v1.9.1.tar.gz
  URL_HASH SHA256=32131c08ee31eeff2c8968d7e874f3cb648034377dfc32a4c377fa8796d84981
  ${extract_timestamp}
)
set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_WERROR OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(benchmark)

# End-to-end latency between two processes: rtbus against a Unix domain socket.
add_executable(rtbus_latency latency.cpp)
target_link_libraries(rtbus_latency PRIVATE rtbus::rtbus rtbus_warnings)

# The cost of each step on the publish path, one thread, no wake-ups.
add_executable(rtbus_micro micro.cpp)
target_link_libraries(rtbus_micro PRIVATE rtbus::rtbus rtbus_warnings benchmark::benchmark_main)

# What share of the messages sent over UDP arrives: run it through delivery.sh.
add_executable(rtbus_delivery delivery.cpp)
target_link_libraries(rtbus_delivery PRIVATE rtbus::rtbus rtbus_warnings)

# What discovery costs, and how steady it is, with many publishers and subscribers around.
add_executable(rtbus_discovery discovery.cpp)
target_link_libraries(rtbus_discovery PRIVATE rtbus::rtbus rtbus_warnings)
