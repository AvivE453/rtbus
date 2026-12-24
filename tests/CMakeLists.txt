include(FetchContent)

# CMake 3.24 and later warn without this option, and earlier versions fail on it.
if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.24)
  set(extract_timestamp DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
endif()
FetchContent_Declare(googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
  URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
  ${extract_timestamp}
)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

include(GoogleTest)

add_executable(rtbus_tests
  announcement_test.cpp
  byte_lock_test.cpp
  chunk_pool_test.cpp
  crc32_test.cpp
  datagram_header_test.cpp
  discovery_test.cpp
  file_descriptor_test.cpp
  index_ring_test.cpp
  message_type_test.cpp
  node_network_test.cpp
  node_test.cpp
  participant_table_test.cpp
  publisher_conflicts_test.cpp
  segment_test.cpp
  sequence_tracker_test.cpp
  shared_memory_region_test.cpp
  shm_domain_test.cpp
  shm_transport_test.cpp
  subscriber_network_test.cpp
  topic_endpoint_test.cpp
  two_domains_test.cpp
  udp_publisher_test.cpp
  udp_socket_test.cpp
  udp_subscription_test.cpp
  wake_signal_test.cpp
)
target_link_libraries(rtbus_tests PRIVATE rtbus::rtbus rtbus_warnings GTest::gtest_main)
# A test that deadlocks fails after 30 s instead of hanging the run.
gtest_discover_tests(rtbus_tests PROPERTIES TIMEOUT 30)

# A randomized soak test: see the header of stress.cpp. ctest runs a short version; run it
# for ten minutes under tsan by hand before merging transport changes.
add_executable(rtbus_stress stress.cpp)
target_link_libraries(rtbus_stress PRIVATE rtbus::rtbus rtbus_warnings)
add_test(NAME Stress.Short COMMAND rtbus_stress 5)
set_tests_properties(Stress.Short PROPERTIES TIMEOUT 60)

# Two ordinary programs, to be run in two containers: see the header of each.
add_executable(talker containers/talker.cpp)
target_link_libraries(talker PRIVATE rtbus::rtbus rtbus_warnings)
add_executable(listener containers/listener.cpp)
target_link_libraries(listener PRIVATE rtbus::rtbus rtbus_warnings)
