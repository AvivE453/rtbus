// How busy one Node's discovery thread is, by how many publishers and subscribers it hears.
//
//   rtbus_discovery
//
// One real Discovery, with five participants of its own, and a sender that plays every other
// Node: five participants each, all announced once a period, each Node at its own moment.

#include "rtbus/detail/discovery.hpp"

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <exception>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/udp_socket.hpp"

namespace {

using namespace rtbus::detail;
using Clock = std::chrono::steady_clock;

const std::string loopback = "127.0.0.1";
constexpr int kPerNode = 5;
constexpr int kWarmUpRounds = 5;
constexpr int kMeasuredRounds = 20;

// Every topic has two participants. The measured Node, which is the first, shares each of its
// topics with the second Node.
std::uint64_t topic_of(int participant) {
  return static_cast<std::uint64_t>(participant < 2 * kPerNode ? participant % kPerNode
                                                               : participant / 2);
}

Announcement alive(int participant) {
  Announcement announcement;
  announcement.role = participant % 2 == 0 ? Role::kPublisher : Role::kSubscriber;
  announcement.id = static_cast<std::uint64_t>(participant) + 1;
  announcement.topic_id = topic_of(participant);
  announcement.type_fingerprint = 1;
  announcement.shm_domain = 1;
  announcement.lease_ms = static_cast<std::uint32_t>(kAnnouncementLease.count());
  return announcement;
}

std::chrono::nanoseconds cpu_time(clockid_t clock) {
  timespec time{};
  if (::clock_gettime(clock, &time) != 0) {
    throw std::system_error(errno, std::generic_category(), "clock_gettime");
  }
  return std::chrono::seconds{time.tv_sec} + std::chrono::nanoseconds{time.tv_nsec};
}

// The process has two threads, this one and the discovery thread.
std::chrono::nanoseconds discovery_cpu_time() {
  return cpu_time(CLOCK_PROCESS_CPUTIME_ID) - cpu_time(CLOCK_THREAD_CPUTIME_ID);
}

// Announces every participant but the measured Node's own, `rounds` times, a period apart.
void play_the_other_nodes(const UdpSocket& sender, const Endpoint& group, int participants,
                          int rounds) {
  const int nodes = participants / kPerNode - 1;
  const auto between_nodes = std::chrono::nanoseconds{kAnnouncementPeriod} / nodes;
  Clock::time_point next = Clock::now();
  for (int i = 0; i < rounds * nodes; ++i) {
    const int first = (1 + i % nodes) * kPerNode;
    for (int participant = first; participant < first + kPerNode; ++participant) {
      std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
      encode(alive(participant), bytes.data());
      static_cast<void>(sender.send_to(bytes.data(), bytes.size(), group));
    }
    next += between_nodes;
    std::this_thread::sleep_until(next);
  }
}

void run(int participants) {
  std::atomic<int> heard_from_the_second_node{0};
  Discovery discovery({kDiscoveryAddress, 0}, loopback);
  std::vector<std::uint64_t> watches;
  for (int own = 0; own < kPerNode; ++own) {
    watches.push_back(discovery.watch(
        topic_of(own), [&](const std::vector<Announcement>&, const Announcement* heard) {
          if (heard != nullptr && heard->id > kPerNode) {
            ++heard_from_the_second_node;
          }
        }));
    discovery.announce(alive(own));
  }
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  play_the_other_nodes(sender, discovery.group(), participants, kWarmUpRounds);

  heard_from_the_second_node = 0;
  const Clock::time_point start = Clock::now();
  const std::chrono::nanoseconds cpu_before = discovery_cpu_time();
  play_the_other_nodes(sender, discovery.group(), participants, kMeasuredRounds);
  const std::chrono::duration<double> busy = discovery_cpu_time() - cpu_before;
  const std::chrono::duration<double> elapsed = Clock::now() - start;

  for (const std::uint64_t watch : watches) {
    discovery.unwatch(watch);
  }
  // The second Node stands for all of them: the socket drops announcements whoever sent them.
  std::printf("%12d %9.1f%% %18.1f %11.1f%%\n", participants, 100 * busy / elapsed,
              busy.count() * 1e6 / (participants * kMeasuredRounds),
              100.0 * heard_from_the_second_node / (kPerNode * kMeasuredRounds));
  std::fflush(stdout);
}

}  // namespace

int main() {
  try {
    std::printf("%12s %10s %18s %12s\n", "participants", "busy", "us/announcement", "heard");
    for (const int participants : {10, 100, 1000, 5000}) {
      run(participants);
    }
  } catch (const std::exception& error) {
    std::fprintf(stderr, "rtbus_discovery: %s\n", error.what());
    return 1;
  }
}
