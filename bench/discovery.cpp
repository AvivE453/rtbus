// What discovery costs, and how steady it is, by how many publishers and subscribers
// (participants) are on the network.
//
//   rtbus_discovery load   how busy one Node's discovery thread is
//   rtbus_discovery pace   how far apart a Node's announcements really are
//
// Every Node has five participants. A few Nodes are real, each a Discovery with its thread. A
// sender plays all the others: it announces them once a period, each Node at its own moment.

#include "rtbus/detail/discovery.hpp"

#include <linux/filter.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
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

// Every topic has two participants. The first Node shares each of its topics with the second.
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

// Announces every participant but those of the first `real_nodes` Nodes, `rounds` times, a
// period apart.
void play_the_other_nodes(const UdpSocket& sender, const Endpoint& group, int real_nodes,
                          int participants, int rounds) {
  const int nodes = participants / kPerNode - real_nodes;
  const auto between_nodes = std::chrono::nanoseconds{kAnnouncementPeriod} / nodes;
  Clock::time_point next = Clock::now();
  for (int i = 0; i < rounds * nodes; ++i) {
    const int first = (real_nodes + i % nodes) * kPerNode;
    for (int participant = first; participant < first + kPerNode; ++participant) {
      std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
      encode(alive(participant), bytes.data());
      static_cast<void>(sender.send_to(bytes.data(), bytes.size(), group));
    }
    next += between_nodes;
    std::this_thread::sleep_until(next);
  }
}

void measure_load(int participants) {
  constexpr int kMeasuredRounds = 20;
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
  play_the_other_nodes(sender, discovery.group(), 1, participants, kWarmUpRounds);

  heard_from_the_second_node = 0;
  const Clock::time_point start = Clock::now();
  const std::chrono::nanoseconds cpu_before = discovery_cpu_time();
  play_the_other_nodes(sender, discovery.group(), 1, participants, kMeasuredRounds);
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

// Hears only the announcements of the first `real_nodes` Nodes: the kernel throws away the
// others before they take up room in the socket, so the observer keeps up at any load. Each
// announcement comes with the time the kernel received it, which a late observer cannot spoil.
UdpSocket observe(const Endpoint& group, int real_nodes) {
  UdpSocket socket = UdpSocket::join(group, loopback);
  // The low half of the id, after the 8-byte UDP header that the filter sees too.
  constexpr std::uint32_t kIdOffset = 8 + 7 + 4;
  const auto last_id = static_cast<std::uint32_t>(real_nodes * kPerNode);
  std::array<sock_filter, 4> code{{BPF_STMT(BPF_LD | BPF_W | BPF_ABS, kIdOffset),
                                   BPF_JUMP(BPF_JMP | BPF_JGT | BPF_K, last_id, 0, 1),
                                   BPF_STMT(BPF_RET | BPF_K, 0),
                                   BPF_STMT(BPF_RET | BPF_K, 0xFFFFFFFF)}};
  const sock_fprog filter{static_cast<unsigned short>(code.size()), code.data()};
  const int on = 1;
  if (::setsockopt(socket.fd(), SOL_SOCKET, SO_ATTACH_FILTER, &filter, sizeof(filter)) != 0 ||
      ::setsockopt(socket.fd(), SOL_SOCKET, SO_TIMESTAMPNS, &on, sizeof(on)) != 0) {
    throw std::system_error(errno, std::generic_category(), "setsockopt");
  }
  return socket;
}

struct Heard {
  std::uint64_t id;
  std::chrono::nanoseconds at;
};

std::optional<Heard> next_heard(const UdpSocket& socket) {
  std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
  alignas(cmsghdr) std::array<char, CMSG_SPACE(sizeof(timespec))> control{};
  iovec data{bytes.data(), bytes.size()};
  msghdr message{};
  message.msg_iov = &data;
  message.msg_iovlen = 1;
  message.msg_control = control.data();
  message.msg_controllen = control.size();
  const ssize_t size = ::recvmsg(socket.fd(), &message, 0);
  if (size < 0) {
    return std::nullopt;
  }
  const auto announcement = decode_announcement(bytes.data(), static_cast<std::size_t>(size));
  const cmsghdr* stamp = CMSG_FIRSTHDR(&message);
  if (!announcement || stamp == nullptr || stamp->cmsg_type != SCM_TIMESTAMPNS) {
    throw std::runtime_error("an announcement without a time");
  }
  timespec at{};
  std::memcpy(&at, CMSG_DATA(stamp), sizeof(at));
  return Heard{announcement->id,
               std::chrono::seconds{at.tv_sec} + std::chrono::nanoseconds{at.tv_nsec}};
}

// Nearest rank: the smallest value with at least that fraction of the values at or below it.
double percentile(const std::vector<double>& sorted, double fraction) {
  const auto rank =
      static_cast<std::size_t>(std::ceil(fraction * static_cast<double>(sorted.size())));
  return sorted[std::max<std::size_t>(rank, 1) - 1];
}

void measure_pace(int participants) {
  constexpr int kRealNodes = 10;
  constexpr int kMeasuredRounds = 200;
  // The first Discovery picks a free port, and the others join it there.
  std::vector<std::unique_ptr<Discovery>> nodes;
  Endpoint group{kDiscoveryAddress, 0};
  std::atomic<int> leases_run_out{0};
  std::atomic<bool> measuring{false};
  for (int node = 0; node < kRealNodes; ++node) {
    nodes.push_back(std::make_unique<Discovery>(group, loopback));
    group = nodes.back()->group();
    for (int own = node * kPerNode; own < (node + 1) * kPerNode; ++own) {
      // Never unwatched: the counters outlive the measurement, and `nodes` is cleared below.
      static_cast<void>(nodes.back()->watch(
          topic_of(own), [&](const std::vector<Announcement>&, const Announcement* heard) {
            if (measuring && heard == nullptr) {
              ++leases_run_out;
            }
          }));
      nodes.back()->announce(alive(own));
    }
  }
  const UdpSocket sender = UdpSocket::multicast_sender(loopback);
  play_the_other_nodes(sender, group, kRealNodes, participants, kWarmUpRounds);

  // One participant of each Node is enough: a Node announces all of its own together.
  std::array<std::optional<std::chrono::nanoseconds>, kRealNodes> last;
  std::vector<double> gaps_ms;
  const UdpSocket observer = observe(group, kRealNodes);
  measuring = true;
  std::thread listening([&] {
    pollfd entry{observer.fd(), POLLIN, 0};
    while (measuring) {
      ::poll(&entry, 1, /*timeout_ms=*/50);
      while (const std::optional<Heard> heard = next_heard(observer)) {
        if (heard->id % kPerNode != 1) {
          continue;
        }
        auto& previous = last[(heard->id - 1) / kPerNode];
        if (previous) {
          gaps_ms.push_back(
              std::chrono::duration<double, std::milli>(heard->at - *previous).count());
        }
        previous = heard->at;
      }
    }
  });
  play_the_other_nodes(sender, group, kRealNodes, participants, kMeasuredRounds);
  measuring = false;
  listening.join();
  nodes.clear();

  std::sort(gaps_ms.begin(), gaps_ms.end());
  std::printf("%12d %8zu %8.1f %8.1f %8.1f %8.1f %15d\n", participants, gaps_ms.size(),
              percentile(gaps_ms, 0.5), percentile(gaps_ms, 0.99), percentile(gaps_ms, 0.999),
              gaps_ms.back(), leases_run_out.load());
  std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const std::string what = argc == 2 ? argv[1] : "";
    if (what == "load") {
      std::printf("%12s %10s %18s %12s\n", "participants", "busy", "us/announcement", "heard");
      for (const int participants : {10, 100, 1000, 5000}) {
        measure_load(participants);
      }
    } else if (what == "pace") {
      std::printf("%12s %8s %8s %8s %8s %8s %15s\n", "participants", "gaps", "p50 ms", "p99 ms",
                  "p99.9 ms", "max ms", "leases run out");
      for (const int participants : {100, 1000, 5000}) {
        measure_pace(participants);
      }
    } else {
      std::fprintf(stderr, "usage: rtbus_discovery load|pace\n");
      return 2;
    }
  } catch (const std::exception& error) {
    std::fprintf(stderr, "rtbus_discovery: %s\n", error.what());
    return 1;
  }
}
