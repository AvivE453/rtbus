// What discovery costs, and how steady it is, by how many publishers and subscribers
// (participants) are on the network.
//
//   rtbus_discovery load   how busy one Node's discovery thread is
//   rtbus_discovery pace   how far apart a Node's announcements really are
//   rtbus_discovery join   how soon a new Node knows everyone, when they all answer it at once
//   rtbus_discovery start  how soon many Nodes that start together know each other
//
// Every Node has five participants. In `load` and `pace` a few Nodes are real, each a Discovery
// with its thread, and a sender plays all the others: it announces them once a period, each Node
// at its own moment. In `join` one Node is real, and four threads answer it for the others. In
// `start` all of them are real.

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
#include <set>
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

// One topic for everyone (in `join`, everyone but the new Node), so asking who is on it counts
// them all.
constexpr std::uint64_t kEveryonesTopic = 1'000'000;

Announcement alive(int participant, std::uint64_t topic) {
  Announcement announcement;
  announcement.role = participant % 2 == 0 ? Role::kPublisher : Role::kSubscriber;
  announcement.id = static_cast<std::uint64_t>(participant) + 1;
  announcement.topic_id = topic;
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

Announcement alive(int participant) { return alive(participant, topic_of(participant)); }

void send(const UdpSocket& sender, const Endpoint& group, const Announcement& announcement) {
  std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
  encode(announcement, bytes.data());
  static_cast<void>(sender.send_to(bytes.data(), bytes.size(), group));
}

// Announces every participant but those of the first `real_nodes` Nodes, `rounds` times, a
// period apart. All on `topic`, or if none is given each on its own topic_of().
void play_the_other_nodes(const UdpSocket& sender, const Endpoint& group, int real_nodes,
                          int participants, int rounds,
                          std::optional<std::uint64_t> topic = std::nullopt) {
  const int nodes = participants / kPerNode - real_nodes;
  const auto between_nodes = std::chrono::nanoseconds{kAnnouncementPeriod} / nodes;
  Clock::time_point next = Clock::now();
  for (int i = 0; i < rounds * nodes; ++i) {
    const int first = (real_nodes + i % nodes) * kPerNode;
    for (int participant = first; participant < first + kPerNode; ++participant) {
      send(sender, group, alive(participant, topic.value_or(topic_of(participant))));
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

// Answers a newcomer as the Nodes with participants [first, last) would: with all of them, when
// it hears one it does not know, but not twice within kAnswerGap.
class Answering {
 public:
  Answering(const Endpoint& group, int first, int last)
      : newcomer_(observe(group, 1)), thread_([this, group, first, last] {
          const UdpSocket sender = UdpSocket::multicast_sender(loopback);
          std::set<std::uint64_t> known;
          pollfd entry{newcomer_.fd(), POLLIN, 0};
          bool someone_new = false;
          Clock::time_point may_answer_at = Clock::now();
          while (!stop_) {
            ::poll(&entry, 1, /*timeout_ms=*/someone_new ? 1 : 10);
            while (const std::optional<Heard> heard = next_heard(newcomer_)) {
              someone_new = known.insert(heard->id).second || someone_new;
            }
            if (!someone_new || Clock::now() < may_answer_at) {
              continue;
            }
            for (int participant = first; participant < last; ++participant) {
              send(sender, group, alive(participant, kEveryonesTopic));
            }
            ++answers_;
            someone_new = false;
            may_answer_at = Clock::now() + kAnswerGap;
          }
        }) {}
  ~Answering() {
    stop_ = true;
    thread_.join();
  }
  Answering(const Answering&) = delete;
  Answering& operator=(const Answering&) = delete;

  [[nodiscard]] int answers() const { return answers_; }

 private:
  UdpSocket newcomer_;
  std::atomic<bool> stop_{false};
  std::atomic<int> answers_{0};
  std::thread thread_;
};

// How many participants on kEveryonesTopic the Node knows right now.
std::size_t known_to(Discovery& discovery) {
  std::size_t known = 0;
  discovery.unwatch(discovery.watch(
      kEveryonesTopic,
      [&](const std::vector<Announcement>& alive, const Announcement*) { known = alive.size(); }));
  return known;
}

struct Joining {
  double known_from_answers;  // the share of the others
  double answers;             // rounds of answers from each Node
  double everyone_known_ms;
};

// One Node joins `participants` - 5 others. Without `periodic`, nobody announces but in answer.
Joining join(int participants, bool periodic) {
  // A port the kernel found free, so the others can be there before the newcomer.
  const Endpoint group{kDiscoveryAddress,
                       UdpSocket::join({kDiscoveryAddress, 0}, loopback).local_endpoint().port};
  const int others = participants - kPerNode;

  // Four threads: one alone could not send as fast as answers from many machines arrive.
  constexpr int kThreads = 4;
  const int share = participants / kPerNode / kThreads * kPerNode;
  std::vector<std::unique_ptr<Answering>> answering;
  answering.reserve(kThreads);
  for (int i = 0; i < kThreads; ++i) {
    answering.push_back(std::make_unique<Answering>(
        group, std::max(i * share, kPerNode), i == kThreads - 1 ? participants : (i + 1) * share));
  }
  std::thread announcing([&] {
    if (periodic) {
      play_the_other_nodes(UdpSocket::multicast_sender(loopback), group, 1, participants, 4,
                           kEveryonesTopic);
    }
  });
  std::this_thread::sleep_for(kAnnouncementPeriod);

  Joining joining{};
  const Clock::time_point start = Clock::now();
  Discovery newcomer(group, loopback);
  for (int own = 0; own < kPerNode; ++own) {
    static_cast<void>(newcomer.watch(topic_of(own),
                                     [](const std::vector<Announcement>&, const Announcement*) {}));
    newcomer.announce(alive(own));
  }
  std::size_t known = 0;
  while (known < static_cast<std::size_t>(others) &&
         Clock::now() - start < (periodic ? 3 : 1) * kAnnouncementPeriod) {
    std::this_thread::sleep_for(std::chrono::microseconds{500});
    known = known_to(newcomer);
  }
  joining.everyone_known_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - start).count();
  joining.known_from_answers = static_cast<double>(known) / others;
  announcing.join();
  for (const auto& some : answering) {
    joining.answers += static_cast<double>(some->answers()) / kThreads;
  }
  return joining;
}

void measure_join(int participants) {
  constexpr int kTimesAnswersOnly = 50;
  constexpr int kTimes = 30;
  std::vector<double> known;
  double answers = 0;
  for (int i = 0; i < kTimesAnswersOnly; ++i) {
    const Joining joining = join(participants, /*periodic=*/false);
    known.push_back(joining.known_from_answers);
    answers += joining.answers / kTimesAnswersOnly;
  }
  std::vector<double> took_ms;
  took_ms.reserve(kTimes);
  for (int i = 0; i < kTimes; ++i) {
    took_ms.push_back(join(participants, /*periodic=*/true).everyone_known_ms);
  }
  const auto missed_some =
      std::count_if(known.begin(), known.end(), [](double share) { return share < 1; });
  std::sort(known.begin(), known.end());
  std::sort(took_ms.begin(), took_ms.end());
  std::printf("%12d %8.1f %8td of %d %11.1f%% %14.1f %8.1f\n", participants, answers, missed_some,
              kTimesAnswersOnly, 100 * known.front(), percentile(took_ms, 0.5), took_ms.back());
  std::fflush(stdout);
}

struct Started {
  double everyone_known_ms;
  bool forgot_someone;  // afterwards, though everyone was alive
};

// Starts one Node, and watches for a second how many of `participants` it knows.
Started start_node(Discovery& discovery, int node, std::size_t participants) {
  const Clock::time_point start = Clock::now();
  for (int own = node * kPerNode; own < (node + 1) * kPerNode; ++own) {
    static_cast<void>(discovery.watch(
        topic_of(own), [](const std::vector<Announcement>&, const Announcement*) {}));
    discovery.announce(alive(own, kEveryonesTopic));
  }
  Started started{};
  while (known_to(discovery) < participants && Clock::now() - start < std::chrono::seconds{1}) {
    std::this_thread::sleep_for(std::chrono::milliseconds{2});
  }
  started.everyone_known_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - start).count();
  while (Clock::now() - start < std::chrono::seconds{1}) {
    std::this_thread::sleep_for(std::chrono::milliseconds{20});
    started.forgot_someone = started.forgot_someone || known_to(discovery) < participants;
  }
  return started;
}

void measure_start(int nodes) {
  constexpr int kTimes = 8;
  std::vector<double> took_ms;
  int forgot = 0;
  for (int i = 0; i < kTimes; ++i) {
    const Endpoint group{kDiscoveryAddress,
                         UdpSocket::join({kDiscoveryAddress, 0}, loopback).local_endpoint().port};
    const Clock::time_point together = Clock::now() + std::chrono::milliseconds{100};
    std::vector<Started> started(static_cast<std::size_t>(nodes));
    std::atomic<int> finished{0};
    std::vector<std::thread> users;
    users.reserve(started.size());
    for (int node = 0; node < nodes; ++node) {
      users.emplace_back([&, node] {
        std::this_thread::sleep_until(together);
        Discovery discovery(group, loopback);
        started[static_cast<std::size_t>(node)] =
            start_node(discovery, node, started.size() * kPerNode);
        // Nobody leaves early: the others would hear its goodbye and count it as forgotten.
        ++finished;
        while (finished < nodes) {
          std::this_thread::sleep_for(std::chrono::milliseconds{5});
        }
      });
    }
    for (std::thread& user : users) {
      user.join();
    }
    for (const Started& one : started) {
      took_ms.push_back(one.everyone_known_ms);
      forgot += one.forgot_someone ? 1 : 0;
    }
  }
  std::sort(took_ms.begin(), took_ms.end());
  std::printf("%6d %8d %12.1f %8.1f %8.1f %7d of %5zu\n", nodes, kTimes, percentile(took_ms, 0.5),
              percentile(took_ms, 0.99), took_ms.back(), forgot, took_ms.size());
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
    } else if (what == "join") {
      std::printf("%12s %8s %14s %12s %14s %8s\n", "participants", "answers", "missed some",
                  "known min", "all in ms p50", "max");
      for (const int participants : {100, 1000, 5000}) {
        measure_join(participants);
      }
    } else if (what == "start") {
      std::printf("%6s %8s %12s %8s %8s %16s\n", "Nodes", "starts", "all in ms p50", "p99", "max",
                  "forgot someone");
      for (const int nodes : {10, 50, 100}) {
        measure_start(nodes);
      }
    } else {
      std::fprintf(stderr, "usage: rtbus_discovery load|pace|join|start\n");
      return 2;
    }
  } catch (const std::exception& error) {
    std::fprintf(stderr, "rtbus_discovery: %s\n", error.what());
    return 1;
  }
}
