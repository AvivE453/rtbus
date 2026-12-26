#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/announcement.hpp"
#include "rtbus/detail/participant_table.hpp"
#include "rtbus/detail/udp_socket.hpp"
#include "rtbus/file_descriptor.hpp"

namespace rtbus::detail {

// Where every participant sends and hears announcements, on NodeOptions::discovery_port.
// 239.255.0.0/16 is the narrowest administratively scoped range (RFC 2365), which routers
// keep local.
inline constexpr const char* kDiscoveryAddress = "239.255.0.1";

// A Node answers a participant it did not know with all of its own, but not twice within this
// gap: when many Nodes start together, whoever came in between shares one answer. Otherwise
// everyone would answer everyone, and the answers alone would hold them all up.
inline constexpr std::chrono::milliseconds kAnswerGap{10};

// One Node's part in discovery: a thread that announces the Node's publishers and
// subscribers every kAnnouncementPeriod, and listens to every participant's announcements to
// learn who is alive on each topic.
class Discovery {
 public:
  // Given every publisher and subscriber alive on the watched topic, this Node's own included,
  // in no order, and the announcement that brought the call: nullptr when the call comes
  // from watch() itself or from a lease running out.
  using TopicCallback =
      std::function<void(const std::vector<Announcement>& alive, const Announcement* heard)>;

  // Starts the thread. `group` is kDiscoveryAddress on the Node's discovery port; tests
  // pass port 0 to get a free port of their own.
  Discovery(const Endpoint& group, const std::string& interface_address);

  // Stops the thread, then says goodbye for every publisher and subscriber still announced.
  ~Discovery();

  Discovery(const Discovery&) = delete;
  Discovery& operator=(const Discovery&) = delete;
  Discovery(Discovery&&) = delete;
  Discovery& operator=(Discovery&&) = delete;

  // Sends `announcement` now, and again every period until withdraw().
  void announce(const Announcement& announcement);

  // Stops announcing the publisher or subscriber, and says goodbye for it now.
  void withdraw(std::uint64_t id);

  // Calls `callback` once now, with whoever is already known on the topic, and then on the
  // discovery thread after every announcement heard on the topic and every lease on it that
  // runs out. A renewal calls it too, with the same list, so it must not count on a change.
  // Calls never overlap. The callback must return quickly, since the discovery thread waits
  // for it, and must not call watch() or unwatch(). Returns the id unwatch() takes.
  [[nodiscard]] std::uint64_t watch(std::uint64_t topic_id, TopicCallback callback);

  // Once it returns, the callback is not running and never runs again.
  void unwatch(std::uint64_t watch_id);

  // The group, with the port the kernel picked if the constructor was given port 0.
  [[nodiscard]] const Endpoint& group() const noexcept { return group_; }

 private:
  using Clock = ParticipantTable::Clock;

  struct Watcher {
    std::uint64_t id;
    std::uint64_t topic_id;
    TopicCallback callback;
  };

  void run();
  void tick(Clock::time_point now);
  // Takes the announcements waiting on the socket, but only `until` then: they may come faster
  // than they are handled, and this Node must still announce its own in time. Returns whether
  // one came from a participant not known before.
  [[nodiscard]] bool receive_announcements(Clock::time_point until);
  // table_mutex_ must be held.
  void notify(std::uint64_t topic_id, const Announcement* heard);
  void send_all();
  void send(const Announcement& announcement) const;

  UdpSocket listener_;
  // Built from listener_, so it comes after it.
  Endpoint group_;
  UdpSocket sender_;
  // Held while a watcher runs, so unwatch() can wait for it to finish. A watcher may
  // announce, so this lock is always taken before announcements_mutex_, never after.
  std::mutex table_mutex_;
  ParticipantTable table_;           // guarded by table_mutex_
  std::vector<Watcher> watchers_;    // guarded by table_mutex_
  std::uint64_t next_watch_id_ = 1;  // guarded by table_mutex_
  // Held while announcements_ is sent as well as while it changes, so a goodbye never goes
  // out ahead of an Alive of the same participant already on its way.
  std::mutex announcements_mutex_;
  std::vector<Announcement> announcements_;  // guarded by announcements_mutex_
  // Readable once the destructor asks the thread to stop (an eventfd).
  FileDescriptor stop_;
  // Last, so the thread starts only once everything it uses exists.
  std::thread thread_;
};

}  // namespace rtbus::detail
