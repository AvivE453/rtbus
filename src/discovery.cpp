#include "rtbus/detail/discovery.hpp"

#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <optional>
#include <system_error>
#include <utility>

namespace rtbus::detail {
namespace {

FileDescriptor make_eventfd() {
  const int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (fd == -1) {
    throw std::system_error(errno, std::generic_category(), "eventfd");
  }
  return FileDescriptor(fd);
}

}  // namespace

Discovery::Discovery(const Endpoint& group, const std::string& interface_address)
    : listener_(UdpSocket::join(group, interface_address)),
      group_{group.address, listener_.local_endpoint().port},
      sender_(UdpSocket::multicast_sender(interface_address)),
      stop_(make_eventfd()),
      thread_([this] { run(); }) {}

Discovery::~Discovery() {
  const std::uint64_t one = 1;
  // Fails only if the counter would pass its maximum, which one write cannot do.
  [[maybe_unused]] const ssize_t written = ::write(stop_.get(), &one, sizeof(one));
  thread_.join();

  // Only now that the thread is gone: an Alive sent after the goodbye would bring the
  // participant back to life in other tables until its lease ran out.
  const std::lock_guard<std::mutex> lock(announcements_mutex_);
  for (Announcement announcement : announcements_) {
    announcement.kind = AnnouncementKind::kGoodbye;
    send(announcement);
  }
}

void Discovery::announce(const Announcement& announcement) {
  const std::lock_guard<std::mutex> lock(announcements_mutex_);
  announcements_.push_back(announcement);
  send(announcement);
}

void Discovery::withdraw(std::uint64_t id) {
  const std::lock_guard<std::mutex> lock(announcements_mutex_);
  const auto it = std::find_if(announcements_.begin(), announcements_.end(),
                               [id](const Announcement& announced) { return announced.id == id; });
  if (it == announcements_.end()) {
    return;
  }
  Announcement goodbye = *it;
  announcements_.erase(it);
  goodbye.kind = AnnouncementKind::kGoodbye;
  send(goodbye);
}

std::uint64_t Discovery::watch(std::uint64_t topic_id, TopicCallback callback) {
  const std::lock_guard<std::mutex> lock(table_mutex_);
  const std::uint64_t id = next_watch_id_++;
  watchers_.push_back(Watcher{id, topic_id, std::move(callback)});
  watchers_.back().callback(table_.alive_on(topic_id), nullptr);
  return id;
}

void Discovery::unwatch(std::uint64_t watch_id) {
  const std::lock_guard<std::mutex> lock(table_mutex_);
  watchers_.erase(
      std::remove_if(watchers_.begin(), watchers_.end(),
                     [watch_id](const Watcher& watcher) { return watcher.id == watch_id; }),
      watchers_.end());
}

void Discovery::run() {
  Clock::time_point next_tick = Clock::now();
  bool newcomer_waiting = false;
  Clock::time_point may_answer_at = next_tick;
  for (;;) {
    const Clock::time_point now = Clock::now();
    if (now >= next_tick) {
      tick(now);
      next_tick = now + kAnnouncementPeriod;
      newcomer_waiting = false;
      may_answer_at = now + kAnswerGap;
    } else if (newcomer_waiting && now >= may_answer_at) {
      send_all();
      newcomer_waiting = false;
      may_answer_at = now + kAnswerGap;
    }
    const Clock::time_point wake_at =
        newcomer_waiting ? std::min(may_answer_at, next_tick) : next_tick;

    // Rounded up: rounded down, the last fraction of a millisecond would be a timeout of
    // 0, and the loop would spin until then.
    const auto timeout = std::chrono::ceil<std::chrono::milliseconds>(wake_at - now);
    std::array<pollfd, 2> waiting_for{{{listener_.fd(), POLLIN, 0}, {stop_.get(), POLLIN, 0}}};
    // Returns early if a signal interrupts it (EINTR); the loop then simply goes round.
    ::poll(waiting_for.data(), waiting_for.size(), static_cast<int>(timeout.count()));

    if ((waiting_for[1].revents & POLLIN) != 0) {
      return;
    }
    if ((waiting_for[0].revents & POLLIN) != 0) {
      // Unanswered, a newcomer would learn of this Node's participants only at the next tick,
      // up to a period from now, and a subscriber elsewhere would throw away a publisher's
      // first messages until then, not knowing yet whose they are. This Node's own new
      // participants, heard back, count as newcomers too: one extra round, not worth a check.
      newcomer_waiting = receive_announcements(next_tick) || newcomer_waiting;
    }
  }
}

void Discovery::tick(Clock::time_point now) {
  send_all();
  const std::lock_guard<std::mutex> lock(table_mutex_);
  for (const Announcement& expired : table_.expire(now)) {
    notify(expired.topic_id, nullptr);
  }
}

bool Discovery::receive_announcements(Clock::time_point until) {
  bool heard_a_newcomer = false;
  const std::lock_guard<std::mutex> lock(table_mutex_);
  // One byte over an announcement: a longer datagram, cut short here, still shows as too
  // long, and decode_announcement() rejects it.
  std::array<std::uint8_t, kAnnouncementWireSize + 1> datagram{};
  for (Clock::time_point now = Clock::now(); now < until; now = Clock::now()) {
    const std::optional<std::size_t> size = listener_.receive(datagram.data(), datagram.size());
    if (!size) {
      break;
    }
    const std::optional<Announcement> announcement = decode_announcement(datagram.data(), *size);
    if (!announcement) {
      continue;
    }
    if (announcement->kind == AnnouncementKind::kAlive && !table_.find(announcement->id)) {
      heard_a_newcomer = true;
    }
    table_.on_announcement(*announcement, now);
    notify(announcement->topic_id, &*announcement);
  }
  return heard_a_newcomer;
}

void Discovery::notify(std::uint64_t topic_id, const Announcement* heard) {
  const auto watches_topic = [topic_id](const Watcher& watcher) {
    return watcher.topic_id == topic_id;
  };
  // Most announcements are on topics this Node has no part in, and alive_on() goes through
  // every participant on the network.
  if (std::none_of(watchers_.begin(), watchers_.end(), watches_topic)) {
    return;
  }
  const std::vector<Announcement> alive = table_.alive_on(topic_id);
  for (const Watcher& watcher : watchers_) {
    if (watches_topic(watcher)) {
      watcher.callback(alive, heard);
    }
  }
}

void Discovery::send_all() {
  const std::lock_guard<std::mutex> lock(announcements_mutex_);
  for (const Announcement& announcement : announcements_) {
    send(announcement);
  }
}

void Discovery::send(const Announcement& announcement) const {
  std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
  encode(announcement, bytes.data());
  // One that is not sent is not retried: the next Alive goes out a period later, and in place
  // of a lost goodbye the lease runs out.
  static_cast<void>(sender_.send_to(bytes.data(), bytes.size(), group_));
}

}  // namespace rtbus::detail
