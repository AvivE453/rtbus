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

Discovery::Discovery(const Endpoint& group, const std::string& interface_address,
                     DepartedCallback on_departed)
    : listener_(UdpSocket::join(group, interface_address)),
      group_{group.address, listener_.local_endpoint().port},
      sender_(UdpSocket::multicast_sender(interface_address)),
      on_departed_(std::move(on_departed)),
      stop_(make_eventfd()),
      thread_([this] { run(); }) {}

Discovery::~Discovery() {
  const std::uint64_t one = 1;
  // Fails only if the counter would pass its maximum, which one write cannot do.
  static_cast<void>(::write(stop_.get(), &one, sizeof(one)));
  thread_.join();

  // Only now that the thread is gone: an Alive sent after the goodbye would bring the
  // publisher back to life in other tables until its lease ran out.
  const std::lock_guard<std::mutex> lock(mutex_);
  for (Announcement announcement : announcements_) {
    announcement.kind = AnnouncementKind::kGoodbye;
    send(announcement);
  }
}

void Discovery::announce(const Announcement& announcement) {
  const std::lock_guard<std::mutex> lock(mutex_);
  announcements_.push_back(announcement);
  send(announcement);
}

void Discovery::withdraw(std::uint64_t publisher_id) {
  const std::lock_guard<std::mutex> lock(mutex_);
  const auto it = std::find_if(announcements_.begin(), announcements_.end(),
                               [publisher_id](const Announcement& announced) {
                                 return announced.publisher_id == publisher_id;
                               });
  if (it == announcements_.end()) {
    return;
  }
  Announcement goodbye = *it;
  announcements_.erase(it);
  goodbye.kind = AnnouncementKind::kGoodbye;
  send(goodbye);
}

void Discovery::run() {
  Clock::time_point next_tick = Clock::now();
  for (;;) {
    Clock::time_point now = Clock::now();
    if (now >= next_tick) {
      tick(now);
      next_tick = now + kAnnouncementPeriod;
    }

    // Rounded up: rounded down, the last fraction of a millisecond would be a timeout of
    // 0, and the loop would spin until the tick.
    const auto timeout = std::chrono::ceil<std::chrono::milliseconds>(next_tick - now);
    std::array<pollfd, 2> waiting_for{{{listener_.fd(), POLLIN, 0}, {stop_.get(), POLLIN, 0}}};
    // Returns early if a signal interrupts it (EINTR); the loop then simply goes round.
    ::poll(waiting_for.data(), waiting_for.size(), static_cast<int>(timeout.count()));

    if ((waiting_for[1].revents & POLLIN) != 0) {
      return;
    }
    if ((waiting_for[0].revents & POLLIN) != 0) {
      receive_announcements(Clock::now());
    }
  }
}

void Discovery::tick(Clock::time_point now) {
  {
    const std::lock_guard<std::mutex> lock(mutex_);
    for (const Announcement& announcement : announcements_) {
      send(announcement);
    }
  }
  for (const std::uint64_t publisher_id : table_.expire(now)) {
    on_departed_(publisher_id);
  }
}

void Discovery::receive_announcements(Clock::time_point now) {
  // One byte over an announcement: a longer datagram, cut short here, still shows as too
  // long, and decode_announcement() rejects it.
  std::array<std::uint8_t, kAnnouncementWireSize + 1> datagram{};
  while (const std::optional<std::size_t> size =
             listener_.receive(datagram.data(), datagram.size())) {
    const std::optional<Announcement> announcement = decode_announcement(datagram.data(), *size);
    if (!announcement) {
      continue;
    }
    table_.on_announcement(*announcement, now);
    if (announcement->kind == AnnouncementKind::kGoodbye) {
      on_departed_(announcement->publisher_id);
    }
  }
}

void Discovery::send(const Announcement& announcement) const {
  std::array<std::uint8_t, kAnnouncementWireSize> bytes{};
  encode(announcement, bytes.data());
  // A full send queue loses this one; the next goes out a period later.
  static_cast<void>(sender_.send_to(bytes.data(), bytes.size(), group_));
}

}  // namespace rtbus::detail
