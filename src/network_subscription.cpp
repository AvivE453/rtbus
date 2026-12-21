#include "rtbus/detail/network_subscription.hpp"

#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <system_error>
#include <utility>
#include <vector>

#include "rtbus/detail/topic_endpoint.hpp"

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

NetworkSubscription::NetworkSubscription(const std::string& topic, const MessageType& type,
                                         std::shared_ptr<Discovery> discovery,
                                         std::uint64_t shm_domain,
                                         const std::string& interface_address, Callback callback)
    : discovery_(std::move(discovery)),
      shm_domain_(shm_domain),
      type_fingerprint_(type.fingerprint),
      udp_(topic, type, topic_endpoint(topic), interface_address, std::move(callback)),
      id_(random_id()),
      stop_(make_eventfd()),
      watch_id_(discovery_->watch(
          fnv1a(topic.data(), topic.size()),
          [this](const std::vector<Announcement>& alive) { on_topic_changed(alive); })),
      thread_([this] { run(); }) {
  Announcement announcement;
  announcement.kind = AnnouncementKind::kAlive;
  announcement.role = Role::kSubscriber;
  announcement.id = id_;
  announcement.topic_id = fnv1a(topic.data(), topic.size());
  announcement.type_fingerprint = type_fingerprint_;
  announcement.shm_domain = shm_domain_;
  announcement.lease_ms = static_cast<std::uint32_t>(kAnnouncementLease.count());
  discovery_->announce(announcement);
}

NetworkSubscription::~NetworkSubscription() {
  discovery_->unwatch(watch_id_);
  discovery_->withdraw(id_);
  const std::uint64_t one = 1;
  // Fails only if the counter would pass its maximum, which one write cannot do.
  static_cast<void>(::write(stop_.get(), &one, sizeof(one)));
  thread_.join();
}

void NetworkSubscription::on_topic_changed(const std::vector<Announcement>& alive) {
  // Relaxed, here and in run(): the id hands over no data, it only says whose datagrams to
  // take. A datagram checked against the old id a moment longer is one this subscription
  // would have taken or dropped anyway, had discovery heard the news a moment later.
  const std::uint64_t current = accepted_publisher_.load(std::memory_order_relaxed);
  std::uint64_t chosen = 0;
  for (const Announcement& announcement : alive) {
    if (!is_publisher_elsewhere(announcement)) {
      continue;
    }
    // While the publisher it has lives, it keeps it: with two publishers on the topic, it
    // would otherwise jump between them, and count each jump's gap as lost.
    if (announcement.id == current) {
      chosen = current;
      break;
    }
    if (chosen == 0) {
      chosen = announcement.id;
    }
  }
  accepted_publisher_.store(chosen, std::memory_order_relaxed);
}

bool NetworkSubscription::is_publisher_elsewhere(const Announcement& announcement) const {
  return announcement.role == Role::kPublisher && announcement.shm_domain != shm_domain_ &&
         announcement.type_fingerprint == type_fingerprint_;
}

void NetworkSubscription::run() {
  for (;;) {
    std::array<pollfd, 2> waiting_for{{{udp_.fd(), POLLIN, 0}, {stop_.get(), POLLIN, 0}}};
    // Returns early if a signal interrupts it (EINTR); the loop then simply goes round.
    ::poll(waiting_for.data(), waiting_for.size(), /*timeout_ms=*/-1);

    if ((waiting_for[1].revents & POLLIN) != 0) {
      return;
    }
    if ((waiting_for[0].revents & POLLIN) != 0) {
      udp_.accept_only(accepted_publisher_.load(std::memory_order_relaxed));
      udp_.receive_available();
    }
  }
}

}  // namespace rtbus::detail
