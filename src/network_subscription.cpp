#include "rtbus/detail/network_subscription.hpp"

#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <stdexcept>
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

constexpr unsigned kAnotherType = 1U << 0U;
constexpr unsigned kTwoPublishers = 1U << 1U;

}  // namespace

NetworkSubscription::NetworkSubscription(const std::string& topic, const MessageType& type,
                                         std::shared_ptr<Discovery> discovery,
                                         std::uint64_t shm_domain,
                                         const std::string& interface_address, Callback callback,
                                         ErrorCallback on_error)
    : discovery_(std::move(discovery)),
      shm_domain_(shm_domain),
      type_fingerprint_(type.fingerprint),
      udp_(topic, type, topic_endpoint(topic), interface_address, std::move(callback)),
      id_(random_id()),
      on_error_(std::move(on_error)),
      conflicts_(shm_domain_, type_fingerprint_),
      posted_signal_(make_eventfd()),
      stop_(make_eventfd()),
      watch_id_(
          discovery_->watch(fnv1a(topic.data(), topic.size()),
                            [this](const std::vector<Announcement>& alive,
                                   const Announcement* heard) { on_topic_changed(alive, heard); })),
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
  [[maybe_unused]] const ssize_t written = ::write(stop_.get(), &one, sizeof(one));
  thread_.join();
}

void NetworkSubscription::on_topic_changed(const std::vector<Announcement>& alive,
                                           const Announcement* heard) {
  // Relaxed, here and in run(): the id hands over no data, it only says whose datagrams to
  // take. A datagram checked against the old id a moment longer is one this subscription
  // would have taken or dropped anyway, had discovery heard the news a moment later.
  const std::uint64_t current = accepted_publisher_.load(std::memory_order_relaxed);
  // One here is read through shared memory. While it lives, taking one elsewhere too would
  // hand the callback two streams, interleaved, so the subscriber keeps to the one here.
  const bool publisher_here =
      std::any_of(alive.begin(), alive.end(), [this](const Announcement& announcement) {
        return is_our_publisher(announcement) && announcement.shm_domain == shm_domain_;
      });
  std::uint64_t chosen = 0;
  if (!publisher_here) {
    for (const Announcement& announcement : alive) {
      if (!is_our_publisher(announcement)) {
        continue;
      }
      // While the publisher it has lives, it keeps it: with two publishers on the topic, it
      // would otherwise jump between them, and the sequence tracker, which starts over at
      // every new publisher, would count the messages missed at each jump nowhere.
      if (announcement.id == current) {
        chosen = current;
        break;
      }
      if (chosen == 0) {
        chosen = announcement.id;
      }
    }
  }
  accepted_publisher_.store(chosen, std::memory_order_relaxed);

  if (on_error_) {
    post(conflicts_.update(alive, heard));
  }
}

bool NetworkSubscription::is_our_publisher(const Announcement& announcement) const {
  return announcement.role == Role::kPublisher &&
         announcement.type_fingerprint == type_fingerprint_;
}

// The discovery thread does not call on_error itself: on_error waits for the user's message
// callback, which may be slow, and discovery would stop announcing meanwhile, long enough
// for leases elsewhere to run out.
void NetworkSubscription::post(PublisherConflicts::Found found) {
  const unsigned problems =
      (found.another_type ? kAnotherType : 0U) | (found.two_publishers ? kTwoPublishers : 0U);
  if (problems == 0) {
    return;
  }
  // Relaxed, here and in report_posted(): the bits are all that is handed over, and a
  // read-modify-write never loses another's bits.
  posted_.fetch_or(problems, std::memory_order_relaxed);
  const std::uint64_t one = 1;
  // Fails only if the counter would pass its maximum, which takes 2^64 - 1 posts.
  [[maybe_unused]] const ssize_t written = ::write(posted_signal_.get(), &one, sizeof(one));
}

void NetworkSubscription::report_posted() {
  std::uint64_t count = 0;
  // Reading resets the counter, so poll() waits again until the next post.
  [[maybe_unused]] const ssize_t size = ::read(posted_signal_.get(), &count, sizeof(count));
  const unsigned problems = posted_.exchange(0, std::memory_order_relaxed);
  if ((problems & kAnotherType) != 0) {
    on_error_(std::invalid_argument("a publisher elsewhere carries a different message type"));
  }
  if ((problems & kTwoPublishers) != 0) {
    on_error_(std::runtime_error("the topic has more than one live publisher"));
  }
}

void NetworkSubscription::run() {
  for (;;) {
    std::array<pollfd, 3> waiting_for{
        {{udp_.fd(), POLLIN, 0}, {stop_.get(), POLLIN, 0}, {posted_signal_.get(), POLLIN, 0}}};
    // Returns early if a signal interrupts it (EINTR); the loop then simply goes round.
    ::poll(waiting_for.data(), waiting_for.size(), /*timeout_ms=*/-1);

    if ((waiting_for[1].revents & POLLIN) != 0) {
      return;
    }
    if ((waiting_for[2].revents & POLLIN) != 0) {
      report_posted();
    }
    if ((waiting_for[0].revents & POLLIN) != 0) {
      udp_.accept_only(accepted_publisher_.load(std::memory_order_relaxed));
      udp_.receive_available();
    }
  }
}

}  // namespace rtbus::detail
