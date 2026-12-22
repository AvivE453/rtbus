#include "rtbus/detail/network_publisher.hpp"

#include <algorithm>
#include <utility>
#include <vector>

#include "rtbus/detail/topic_endpoint.hpp"

namespace rtbus::detail {

NetworkPublisher::NetworkPublisher(const std::string& topic, const MessageType& type,
                                   std::shared_ptr<Discovery> discovery, std::uint64_t shm_domain,
                                   const std::string& interface_address)
    : discovery_(std::move(discovery)),
      udp_(topic, type, topic_endpoint(topic), interface_address),
      shm_domain_(shm_domain),
      id_(udp_.id()),
      watch_id_(discovery_->watch(
          udp_.announcement(AnnouncementKind::kAlive, shm_domain).topic_id,
          [this, fingerprint = type.fingerprint](const std::vector<Announcement>& alive,
                                                 const Announcement* /*heard*/) {
            // A subscriber of another message type would throw every datagram away.
            const bool any =
                std::any_of(alive.begin(), alive.end(), [&](const Announcement& announcement) {
                  return announcement.role == Role::kSubscriber &&
                         announcement.shm_domain != shm_domain_ &&
                         announcement.type_fingerprint == fingerprint;
                });
            // Relaxed: the flag hands over no data, it only says whether to send. A publish
            // that sees it a moment late sends or skips one message, as it would have had the
            // subscriber come or gone a moment later.
            subscribers_elsewhere_.store(any, std::memory_order_relaxed);
          })) {
  discovery_->announce(udp_.announcement(AnnouncementKind::kAlive, shm_domain_));
}

NetworkPublisher::~NetworkPublisher() {
  discovery_->unwatch(watch_id_);
  discovery_->withdraw(id_);
}

void NetworkPublisher::publish(const void* message, std::size_t size) {
  if (subscribers_elsewhere_.load(std::memory_order_relaxed)) {
    udp_.publish(message, size);
  }
}

}  // namespace rtbus::detail
