#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/network_publisher.hpp"
#include "rtbus/detail/segment.hpp"
#include "rtbus/detail/shm_publisher.hpp"
#include "rtbus/loan.hpp"

namespace rtbus {

class Node;

// Sends messages of type T on one topic: through shared memory to the subscribers that can
// reach it, and over UDP as well while a subscriber that cannot is alive. Created by
// Node::advertise().
// A topic has one publisher at a time: within an shm domain a second is refused, and over
// UDP, where nothing can refuse it, a second elsewhere is reported to subscribers through
// SubscriberOptions::on_error. Publishing never waits for subscribers. One that falls behind
// loses its oldest queued messages through shared memory; over UDP it loses those that arrive
// while its receive buffer is full, and gets the older ones late.
// Use a Publisher from one thread at a time. Move-only.
template <typename T>
class Publisher {
 public:
  // Zero-copy publishing: fill the loan in place, then publish(std::move(loan)).
  // Throws std::runtime_error if kMaxLoans (2) loans are already outstanding, or if
  // subscribers that crashed have leaked enough chunks to exhaust the pool.
  [[nodiscard]] Loan<T> loan() {
    const std::optional<std::uint32_t> chunk = core_->loan();
    if (!chunk) {
      if (core_->loans_outstanding() == detail::kMaxLoans) {
        throw std::runtime_error("rtbus: at most " + std::to_string(detail::kMaxLoans) +
                                 " loans may be outstanding per publisher");
      }
      throw std::runtime_error("rtbus: no free chunk; subscribers that crashed leaked some");
    }
    return Loan<T>(core_.get(), *chunk);
  }

  // Throws std::invalid_argument for a loan already published, moved from, or of another
  // Publisher; and, while a subscriber elsewhere listens, for a message over about 93 MB, too
  // large for UDP, which the subscribers here have received by then.
  void publish(Loan<T>&& loan) {
    if (loan.publisher_ == nullptr) {
      throw std::invalid_argument("rtbus: the loan was already published or moved from");
    }
    if (loan.publisher_ != core_.get()) {
      throw std::invalid_argument("rtbus: a loan can only be published by its own publisher");
    }
    loan.publisher_ = nullptr;
    // Shared memory first, so subscribers on this host do not wait while the message is cut
    // into datagrams. The chunk stays as it is meanwhile: only this publisher writes chunks,
    // and only in a later loan().
    core_->publish(loan.chunk_);
    network_->publish(core_->payload(loan.chunk_), sizeof(T));
  }

  // Copies `message` into a loan of its own and publishes it, so it also throws what loan()
  // throws.
  void publish(const T& message) {
    Loan<T> message_loan = loan();
    *message_loan = message;
    publish(std::move(message_loan));
  }

  // Subscribers in this shm domain, connected through shared memory right now; subscribers
  // elsewhere, reached over UDP, are not counted. A subscriber killed without closing may
  // still count: it is noticed only when a later subscriber, joining, comes across its slot.
  [[nodiscard]] std::size_t subscriber_count() const { return core_->subscriber_count(); }

 private:
  friend class Node;

  Publisher(const std::string& topic, std::shared_ptr<detail::Discovery> discovery,
            std::uint64_t shm_domain, const std::string& interface_address)
      : core_(std::make_unique<detail::ShmPublisher>(topic, detail::message_type<T>())),
        network_(std::make_unique<detail::NetworkPublisher>(topic, detail::message_type<T>(),
                                                            std::move(discovery), shm_domain,
                                                            interface_address)) {}

  // First: it checks the topic name, and refuses a topic that already has a live publisher
  // before anything is announced.
  std::unique_ptr<detail::ShmPublisher> core_;
  std::unique_ptr<detail::NetworkPublisher> network_;
};

}  // namespace rtbus
