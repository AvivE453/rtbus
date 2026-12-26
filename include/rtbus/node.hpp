#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/shm_domain.hpp"
#include "rtbus/node_options.hpp"
#include "rtbus/publisher.hpp"
#include "rtbus/subscriber.hpp"
#include "rtbus/subscriber_options.hpp"

namespace rtbus {

// One named participant in the system. Within one shm domain (one kernel and one /dev/shm),
// each topic is a shared-memory segment named after it; publishers and subscribers in
// different shm domains, such as on other hosts, reach each other over UDP. A Node runs a
// discovery thread that tells other Nodes, on this host and beyond, which publishers and
// subscribers it has.
class Node {
 public:
  // Throws std::invalid_argument if options.interface_address is not an IPv4 address, and
  // std::system_error if no network interface of this host has it.
  explicit Node(std::string name, const NodeOptions& options = {})
      : name_(std::move(name)),
        interface_address_(options.interface_address),
        shm_domain_(detail::shm_domain()),
        discovery_(std::make_shared<detail::Discovery>(
            detail::Endpoint{detail::kDiscoveryAddress, options.discovery_port},
            options.interface_address)) {}

  [[nodiscard]] const std::string& name() const { return name_; }

  // Throws std::invalid_argument for a topic name that is not 1 to 200 characters of
  // [A-Za-z0-9_.-], and std::runtime_error if the topic already has a live publisher in this
  // shm domain. One elsewhere is not detected here: subscribers report it through
  // SubscriberOptions::on_error.
  template <typename T>
  [[nodiscard]] Publisher<T> advertise(const std::string& topic) {
    return Publisher<T>(topic, discovery_, shm_domain_, interface_address_);
  }

  // The callback runs on one of the subscriber's own threads, one call at a time. The
  // subscriber connects to the topic's publisher as soon as one exists, and again whenever it
  // is replaced; messages published while it is not connected are not delivered to it. A
  // publisher outside this process's shm domain reaches it over UDP, where queue_capacity
  // and wait_mode do not apply: each message goes to the callback as it arrives.
  // Throws std::invalid_argument for a topic name advertise() would refuse, a queue_capacity
  // outside 1 to 16, or a publisher in this shm domain that carries another message type; and
  // std::runtime_error if the topic already has its maximum of 8 subscribers in this shm
  // domain, or its publisher here is from another version of rtbus. A publisher elsewhere of
  // another type is not thrown: it is reported through SubscriberOptions::on_error.
  template <typename T>
  [[nodiscard]] Subscriber<T> subscribe(const std::string& topic,
                                        std::function<void(const T&)> callback,
                                        const SubscriberOptions& options = {}) {
    return Subscriber<T>(topic, std::move(callback), options, discovery_, shm_domain_,
                         interface_address_);
  }

 private:
  std::string name_;
  std::string interface_address_;
  // Worked out once, when the Node is created: a process that gives itself another /dev/shm,
  // in a new mount namespace, must do so before.
  std::uint64_t shm_domain_;
  // Shared, not owned: the Node's publishers and subscribers share it too, so a Node
  // destroyed before them does not take discovery away from them.
  std::shared_ptr<detail::Discovery> discovery_;
};

}  // namespace rtbus
