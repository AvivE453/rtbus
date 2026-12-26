#pragma once

#include <atomic>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rtbus/detail/discovery.hpp"
#include "rtbus/detail/message_type.hpp"
#include "rtbus/detail/publisher_conflicts.hpp"
#include "rtbus/detail/udp_subscription.hpp"
#include "rtbus/file_descriptor.hpp"

namespace rtbus::detail {

// The network side of a Subscriber. It announces the subscriber to discovery for as long as
// it lives, so publishers elsewhere know to send over UDP, and runs a thread that receives
// the topic's datagrams. It takes messages only from a publisher alive outside this
// process's shm domain, and none while one of the message type lives inside it: that one is
// read through shared memory, and taking its datagrams too, sent for some subscriber
// elsewhere, would deliver each message twice, and taking another's would interleave two
// streams.
// It reports what is wrong with the topic's publishers that shared memory cannot see: a
// publisher elsewhere of another message type, and two live publishers.
class NetworkSubscription {
 public:
  using Callback = UdpSubscription::Callback;
  using ErrorCallback = std::function<void(const std::exception&)>;

  // Starts the thread. Both callbacks run on it; on_error may be empty.
  NetworkSubscription(const std::string& topic, const MessageType& type,
                      std::shared_ptr<Discovery> discovery, std::uint64_t shm_domain,
                      const std::string& interface_address, Callback callback,
                      ErrorCallback on_error);

  // Stops watching, says goodbye, then stops the thread (after the callback in progress, if
  // any).
  ~NetworkSubscription();

  NetworkSubscription(const NetworkSubscription&) = delete;
  NetworkSubscription& operator=(const NetworkSubscription&) = delete;
  NetworkSubscription(NetworkSubscription&&) = delete;
  NetworkSubscription& operator=(NetworkSubscription&&) = delete;

  // Any thread may ask, the one running the callback included.
  [[nodiscard]] std::uint64_t lost() const noexcept { return udp_.lost(); }
  [[nodiscard]] std::uint64_t corrupted() const noexcept { return udp_.corrupted(); }

 private:
  // Picks the publisher to take messages from out of everyone alive on the topic, and, if
  // there is an on_error, posts the publisher conflicts it finds.
  void on_topic_changed(const std::vector<Announcement>& alive, const Announcement* heard);
  // A publisher of this subscription's message type, here or elsewhere.
  [[nodiscard]] bool is_our_publisher(const Announcement& announcement) const;
  // Hands the problems found to the thread, which reports them.
  void post(PublisherConflicts::Found found);
  void report_posted();
  void run();

  std::shared_ptr<Discovery> discovery_;
  std::uint64_t shm_domain_;
  std::uint64_t type_fingerprint_;
  // Only the thread touches it, once it has started, except to read lost() and corrupted().
  UdpSubscription udp_;
  std::uint64_t id_;
  // The publisher to take messages from, 0 for none: written by the watch callback (first on
  // the constructing thread, inside watch(), then on the discovery thread), and handed to udp_
  // by this subscription's thread whenever datagrams arrive.
  std::atomic<std::uint64_t> accepted_publisher_{0};
  const ErrorCallback on_error_;
  // Touched only by the watch callback, whose calls never overlap.
  PublisherConflicts conflicts_;
  // Problems posted and not yet reported, as kAnotherType and kTwoPublishers bits, and an
  // eventfd that is readable while there are some.
  std::atomic<unsigned> posted_{0};
  FileDescriptor posted_signal_;
  // Readable once the destructor asks the thread to stop (an eventfd).
  FileDescriptor stop_;
  // After accepted_publisher_ and everything else the watch callback uses: watch() calls back
  // at once.
  std::uint64_t watch_id_;
  // Last, so the thread starts only once everything it uses exists.
  std::thread thread_;
};

}  // namespace rtbus::detail
