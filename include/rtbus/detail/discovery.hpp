#pragma once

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

// Where every participant sends and hears announcements. 7400 is the port DDS starts its own
// discovery at; 239.255.0.0/16 is the narrowest administratively scoped range (RFC 2365),
// which routers keep local.
inline constexpr const char* kDiscoveryAddress = "239.255.0.1";
inline constexpr std::uint16_t kDiscoveryPort = 7400;

// One Node's part in discovery: a thread that announces the Node's publishers every
// kAnnouncementPeriod, and listens to every participant's announcements to learn which
// publishers are alive.
class Discovery {
 public:
  // Runs on the discovery thread, for each publisher that said goodbye or whose lease ran
  // out. It must return quickly: while it runs, no announcement goes out.
  using DepartedCallback = std::function<void(std::uint64_t publisher_id)>;

  // Starts the thread. `group` is {kDiscoveryAddress, kDiscoveryPort} outside tests, which
  // pass port 0 to get a free port of their own.
  Discovery(const Endpoint& group, const std::string& interface_address,
            DepartedCallback on_departed);

  // Stops the thread, then says goodbye for every publisher still announced.
  ~Discovery();

  Discovery(const Discovery&) = delete;
  Discovery& operator=(const Discovery&) = delete;
  Discovery(Discovery&&) = delete;
  Discovery& operator=(Discovery&&) = delete;

  // Sends `announcement` now, and again every period until withdraw().
  void announce(const Announcement& announcement);

  // Stops announcing the publisher, and says goodbye for it now.
  void withdraw(std::uint64_t publisher_id);

  // The group, with the port the kernel picked if the constructor was given port 0.
  [[nodiscard]] const Endpoint& group() const noexcept { return group_; }

 private:
  using Clock = ParticipantTable::Clock;

  void run();
  // Sends every announcement, and gives up on the publishers whose lease has run out.
  void tick(Clock::time_point now);
  // Feeds every announcement waiting in the listener to the table.
  void receive_announcements(Clock::time_point now);
  void send(const Announcement& announcement) const;

  UdpSocket listener_;
  // Built from listener_, so it comes after it.
  Endpoint group_;
  UdpSocket sender_;
  DepartedCallback on_departed_;
  // Only the discovery thread touches it, so it needs no lock.
  ParticipantTable table_;
  // Held while announcements_ is sent as well as while it changes, so a publisher's goodbye
  // never goes out ahead of an Alive of it already on its way.
  std::mutex mutex_;
  std::vector<Announcement> announcements_;  // guarded by mutex_
  // Readable once the destructor asks the thread to stop (an eventfd).
  FileDescriptor stop_;
  // Last, so the thread starts only once everything it uses exists.
  std::thread thread_;
};

}  // namespace rtbus::detail
