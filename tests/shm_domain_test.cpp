#include "rtbus/detail/shm_domain.hpp"

#include <gtest/gtest.h>
#include <sched.h>
#include <sys/mount.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <optional>
#include <system_error>

#include "rtbus/shared_memory_region.hpp"
#include "unique_shm_name.hpp"

namespace rtbus::detail {
namespace {

enum class ShmView : std::uint8_t { kOurs, kItsOwn };

constexpr int kNoPrivateShm = 2;
constexpr std::uint64_t kMarker = 0x5EED5EED5EED5EED;

// What a forked child found: the domain it computed, and whether it could open the shared
// memory region the test created and read the marker written there.
struct ChildView {
  std::uint64_t domain = 0;
  bool reads_our_memory = false;
};

// Forks a child, gives it a /dev/shm of its own if asked (as a container gets), and reports
// what it sees. Returns nullopt if this machine does not let an unprivileged process mount
// one. The test must be single-threaded when it forks.
std::optional<ChildView> look_from_a_child(ShmView view) {
  const SharedMemoryRegion ours =
      SharedMemoryRegion::create(test_support::unique_shm_name(), sizeof(kMarker));
  std::memcpy(ours.data(), &kMarker, sizeof(kMarker));

  int ends[2];
  if (::pipe(ends) != 0) {
    return std::nullopt;
  }
  const pid_t pid = ::fork();
  if (pid == 0) {
    ::close(ends[0]);
    // A user namespace makes the child root over a mount namespace of its own, without
    // being root on the machine; the new tmpfs is seen there only, and our /dev/shm stays.
    if (view == ShmView::kItsOwn &&
        (::unshare(CLONE_NEWUSER | CLONE_NEWNS) != 0 ||
         ::mount(nullptr, "/", nullptr, MS_REC | MS_PRIVATE, nullptr) != 0 ||
         ::mount("tmpfs", "/dev/shm", "tmpfs", 0, nullptr) != 0)) {
      ::_exit(kNoPrivateShm);
    }
    ChildView seen;
    seen.domain = shm_domain();
    try {
      const SharedMemoryRegion theirs = SharedMemoryRegion::open(ours.name());
      std::uint64_t marker = 0;
      std::memcpy(&marker, theirs.data(), sizeof(marker));
      seen.reads_our_memory = marker == kMarker;
    } catch (const std::system_error&) {
      seen.reads_our_memory = false;
    }
    const bool sent = ::write(ends[1], &seen, sizeof(seen)) == sizeof(seen);
    // _exit, not return: no destructor runs here, so the child does not unlink our region.
    ::_exit(sent ? 0 : 1);
  }
  ::close(ends[1]);
  ChildView seen;
  const bool received = ::read(ends[0], &seen, sizeof(seen)) == sizeof(seen);
  ::close(ends[0]);
  int status = 0;
  ::waitpid(pid, &status, 0);
  if (!received) {
    return std::nullopt;
  }
  return seen;
}

TEST(ShmDomainTest, GivesTheSameDomainEveryTime) { EXPECT_EQ(shm_domain(), shm_domain()); }

TEST(ShmDomainTest, AProcessThatSharesOurMemoryGetsOurDomain) {
  const std::optional<ChildView> child = look_from_a_child(ShmView::kOurs);
  if (!child) {
    FAIL() << "the child did not report back";
  }

  EXPECT_TRUE(child->reads_our_memory);
  EXPECT_EQ(child->domain, shm_domain());
}

// The container case: the same kernel, so the same boot id, but another /dev/shm.
TEST(ShmDomainTest, AProcessThatCannotReachOurMemoryGetsAnotherDomain) {
  const std::optional<ChildView> child = look_from_a_child(ShmView::kItsOwn);
  if (!child) {
    GTEST_SKIP() << "this machine does not let an unprivileged process mount a /dev/shm";
  }

  EXPECT_FALSE(child->reads_our_memory);
  EXPECT_NE(child->domain, shm_domain());
}

// The other machine or virtual machine case: another kernel, so another boot id, even if
// its /dev/shm happens to have the same device number as ours.
TEST(ShmDomainTest, AnotherBootIdGivesAnotherDomain) {
  EXPECT_NE(shm_domain_of("d78d2e5c-ca29-483d-a9e0-587ea3555e36", 28),
            shm_domain_of("0b6f1c2e-4a1d-4c55-9f0e-2d7c8a1b3e94", 28));
}

}  // namespace
}  // namespace rtbus::detail
