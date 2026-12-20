#include "rtbus/detail/shm_domain.hpp"

#include <gtest/gtest.h>
#include <sched.h>
#include <sys/mount.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <optional>

namespace rtbus::detail {
namespace {

enum class ShmView : std::uint8_t { kOurs, kItsOwn };

constexpr int kNoPrivateShm = 2;

// Forks a child, gives it a /dev/shm of its own if asked (as a container gets), and returns
// the domain it computes. Returns nullopt if this machine does not let an unprivileged
// process mount one. The test must be single-threaded when it forks.
std::optional<std::uint64_t> domain_of_a_child(ShmView view) {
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
    const std::uint64_t domain = shm_domain();
    const bool sent = ::write(ends[1], &domain, sizeof(domain)) == sizeof(domain);
    ::_exit(sent ? 0 : 1);
  }
  ::close(ends[1]);
  std::uint64_t domain = 0;
  const bool received = ::read(ends[0], &domain, sizeof(domain)) == sizeof(domain);
  ::close(ends[0]);
  int status = 0;
  ::waitpid(pid, &status, 0);
  if (!received) {
    return std::nullopt;
  }
  return domain;
}

TEST(ShmDomainTest, GivesTheSameDomainEveryTime) { EXPECT_EQ(shm_domain(), shm_domain()); }

TEST(ShmDomainTest, AnotherProcessThatSeesOurShmGetsOurDomain) {
  EXPECT_EQ(domain_of_a_child(ShmView::kOurs), shm_domain());
}

// The container case: the same kernel, so the same boot id, but another /dev/shm.
TEST(ShmDomainTest, AProcessWithAShmOfItsOwnGetsAnotherDomain) {
  const std::optional<std::uint64_t> theirs = domain_of_a_child(ShmView::kItsOwn);
  if (!theirs) {
    GTEST_SKIP() << "this machine does not let an unprivileged process mount a /dev/shm";
  }

  EXPECT_NE(*theirs, shm_domain());
}

// The other machine or virtual machine case: another kernel, so another boot id, even if
// its /dev/shm happens to have the same device number as ours.
TEST(ShmDomainTest, AnotherBootIdGivesAnotherDomain) {
  EXPECT_NE(shm_domain_of("d78d2e5c-ca29-483d-a9e0-587ea3555e36", 28),
            shm_domain_of("0b6f1c2e-4a1d-4c55-9f0e-2d7c8a1b3e94", 28));
}

}  // namespace
}  // namespace rtbus::detail
