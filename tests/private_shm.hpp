#pragma once

#include <fcntl.h>
#include <sched.h>
#include <sys/mount.h>
#include <sys/wait.h>
#include <unistd.h>

#include <string>

#include "rtbus/file_descriptor.hpp"

namespace rtbus::test_support {

inline bool write_whole(const char* path, const std::string& text) {
  const FileDescriptor file(::open(path, O_WRONLY | O_CLOEXEC));
  return file.get() >= 0 &&
         ::write(file.get(), text.data(), text.size()) == static_cast<ssize_t>(text.size());
}

// Gives this process a /dev/shm of its own, new and empty, as a container gets: the same
// kernel, so the same boot id, but shared memory no other process can reach. A user namespace
// makes the process root over a mount namespace of its own without being root on the machine;
// the new tmpfs is seen there only, and everyone else's /dev/shm stays. Our user and group are
// mapped into the namespace as themselves: without a mapping, creating a file there fails with
// EOVERFLOW, since the file's owner has no name inside it.
//
// Call it only in a forked child: the kernel refuses a new user namespace to a process with
// more than one thread. False if this machine does not allow it to an unprivileged process.
inline bool take_a_private_shm() {
  const std::string user = std::to_string(::getuid());
  const std::string group = std::to_string(::getgid());
  return ::unshare(CLONE_NEWUSER | CLONE_NEWNS) == 0 &&
         write_whole("/proc/self/uid_map", user + " " + user + " 1") &&
         // An unprivileged process may map its group only once it gives up setgroups().
         write_whole("/proc/self/setgroups", "deny") &&
         write_whole("/proc/self/gid_map", group + " " + group + " 1") &&
         ::mount(nullptr, "/", nullptr, MS_REC | MS_PRIVATE, nullptr) == 0 &&
         ::mount("tmpfs", "/dev/shm", "tmpfs", 0, nullptr) == 0;
}

// Whether a forked child can take_a_private_shm(). Not where unprivileged user namespaces are
// turned off, nor under ThreadSanitizer, whose runtime starts a thread in every child. Fork
// only while the test is single-threaded.
inline bool a_child_can_take_a_private_shm() {
  const pid_t pid = ::fork();
  if (pid == 0) {
    ::_exit(take_a_private_shm() ? 0 : 1);
  }
  int status = 0;
  return pid > 0 && ::waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
         WEXITSTATUS(status) == 0;
}

}  // namespace rtbus::test_support
