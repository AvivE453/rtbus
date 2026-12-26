#include "rtbus/detail/shm_domain.hpp"

#include <sys/stat.h>

#include <cerrno>
#include <fstream>
#include <stdexcept>
#include <system_error>

#include "rtbus/detail/message_type.hpp"

namespace rtbus::detail {
namespace {

// Random, made anew by the kernel at every boot, and the same for every process on it,
// containers included.
std::string read_boot_id() {
  std::ifstream file("/proc/sys/kernel/random/boot_id");
  std::string boot_id;
  if (!std::getline(file, boot_id) || boot_id.empty()) {
    throw std::runtime_error("rtbus: cannot read /proc/sys/kernel/random/boot_id");
  }
  return boot_id;
}

dev_t shm_device() {
  struct stat info {};
  if (::stat("/dev/shm", &info) != 0) {
    throw std::system_error(errno, std::generic_category(), "rtbus: cannot stat /dev/shm");
  }
  return info.st_dev;
}

}  // namespace

std::uint64_t shm_domain() { return shm_domain_of(read_boot_id(), shm_device()); }

std::uint64_t shm_domain_of(const std::string& boot_id, dev_t shm_device) {
  const std::string key = boot_id + ":" + std::to_string(shm_device);
  return fnv1a(key.data(), key.size());
}

}  // namespace rtbus::detail
