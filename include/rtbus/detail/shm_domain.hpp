#pragma once

#include <sys/types.h>

#include <cstdint>
#include <string>

namespace rtbus::detail {

// Which processes can open the same shared memory: those running on one kernel (the same
// boot id) that see the same /dev/shm (the same device number). Two containers on one
// machine each mount a /dev/shm of their own, so they get different domains, as two
// machines do; a machine id would wrongly put them in one.
[[nodiscard]] std::uint64_t shm_domain();

// The domain of a given boot id and /dev/shm device: shm_domain() reads both and calls this.
[[nodiscard]] std::uint64_t shm_domain_of(const std::string& boot_id, dev_t shm_device);

}  // namespace rtbus::detail
