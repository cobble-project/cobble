#pragma once

#include <cstddef>
#include <cstdint>

namespace cobble {

enum class MemtableType : std::uint8_t {
  kHash = 0,
  kSkiplist = 1,
  kVec = 2,
  kAdaptive = 3,
};

// Current targets and accounted usage for one writable database, not process
// RSS.
struct MemoryUsage {
  std::uint64_t block_cache_size_bytes = 0;
  std::uint64_t block_cache_used_bytes = 0;
  std::size_t memtable_buffer_count = 0;
  std::uint64_t memtable_budget_bytes = 0;
  std::uint64_t memtable_used_bytes = 0;
};

}  // namespace cobble
