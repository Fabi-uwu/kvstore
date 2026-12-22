#pragma once
#include <cstddef>
#include <cstdint>

namespace kv {

// CRC-32 (IEEE 802.3), used to detect torn or corrupted log records.
uint32_t crc32(const void* data, size_t len);

}  // namespace kv
