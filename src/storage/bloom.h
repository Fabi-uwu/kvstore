#pragma once
// Bloom filter stored inside each SSTable so point lookups can skip tables
// that definitely do not contain a key (no false negatives, ~1% false positives
// at 10 bits per key).

#include <cstdint>
#include <string>
#include <string_view>

namespace kv {

class BloomFilter {
public:
    // Builds an empty filter sized for `expectedKeys` keys.
    BloomFilter(size_t expectedKeys, int bitsPerKey = 10);

    // Restores a filter previously produced by serialize(). Returns false if malformed.
    static bool deserialize(std::string_view data, BloomFilter& out);

    void add(std::string_view key);
    bool mayContain(std::string_view key) const;
    std::string serialize() const;

private:
    BloomFilter() = default;

    std::string bits_;
    uint32_t numHashes_ = 1;
};

uint64_t hash64(std::string_view key);

}  // namespace kv
