#include "storage/bloom.h"

#include <algorithm>
#include <cmath>

#include "util/coding.h"

namespace kv {

uint64_t hash64(std::string_view key) {
    // FNV-1a followed by a splitmix64 finalizer for good bit dispersion.
    uint64_t h = 1469598103934665603ull;
    for (unsigned char c : key) {
        h ^= c;
        h *= 1099511628211ull;
    }
    h ^= h >> 30;
    h *= 0xbf58476d1ce4e5b9ull;
    h ^= h >> 27;
    h *= 0x94d049bb133111ebull;
    h ^= h >> 31;
    return h;
}

BloomFilter::BloomFilter(size_t expectedKeys, int bitsPerKey) {
    size_t bits = std::max<size_t>(64, expectedKeys * static_cast<size_t>(bitsPerKey));
    bits_.assign((bits + 7) / 8, '\0');
    // Optimal k = bitsPerKey * ln 2, clamped to a sane range.
    numHashes_ = static_cast<uint32_t>(std::clamp(std::lround(bitsPerKey * 0.69), 1L, 30L));
}

void BloomFilter::add(std::string_view key) {
    // Double hashing (Kirsch–Mitzenmacher): h_i = h1 + i*h2.
    uint64_t h = hash64(key);
    uint64_t delta = (h >> 33) | (h << 31);
    uint64_t nbits = bits_.size() * 8;
    for (uint32_t i = 0; i < numHashes_; ++i) {
        uint64_t bit = h % nbits;
        bits_[bit / 8] = static_cast<char>(bits_[bit / 8] | (1 << (bit % 8)));
        h += delta;
    }
}

bool BloomFilter::mayContain(std::string_view key) const {
    uint64_t h = hash64(key);
    uint64_t delta = (h >> 33) | (h << 31);
    uint64_t nbits = bits_.size() * 8;
    for (uint32_t i = 0; i < numHashes_; ++i) {
        uint64_t bit = h % nbits;
        if ((bits_[bit / 8] & (1 << (bit % 8))) == 0) return false;
        h += delta;
    }
    return true;
}

std::string BloomFilter::serialize() const {
    std::string out;
    putU32(out, numHashes_);
    putBytes(out, bits_);
    return out;
}

bool BloomFilter::deserialize(std::string_view data, BloomFilter& out) {
    Decoder d(data);
    BloomFilter f;
    if (!d.u32(f.numHashes_) || !d.bytes(f.bits_) || f.bits_.empty() || f.numHashes_ == 0 ||
        f.numHashes_ > 30) {
        return false;
    }
    out = std::move(f);
    return true;
}

}  // namespace kv
