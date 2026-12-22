#pragma once
// Little-endian binary encoding helpers shared by the WAL, SSTables and the
// Raft wire format. Decoder never reads past the end of its input: every read
// returns false on truncation so corrupt or partial data is rejected, not trusted.

#include <cstdint>
#include <string>
#include <string_view>

namespace kv {

inline void putU8(std::string& out, uint8_t v) { out.push_back(static_cast<char>(v)); }

inline void putU32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}

inline void putU64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}

inline void putBytes(std::string& out, std::string_view s) {
    putU32(out, static_cast<uint32_t>(s.size()));
    out.append(s.data(), s.size());
}

inline uint32_t decodeU32(const char* p) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(p[i])) << (8 * i);
    return v;
}

inline uint64_t decodeU64(const char* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (8 * i);
    return v;
}

class Decoder {
public:
    explicit Decoder(std::string_view data) : data_(data) {}

    bool u8(uint8_t& v) {
        if (data_.size() < 1) return false;
        v = static_cast<uint8_t>(data_[0]);
        data_.remove_prefix(1);
        return true;
    }
    bool u32(uint32_t& v) {
        if (data_.size() < 4) return false;
        v = decodeU32(data_.data());
        data_.remove_prefix(4);
        return true;
    }
    bool u64(uint64_t& v) {
        if (data_.size() < 8) return false;
        v = decodeU64(data_.data());
        data_.remove_prefix(8);
        return true;
    }
    bool bytes(std::string& v) {
        uint32_t n = 0;
        if (!u32(n) || data_.size() < n) return false;
        v.assign(data_.data(), n);
        data_.remove_prefix(n);
        return true;
    }
    bool empty() const { return data_.empty(); }
    size_t remaining() const { return data_.size(); }

private:
    std::string_view data_;
};

}  // namespace kv
