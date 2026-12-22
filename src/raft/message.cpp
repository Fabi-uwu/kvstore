#include "raft/message.h"

#include "util/coding.h"

namespace kv::raft {
namespace {

constexpr uint32_t kMaxEntriesPerMessage = 4096;
constexpr size_t kMinEncodedEntry = 8 + 8 + 4;  // term, index, empty data

void putEntry(std::string& out, const Entry& e) {
    putU64(out, e.term);
    putU64(out, e.index);
    putBytes(out, e.data);
}

bool readEntry(Decoder& d, Entry& e) { return d.u64(e.term) && d.u64(e.index) && d.bytes(e.data); }

}  // namespace

std::string encodeEntry(const Entry& e) {
    std::string out;
    putEntry(out, e);
    return out;
}

std::optional<Entry> decodeEntry(const std::string& data) {
    Decoder d(data);
    Entry e;
    if (!readEntry(d, e) || !d.empty()) return std::nullopt;
    return e;
}

std::string encodeMessage(const Message& m) {
    std::string out;
    putU8(out, static_cast<uint8_t>(m.type));
    putU64(out, m.from);
    putU64(out, m.to);
    putU64(out, m.term);
    putU64(out, m.lastLogIndex);
    putU64(out, m.lastLogTerm);
    putU8(out, m.success ? 1 : 0);
    putU64(out, m.prevLogIndex);
    putU64(out, m.prevLogTerm);
    putU64(out, m.leaderCommit);
    putU64(out, m.matchIndex);
    putU64(out, m.conflictIndex);
    putU32(out, static_cast<uint32_t>(m.entries.size()));
    for (const auto& e : m.entries) putEntry(out, e);
    return out;
}

std::optional<Message> decodeMessage(const std::string& data) {
    Decoder d(data);
    Message m;
    uint8_t type = 0;
    uint8_t success = 0;
    uint32_t n = 0;
    bool ok = d.u8(type) && d.u64(m.from) && d.u64(m.to) && d.u64(m.term) && d.u64(m.lastLogIndex) &&
              d.u64(m.lastLogTerm) && d.u8(success) && d.u64(m.prevLogIndex) && d.u64(m.prevLogTerm) &&
              d.u64(m.leaderCommit) && d.u64(m.matchIndex) && d.u64(m.conflictIndex) && d.u32(n);
    // Bound n by the bytes actually present, so a tiny frame cannot request a huge allocation.
    if (!ok || type < 1 || type > 4 || success > 1 || n > kMaxEntriesPerMessage ||
        n > d.remaining() / kMinEncodedEntry) {
        return std::nullopt;
    }
    m.type = static_cast<MsgType>(type);
    m.success = success == 1;
    m.entries.resize(n);
    for (auto& e : m.entries) {
        if (!readEntry(d, e)) return std::nullopt;
    }
    if (!d.empty()) return std::nullopt;
    return m;
}

}  // namespace kv::raft
