#pragma once
// Raft's persistent state: current term, vote, and the log. Raft is only safe
// if these are durable before a node answers an RPC, so the core writes through
// this interface synchronously.

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "raft/message.h"
#include "storage/wal.h"

namespace kv::raft {

struct HardState {
    uint64_t term = 0;
    uint64_t votedFor = 0;  // 0 = none
};

class Storage {
public:
    virtual ~Storage() = default;
    virtual HardState hardState() const = 0;
    virtual void saveHardState(const HardState& hs) = 0;
    // Log entries; entries()[i] has index i + 1.
    virtual const std::vector<Entry>& entries() const = 0;
    // Drops every entry with index >= fromIndex, then appends `entries`.
    virtual void truncateAndAppend(uint64_t fromIndex, const std::vector<Entry>& entries) = 0;
};

class MemoryStorage : public Storage {
public:
    HardState hardState() const override { return hs_; }
    void saveHardState(const HardState& hs) override { hs_ = hs; }
    const std::vector<Entry>& entries() const override { return log_; }
    void truncateAndAppend(uint64_t fromIndex, const std::vector<Entry>& entries) override;

private:
    HardState hs_;
    std::vector<Entry> log_;
};

// Durable storage: hard state in a small file replaced atomically, log entries
// in a checksummed append-only log (rewritten only when a conflict truncates it).
class FileStorage : public Storage {
public:
    FileStorage(const std::string& dir, bool sync);
    HardState hardState() const override { return hs_; }
    void saveHardState(const HardState& hs) override;
    const std::vector<Entry>& entries() const override { return log_; }
    void truncateAndAppend(uint64_t fromIndex, const std::vector<Entry>& entries) override;

private:
    std::string metaPath_;
    std::string logPath_;
    bool sync_;
    HardState hs_;
    std::vector<Entry> log_;
    std::unique_ptr<LogWriter> writer_;
};

}  // namespace kv::raft
