#pragma once
// Log-structured merge-tree key-value engine.
//
// Write path: append to the write-ahead log, then insert into the skip-list
// memtable. When the memtable exceeds `memtableBytes` it is flushed to a new
// SSTable and the MANIFEST (ordered list of live tables) is rewritten atomically.
// Read path: memtable, then SSTables newest to oldest; bloom filters skip
// tables that cannot hold the key. A background thread merges all tables into
// one when there are `compactionTrigger` of them, dropping overwritten values
// and tombstones.
//
// Crash safety: every file becomes visible through an atomic rename, and the
// MANIFEST is the single source of truth for which tables are live, so a crash
// at any point leaves either the old or the new state, never a mix.

#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "storage/skiplist.h"
#include "storage/sstable.h"
#include "storage/wal.h"

namespace kv {

struct EngineOptions {
    size_t memtableBytes = 4 * 1024 * 1024;
    bool syncWrites = false;  // fsync the WAL on every write (durable across power loss)
    size_t compactionTrigger = 4;
    bool backgroundCompaction = true;
};

struct EngineStats {
    size_t tables = 0;
    size_t memtableEntries = 0;
    uint64_t flushes = 0;
    uint64_t compactions = 0;
};

class Engine {
public:
    explicit Engine(std::string dir, EngineOptions options = {});
    ~Engine();
    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    void put(const std::string& key, const std::string& value);
    void del(const std::string& key);
    std::optional<std::string> get(const std::string& key) const;
    // Live entries with start <= key < end (end empty = unbounded), at most `limit`.
    std::vector<std::pair<std::string, std::string>> scan(const std::string& start,
                                                          const std::string& end,
                                                          size_t limit) const;

    void flush();
    // Runs a full compaction synchronously (useful for tests and tools).
    void compact();
    EngineStats stats() const;

private:
    void write(const std::string& key, Record rec);
    void recover();
    void flushLocked(uint64_t fileNo);
    void rotateWalLocked();
    void writeManifestLocked() const;
    void compactionLoop();
    bool runCompaction();

    std::string walPath(uint64_t n) const;
    std::string sstPath(uint64_t n) const;

    const std::string dir_;
    const EngineOptions options_;

    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::unique_ptr<SkipList<Record>> memtable_;
    size_t memBytes_ = 0;
    std::unique_ptr<LogWriter> wal_;
    uint64_t walNo_ = 0;
    uint64_t nextFileNo_ = 1;
    std::vector<std::shared_ptr<SSTable>> tables_;  // newest first
    EngineStats stats_;
    bool stop_ = false;
    std::mutex compactMu_;  // serializes compactions
    std::thread compactor_;
};

}  // namespace kv
