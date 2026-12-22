#pragma once
// Immutable sorted string table. File layout:
//   [data: entries sorted by key][index][bloom filter][footer]
//   entry  = [key bytes][type u8][value bytes]       (bytes = u32 length + data)
//   index  = [count u32] then [first key of block][block offset u64] per block
//   footer = [index offset u64][bloom offset u64][entry count u64][magic u64]
// The index is sparse (one key per kBlockEntries entries), so lookups do a
// binary search in memory and then read and scan a single small block.

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "storage/bloom.h"

namespace kv {

struct Record {
    std::string value;
    bool tombstone = false;
};

using KeyRecord = std::pair<std::string, Record>;

class SSTableBuilder {
public:
    static constexpr size_t kBlockEntries = 16;

    SSTableBuilder(std::string path, size_t expectedKeys);
    ~SSTableBuilder();
    SSTableBuilder(const SSTableBuilder&) = delete;
    SSTableBuilder& operator=(const SSTableBuilder&) = delete;

    // Keys must be added in strictly increasing order.
    void add(const std::string& key, const Record& rec);
    // Writes index, bloom and footer, fsyncs and atomically renames into place.
    void finish();

private:
    void flushBuffer();

    std::string path_;
    std::string tmpPath_;
    int fd_ = -1;
    std::string buffer_;
    uint64_t offset_ = 0;
    uint64_t count_ = 0;
    std::string lastKey_;
    std::vector<std::pair<std::string, uint64_t>> index_;
    BloomFilter bloom_;
    bool finished_ = false;
};

class SSTable {
public:
    // Opens a table and loads its index and bloom filter. Throws on corruption.
    static std::shared_ptr<SSTable> open(const std::string& path, uint64_t seq);
    ~SSTable();
    SSTable(const SSTable&) = delete;
    SSTable& operator=(const SSTable&) = delete;

    std::optional<Record> get(const std::string& key) const;
    // Number of index blocks and access to each one (used by compaction).
    size_t blockCount() const { return index_.size(); }
    std::vector<KeyRecord> readBlock(size_t block) const;

    uint64_t seq() const { return seq_; }
    uint64_t entryCount() const { return entryCount_; }
    const std::string& path() const { return path_; }
    bool bloomMayContain(const std::string& key) const { return bloom_.mayContain(key); }

private:
    SSTable(std::string path, uint64_t seq, BloomFilter bloom)
        : path_(std::move(path)), seq_(seq), bloom_(std::move(bloom)) {}

    std::string path_;
    uint64_t seq_;
    int fd_ = -1;
    uint64_t indexOffset_ = 0;
    uint64_t entryCount_ = 0;
    std::vector<std::pair<std::string, uint64_t>> index_;
    BloomFilter bloom_;
};

}  // namespace kv
