#pragma once
// Append-only record log with per-record CRC32. Used for the storage engine's
// write-ahead log and for the Raft log. Record layout:
//   [crc32 u32][length u32][payload bytes]
// A crash can leave a torn record at the tail; readers stop at the first record
// that is truncated or fails its checksum, and writers cut that tail off before
// appending so new records are never hidden behind garbage.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kv {

struct LogContents {
    std::vector<std::string> records;
    uint64_t validBytes = 0;   // length of the prefix made of intact records
    bool hadCorruptTail = false;
};

// Reads every intact record. A missing file yields an empty log.
LogContents readLog(const std::string& path);

class LogWriter {
public:
    // Opens (creating if needed) and truncates any torn tail.
    explicit LogWriter(const std::string& path, bool syncEachWrite);
    ~LogWriter();
    LogWriter(const LogWriter&) = delete;
    LogWriter& operator=(const LogWriter&) = delete;

    void append(std::string_view payload);
    void sync();
    const std::string& path() const { return path_; }

private:
    std::string path_;
    int fd_ = -1;
    bool syncEachWrite_;
};

// Atomically replaces `path` with a log containing exactly `records`
// (write to a temp file, fsync, rename).
void rewriteLog(const std::string& path, const std::vector<std::string>& records);

// Writes `data` to `path` atomically via temp file + fsync + rename.
void writeFileAtomic(const std::string& path, std::string_view data);

// fsyncs a directory so a rename/create inside it is durable.
void syncDir(const std::string& dir);

}  // namespace kv
