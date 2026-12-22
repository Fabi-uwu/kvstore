#include "raft/storage.h"

#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>

#include "util/coding.h"

namespace kv::raft {

void MemoryStorage::truncateAndAppend(uint64_t fromIndex, const std::vector<Entry>& entries) {
    if (fromIndex == 0 || fromIndex > log_.size() + 1) throw std::out_of_range("bad truncate index");
    log_.resize(fromIndex - 1);
    log_.insert(log_.end(), entries.begin(), entries.end());
}

FileStorage::FileStorage(const std::string& dir, bool sync)
    : metaPath_(dir + "/raft-meta"), logPath_(dir + "/raft-log.log"), sync_(sync) {
    std::filesystem::create_directories(dir);
    std::ifstream meta(metaPath_, std::ios::binary);
    if (meta) {
        std::string data((std::istreambuf_iterator<char>(meta)), std::istreambuf_iterator<char>());
        Decoder d(data);
        if (!d.u64(hs_.term) || !d.u64(hs_.votedFor)) throw std::runtime_error("corrupt " + metaPath_);
    }
    LogContents existing = readLog(logPath_);
    for (const auto& raw : existing.records) {
        auto e = decodeEntry(raw);
        if (!e || e->index != log_.size() + 1) throw std::runtime_error("corrupt " + logPath_);
        log_.push_back(std::move(*e));
    }
    writer_ = std::make_unique<LogWriter>(logPath_, false);
    syncDir(dir);  // make the log file's directory entry durable
}

void FileStorage::saveHardState(const HardState& hs) {
    std::string data;
    putU64(data, hs.term);
    putU64(data, hs.votedFor);
    writeFileAtomic(metaPath_, data);
    hs_ = hs;
}

void FileStorage::truncateAndAppend(uint64_t fromIndex, const std::vector<Entry>& entries) {
    if (fromIndex == 0 || fromIndex > log_.size() + 1) throw std::out_of_range("bad truncate index");
    if (fromIndex <= log_.size()) {
        // Conflict: rewrite the surviving prefix, then reopen for appends.
        log_.resize(fromIndex - 1);
        std::vector<std::string> records;
        records.reserve(log_.size());
        for (const auto& e : log_) records.push_back(encodeEntry(e));
        writer_.reset();
        rewriteLog(logPath_, records);
        writer_ = std::make_unique<LogWriter>(logPath_, false);
    }
    for (const auto& e : entries) {
        writer_->append(encodeEntry(e));
        log_.push_back(e);
    }
    if (sync_ && !entries.empty()) writer_->sync();  // one fsync per batch
}

}  // namespace kv::raft
