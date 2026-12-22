#include "storage/sstable.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <stdexcept>

#include "storage/wal.h"
#include "util/coding.h"

namespace kv {
namespace {

constexpr uint64_t kMagic = 0x4b56535354424c31ull;  // "KVSSTBL1"
constexpr size_t kFooterSize = 32;
constexpr size_t kFlushThreshold = 64 * 1024;

[[noreturn]] void fail(const std::string& what) {
    throw std::runtime_error(what + (errno ? std::string(": ") + std::strerror(errno) : ""));
}

std::string preadExact(int fd, uint64_t offset, size_t len, const std::string& path) {
    std::string buf(len, '\0');
    size_t done = 0;
    while (done < len) {
        ssize_t n = ::pread(fd, buf.data() + done, len - done, static_cast<off_t>(offset + done));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) fail("short read " + path);
        done += static_cast<size_t>(n);
    }
    return buf;
}

bool decodeEntry(Decoder& d, KeyRecord& out) {
    uint8_t type = 0;
    if (!d.bytes(out.first) || !d.u8(type) || !d.bytes(out.second.value) || type > 1) return false;
    out.second.tombstone = type == 1;
    return true;
}

}  // namespace

// ---------------------------------------------------------------- builder

SSTableBuilder::SSTableBuilder(std::string path, size_t expectedKeys)
    : path_(std::move(path)), tmpPath_(path_ + ".tmp"), bloom_(std::max<size_t>(expectedKeys, 1)) {
    fd_ = ::open(tmpPath_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd_ < 0) fail("open " + tmpPath_);
}

SSTableBuilder::~SSTableBuilder() {
    if (fd_ >= 0) ::close(fd_);
    if (!finished_) std::filesystem::remove(tmpPath_);
}

void SSTableBuilder::add(const std::string& key, const Record& rec) {
    if (count_ > 0 && key <= lastKey_) throw std::logic_error("SSTable keys must be strictly increasing");
    if (count_ % kBlockEntries == 0) index_.emplace_back(key, offset_ + buffer_.size());
    putBytes(buffer_, key);
    putU8(buffer_, rec.tombstone ? 1 : 0);
    putBytes(buffer_, rec.value);
    bloom_.add(key);
    lastKey_ = key;
    ++count_;
    if (buffer_.size() >= kFlushThreshold) flushBuffer();
}

void SSTableBuilder::flushBuffer() {
    size_t done = 0;
    while (done < buffer_.size()) {
        ssize_t n = ::write(fd_, buffer_.data() + done, buffer_.size() - done);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) fail("write " + tmpPath_);
        done += static_cast<size_t>(n);
    }
    offset_ += buffer_.size();
    buffer_.clear();
}

void SSTableBuilder::finish() {
    uint64_t indexOffset = offset_ + buffer_.size();
    putU32(buffer_, static_cast<uint32_t>(index_.size()));
    for (const auto& [key, off] : index_) {
        putBytes(buffer_, key);
        putU64(buffer_, off);
    }
    uint64_t bloomOffset = offset_ + buffer_.size();
    putBytes(buffer_, bloom_.serialize());
    putU64(buffer_, indexOffset);
    putU64(buffer_, bloomOffset);
    putU64(buffer_, count_);
    putU64(buffer_, kMagic);
    flushBuffer();
    if (::fsync(fd_) != 0) fail("fsync " + tmpPath_);
    ::close(fd_);
    fd_ = -1;
    if (::rename(tmpPath_.c_str(), path_.c_str()) != 0) fail("rename " + tmpPath_);
    auto dir = std::filesystem::path(path_).parent_path();
    syncDir(dir.empty() ? "." : dir.string());
    finished_ = true;
}

// ---------------------------------------------------------------- reader

std::shared_ptr<SSTable> SSTable::open(const std::string& path, uint64_t seq) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("open " + path);
    off_t size = ::lseek(fd, 0, SEEK_END);
    if (size < static_cast<off_t>(kFooterSize)) {
        ::close(fd);
        throw std::runtime_error("sstable too small: " + path);
    }
    std::string footer;
    std::string meta;
    try {
        footer = preadExact(fd, static_cast<uint64_t>(size) - kFooterSize, kFooterSize, path);
    } catch (...) {
        ::close(fd);
        throw;
    }
    uint64_t indexOffset = decodeU64(footer.data());
    uint64_t bloomOffset = decodeU64(footer.data() + 8);
    uint64_t count = decodeU64(footer.data() + 16);
    uint64_t magic = decodeU64(footer.data() + 24);
    uint64_t metaEnd = static_cast<uint64_t>(size) - kFooterSize;
    if (magic != kMagic || indexOffset > bloomOffset || bloomOffset > metaEnd) {
        ::close(fd);
        throw std::runtime_error("corrupt sstable footer: " + path);
    }
    try {
        meta = preadExact(fd, indexOffset, metaEnd - indexOffset, path);
    } catch (...) {
        ::close(fd);
        throw;
    }

    std::string_view metaView(meta);
    Decoder idx(metaView.substr(0, bloomOffset - indexOffset));
    uint32_t n = 0;
    std::vector<std::pair<std::string, uint64_t>> index;
    bool ok = idx.u32(n);
    for (uint32_t i = 0; ok && i < n; ++i) {
        std::string key;
        uint64_t off = 0;
        ok = idx.bytes(key) && idx.u64(off) && off < indexOffset;
        if (ok) index.emplace_back(std::move(key), off);
    }
    Decoder bloomDec(metaView.substr(bloomOffset - indexOffset));
    std::string bloomBytes;
    BloomFilter bloom(1);
    ok = ok && bloomDec.bytes(bloomBytes) && BloomFilter::deserialize(bloomBytes, bloom);
    if (!ok) {
        ::close(fd);
        throw std::runtime_error("corrupt sstable metadata: " + path);
    }

    std::shared_ptr<SSTable> t(new SSTable(path, seq, std::move(bloom)));
    t->fd_ = fd;
    t->indexOffset_ = indexOffset;
    t->entryCount_ = count;
    t->index_ = std::move(index);
    return t;
}

SSTable::~SSTable() {
    if (fd_ >= 0) ::close(fd_);
}

std::vector<KeyRecord> SSTable::readBlock(size_t block) const {
    uint64_t begin = index_[block].second;
    uint64_t end = block + 1 < index_.size() ? index_[block + 1].second : indexOffset_;
    std::string data = preadExact(fd_, begin, end - begin, path_);
    Decoder d(data);
    std::vector<KeyRecord> out;
    while (!d.empty()) {
        KeyRecord kr;
        if (!decodeEntry(d, kr)) throw std::runtime_error("corrupt sstable block: " + path_);
        out.push_back(std::move(kr));
    }
    return out;
}

std::optional<Record> SSTable::get(const std::string& key) const {
    if (index_.empty() || !bloom_.mayContain(key)) return std::nullopt;
    // Last block whose first key <= key.
    auto it = std::upper_bound(index_.begin(), index_.end(), key,
                               [](const std::string& k, const auto& e) { return k < e.first; });
    if (it == index_.begin()) return std::nullopt;
    size_t block = static_cast<size_t>(std::distance(index_.begin(), it)) - 1;
    for (auto& kr : readBlock(block)) {
        if (kr.first == key) return std::move(kr.second);
        if (kr.first > key) break;
    }
    return std::nullopt;
}

}  // namespace kv
