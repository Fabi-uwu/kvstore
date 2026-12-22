#include "storage/wal.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>

#include "util/coding.h"
#include "util/crc32.h"

namespace kv {
namespace {

constexpr size_t kHeaderSize = 8;

[[noreturn]] void throwErrno(const std::string& what) {
    throw std::runtime_error(what + ": " + std::strerror(errno));
}

void writeAll(int fd, const char* data, size_t len, const std::string& path) {
    while (len > 0) {
        ssize_t n = ::write(fd, data, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            throwErrno("write " + path);
        }
        data += n;
        len -= static_cast<size_t>(n);
    }
}

std::string encodeRecord(std::string_view payload) {
    std::string rec;
    rec.reserve(kHeaderSize + payload.size());
    putU32(rec, crc32(payload.data(), payload.size()));
    putU32(rec, static_cast<uint32_t>(payload.size()));
    rec.append(payload.data(), payload.size());
    return rec;
}

std::string parentDir(const std::string& path) {
    auto parent = std::filesystem::path(path).parent_path();
    return parent.empty() ? "." : parent.string();
}

}  // namespace

LogContents readLog(const std::string& path) {
    LogContents out;
    std::ifstream in(path, std::ios::binary);
    if (!in) return out;
    std::string data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());

    size_t pos = 0;
    while (pos + kHeaderSize <= data.size()) {
        uint32_t crc = decodeU32(data.data() + pos);
        uint32_t len = decodeU32(data.data() + pos + 4);
        if (pos + kHeaderSize + len > data.size()) break;  // truncated record
        const char* payload = data.data() + pos + kHeaderSize;
        if (crc32(payload, len) != crc) break;  // torn or corrupted record
        out.records.emplace_back(payload, len);
        pos += kHeaderSize + len;
    }
    out.validBytes = pos;
    out.hadCorruptTail = pos != data.size();
    return out;
}

LogWriter::LogWriter(const std::string& path, bool syncEachWrite)
    : path_(path), syncEachWrite_(syncEachWrite) {
    LogContents existing = readLog(path);
    fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT, 0644);
    if (fd_ < 0) throwErrno("open " + path);
    if (::ftruncate(fd_, static_cast<off_t>(existing.validBytes)) != 0) throwErrno("truncate " + path);
    if (::lseek(fd_, 0, SEEK_END) < 0) throwErrno("seek " + path);
}

LogWriter::~LogWriter() {
    if (fd_ >= 0) ::close(fd_);
}

void LogWriter::append(std::string_view payload) {
    std::string rec = encodeRecord(payload);
    writeAll(fd_, rec.data(), rec.size(), path_);
    if (syncEachWrite_) sync();
}

void LogWriter::sync() {
    if (::fsync(fd_) != 0) throwErrno("fsync " + path_);
}

void writeFileAtomic(const std::string& path, std::string_view data) {
    std::string tmp = path + ".tmp";
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throwErrno("open " + tmp);
    try {
        writeAll(fd, data.data(), data.size(), tmp);
        if (::fsync(fd) != 0) throwErrno("fsync " + tmp);
    } catch (...) {
        ::close(fd);
        throw;
    }
    ::close(fd);
    if (::rename(tmp.c_str(), path.c_str()) != 0) throwErrno("rename " + tmp);
    syncDir(parentDir(path));
}

void rewriteLog(const std::string& path, const std::vector<std::string>& records) {
    std::string data;
    for (const auto& r : records) data += encodeRecord(r);
    writeFileAtomic(path, data);
}

void syncDir(const std::string& dir) {
    int fd = ::open(dir.c_str(), O_RDONLY);
    if (fd < 0) throwErrno("open dir " + dir);
    ::fsync(fd);  // best effort: some filesystems reject fsync on directories
    ::close(fd);
}

}  // namespace kv
