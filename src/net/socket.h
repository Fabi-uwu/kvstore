#pragma once
// Thin RAII wrapper over POSIX TCP sockets plus the two wire formats used by
// the server: length-prefixed binary frames (node <-> node) and text lines
// (client <-> node).

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace kv::net {

class Socket {
public:
    Socket() = default;
    explicit Socket(int fd) : fd_(fd) {}
    ~Socket() { close(); }
    Socket(Socket&& o) noexcept : fd_(o.fd_) { o.fd_ = -1; }
    Socket& operator=(Socket&& o) noexcept {
        if (this != &o) {
            close();
            fd_ = o.fd_;
            o.fd_ = -1;
        }
        return *this;
    }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    int fd() const { return fd_; }
    bool valid() const { return fd_ >= 0; }
    void close();

private:
    int fd_ = -1;
};

// Throws std::runtime_error if the address cannot be bound.
Socket listenOn(const std::string& host, uint16_t port);
// Returns an invalid socket on failure (interrupted or listener closed).
Socket acceptConn(const Socket& listener);
std::optional<Socket> connectTo(const std::string& host, uint16_t port, int timeoutMs);

bool sendAll(const Socket& s, std::string_view data);

constexpr uint32_t kMaxFrameBytes = 64 * 1024 * 1024;
bool sendFrame(const Socket& s, std::string_view payload);
bool recvFrame(const Socket& s, std::string& payload);

// Buffered line reader; strips the trailing "\n" (and "\r").
class LineReader {
public:
    explicit LineReader(const Socket& s, size_t maxLine) : sock_(s), maxLine_(maxLine) {}
    // False on EOF, error, or a line longer than maxLine.
    bool readLine(std::string& line);

private:
    const Socket& sock_;
    size_t maxLine_;
    std::string buf_;
};

}  // namespace kv::net
