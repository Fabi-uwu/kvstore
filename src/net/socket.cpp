#include "net/socket.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <sys/time.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>

#include "util/coding.h"

namespace kv::net {
namespace {

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;  // macOS: SO_NOSIGPIPE is set per socket instead
#endif

void configure(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));  // small RPCs: no Nagle delay
#ifdef SO_NOSIGPIPE
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
}

bool resolve(const std::string& host, uint16_t port, sockaddr_in& addr) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || !res) return false;
    std::memcpy(&addr, res->ai_addr, sizeof(addr));
    freeaddrinfo(res);
    return true;
}

bool recvExact(const Socket& s, char* out, size_t len) {
    while (len > 0) {
        ssize_t n = ::recv(s.fd(), out, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        out += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

}  // namespace

void Socket::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

Socket listenOn(const std::string& host, uint16_t port) {
    sockaddr_in addr{};
    if (!resolve(host, port, addr)) throw std::runtime_error("cannot resolve " + host);
    Socket s(::socket(AF_INET, SOCK_STREAM, 0));
    if (!s.valid()) throw std::runtime_error(std::string("socket: ") + std::strerror(errno));
    int one = 1;
    setsockopt(s.fd(), SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (::bind(s.fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 || ::listen(s.fd(), 128) != 0) {
        throw std::runtime_error("cannot listen on " + host + ":" + std::to_string(port) + ": " +
                                 std::strerror(errno));
    }
    return s;
}

Socket acceptConn(const Socket& listener) {
    while (true) {
        int fd = ::accept(listener.fd(), nullptr, nullptr);
        if (fd >= 0) {
            configure(fd);
            return Socket(fd);
        }
        if (errno != EINTR && errno != ECONNABORTED) return Socket();
    }
}

std::optional<Socket> connectTo(const std::string& host, uint16_t port, int timeoutMs) {
    sockaddr_in addr{};
    if (!resolve(host, port, addr)) return std::nullopt;
    Socket s(::socket(AF_INET, SOCK_STREAM, 0));
    if (!s.valid()) return std::nullopt;
    // Non-blocking connect so a dead peer costs at most timeoutMs, not the OS default.
    int flags = fcntl(s.fd(), F_GETFL, 0);
    fcntl(s.fd(), F_SETFL, flags | O_NONBLOCK);
    int rc = ::connect(s.fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc != 0 && errno != EINPROGRESS) return std::nullopt;
    if (rc != 0) {
        pollfd pfd{s.fd(), POLLOUT, 0};
        if (::poll(&pfd, 1, timeoutMs) != 1) return std::nullopt;
        int err = 0;
        socklen_t len = sizeof(err);
        if (getsockopt(s.fd(), SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) return std::nullopt;
    }
    fcntl(s.fd(), F_SETFL, flags);
    configure(s.fd());
    return s;
}

bool sendAll(const Socket& s, std::string_view data) {
    while (!data.empty()) {
        ssize_t n = ::send(s.fd(), data.data(), data.size(), kSendFlags);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        data.remove_prefix(static_cast<size_t>(n));
    }
    return true;
}

bool sendFrame(const Socket& s, std::string_view payload) {
    if (payload.size() > kMaxFrameBytes) return false;
    std::string frame;
    frame.reserve(4 + payload.size());
    putU32(frame, static_cast<uint32_t>(payload.size()));
    frame.append(payload.data(), payload.size());
    return sendAll(s, frame);
}

bool recvFrame(const Socket& s, std::string& payload) {
    char header[4];
    if (!recvExact(s, header, 4)) return false;
    uint32_t len = decodeU32(header);
    if (len > kMaxFrameBytes) return false;  // refuse absurd sizes from a bad peer
    // Grow as bytes actually arrive: a 4-byte header alone must not make us
    // allocate the whole frame.
    constexpr size_t kChunk = 64 * 1024;
    payload.clear();
    while (payload.size() < len) {
        size_t n = std::min<size_t>(kChunk, len - payload.size());
        size_t old = payload.size();
        payload.resize(old + n);
        if (!recvExact(s, payload.data() + old, n)) return false;
    }
    return true;
}

void setRecvTimeout(const Socket& s, int seconds) {
    timeval tv{};
    tv.tv_sec = seconds;
    setsockopt(s.fd(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

bool LineReader::readLine(std::string& line) {
    while (true) {
        size_t nl = buf_.find('\n');
        if (nl != std::string::npos) {
            line = buf_.substr(0, nl);
            buf_.erase(0, nl + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            return true;
        }
        if (buf_.size() > maxLine_) return false;
        char chunk[4096];
        ssize_t n = ::recv(sock_.fd(), chunk, sizeof(chunk), 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        buf_.append(chunk, static_cast<size_t>(n));
    }
}

}  // namespace kv::net
