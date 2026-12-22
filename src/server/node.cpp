#include "server/node.h"

#include <atomic>
#include <chrono>
#include <system_error>
#include <cstdio>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>

namespace kv::server {
namespace {

constexpr size_t kMaxQueuedFrames = 10000;
constexpr int kConnectTimeoutMs = 200;
constexpr auto kReconnectBackoff = std::chrono::milliseconds(50);
constexpr size_t kMaxClientLine = 2 * kMaxValueBytes;
constexpr int kMaxRaftConns = 64;
constexpr int kMaxClientConns = 256;
constexpr int kRaftIdleTimeoutS = 10;     // peers send heartbeats every few ticks
constexpr int kClientIdleTimeoutS = 120;
constexpr uint64_t kMaxUncommitted = 10000;  // backpressure: bound the unreplicated log tail
constexpr auto kAcceptBackoff = std::chrono::milliseconds(10);

// Releases a connection slot when the serving thread ends, however it ends.
struct SlotGuard {
    std::atomic<int>& active;
    ~SlotGuard() { active.fetch_sub(1); }
};

const char* roleName(raft::Role r) {
    switch (r) {
        case raft::Role::Leader:
            return "leader";
        case raft::Role::Candidate:
            return "candidate";
        default:
            return "follower";
    }
}

}  // namespace

Node::Node(NodeConfig cfg) : cfg_(std::move(cfg)) {
    if (!member(cfg_.id)) throw std::invalid_argument("node id is not part of the cluster");
    engine_ = std::make_unique<Engine>(cfg_.dataDir + "/engine");
    raftStorage_ = std::make_unique<raft::FileStorage>(cfg_.dataDir + "/raft", cfg_.fsync);

    raft::Config rc;
    rc.id = cfg_.id;
    rc.randomSeed = std::random_device{}();
    for (const auto& m : cfg_.members) {
        if (m.id != cfg_.id) {
            rc.peers.push_back(m.id);
            outboxes_[m.id] = std::make_unique<Outbox>();
        }
    }
    raft_ = std::make_unique<raft::Raft>(rc, *raftStorage_);
}

const Member* Node::member(uint64_t id) const {
    for (const auto& m : cfg_.members) {
        if (m.id == id) return &m;
    }
    return nullptr;
}

const Member& Node::self() const { return *member(cfg_.id); }

void Node::run() {
    net::Socket raftListener = net::listenOn(self().host, self().raftPort);
    net::Socket clientListener = net::listenOn(self().host, self().clientPort);
    std::fprintf(stderr, "node %llu: raft %s:%u, clients %s:%u, log has %llu entries\n",
                 static_cast<unsigned long long>(cfg_.id), self().host.c_str(), self().raftPort,
                 self().host.c_str(), self().clientPort, static_cast<unsigned long long>(raft_->lastIndex()));

    // Threads live for the whole process; the node is never destroyed.
    for (const auto& [peer, box] : outboxes_) std::thread([this, p = peer] { senderLoop(p); }).detach();
    std::thread([this, l = std::move(raftListener)]() mutable { acceptLoop(std::move(l), false); }).detach();
    std::thread([this, l = std::move(clientListener)]() mutable { acceptLoop(std::move(l), true); }).detach();
    tickLoop();
}

[[noreturn]] void Node::tickLoop() {
    auto next = std::chrono::steady_clock::now();
    while (true) {
        next += std::chrono::milliseconds(cfg_.tickMs);
        std::this_thread::sleep_until(next);
        std::lock_guard<std::mutex> lock(mu_);
        raft_->tick();
        dispatchLocked();
    }
}

void Node::dispatchLocked() {
    for (auto& m : raft_->takeOutbox()) {
        auto it = outboxes_.find(m.to);
        if (it == outboxes_.end()) continue;
        Outbox& box = *it->second;
        {
            std::lock_guard<std::mutex> lock(box.mu);
            if (box.frames.size() >= kMaxQueuedFrames) box.frames.pop_front();  // peer is down; Raft retries
            box.frames.push_back(raft::encodeMessage(m));
        }
        box.cv.notify_one();
    }
    auto committed = raft_->takeCommitted();
    for (const auto& e : committed) applyLocked(e);
    if (!committed.empty()) appliedCv_.notify_all();
}

void Node::applyLocked(const raft::Entry& e) {
    std::string reply = "OK";
    if (!e.data.empty()) {
        auto cmd = decodeCommand(e.data);
        if (!cmd) {
            reply = "ERR corrupt log entry";
        } else if (cmd->op == Op::Put) {
            engine_->put(cmd->key, cmd->value);
        } else if (cmd->op == Op::Del) {
            engine_->del(cmd->key);
        } else if (cmd->op == Op::Get) {
            auto v = engine_->get(cmd->key);
            reply = v ? "VALUE " + *v : "NOT_FOUND";
        }
    }
    appliedIndex_ = e.index;
    if (waiting_.count(e.index)) results_[e.index] = {e.term, std::move(reply)};
}

void Node::senderLoop(uint64_t peer) {
    Outbox& box = *outboxes_.at(peer);
    const Member& target = *member(peer);
    std::optional<net::Socket> conn;
    while (true) {
        std::deque<std::string> batch;
        {
            std::unique_lock<std::mutex> lock(box.mu);
            box.cv.wait(lock, [&] { return !box.frames.empty(); });
            batch.swap(box.frames);
        }
        if (!conn) conn = net::connectTo(target.host, target.raftPort, kConnectTimeoutMs);
        bool ok = conn.has_value();
        for (const auto& frame : batch) {
            if (!ok) break;
            ok = net::sendFrame(*conn, frame);
        }
        if (!ok) {
            // Lost messages are fine: Raft resends on the next heartbeat.
            conn.reset();
            std::this_thread::sleep_for(kReconnectBackoff);
        }
    }
}

void Node::acceptLoop(net::Socket listener, bool clients) {
    std::atomic<int>& active = clients ? activeClientConns_ : activeRaftConns_;
    const int cap = clients ? kMaxClientConns : kMaxRaftConns;
    while (true) {
        net::Socket conn = net::acceptConn(listener);
        if (!conn.valid()) {
            std::this_thread::sleep_for(kAcceptBackoff);  // e.g. out of file descriptors: don't spin
            continue;
        }
        if (active.fetch_add(1) >= cap) {
            active.fetch_sub(1);
            continue;  // over the limit: closing `conn` refuses the connection
        }
        net::setRecvTimeout(conn, clients ? kClientIdleTimeoutS : kRaftIdleTimeoutS);
        try {
            std::thread([this, clients, &active, c = std::move(conn)]() mutable {
                SlotGuard slot{active};
                // A bad connection must never take the node down with it.
                try {
                    clients ? serveClientConn(std::move(c)) : serveRaftConn(std::move(c));
                } catch (const std::exception& e) {
                    std::fprintf(stderr, "node %llu: dropped connection: %s\n",
                                 static_cast<unsigned long long>(cfg_.id), e.what());
                }
            }).detach();
        } catch (const std::system_error&) {
            active.fetch_sub(1);  // could not start a thread: refuse this connection
        }
    }
}

void Node::serveRaftConn(net::Socket conn) {
    std::string frame;
    uint64_t peer = 0;  // the first message pins which member this connection speaks for
    while (net::recvFrame(conn, frame)) {
        auto m = raft::decodeMessage(frame);
        if (!m) return;  // malformed peer data: drop the connection
        if (peer == 0) peer = m->from;
        if (m->from != peer) return;  // one connection cannot impersonate several members
        std::lock_guard<std::mutex> lock(mu_);
        raft_->step(*m);  // the core rejects non-members and malformed messages
        dispatchLocked();
    }
}

void Node::serveClientConn(net::Socket conn) {
    net::LineReader reader(conn, kMaxClientLine);
    std::string line;
    while (reader.readLine(line)) {
        if (line.empty()) continue;
        std::string error;
        auto cmd = parseCommand(line, error);
        std::string reply = cmd ? execute(*cmd) : "ERR " + error;
        if (!net::sendAll(conn, reply + "\n")) return;
    }
}

std::string Node::execute(const Command& cmd) {
    std::unique_lock<std::mutex> lock(mu_);
    if (cmd.op == Op::Status) {
        std::ostringstream s;
        s << "STATUS id=" << cfg_.id << " role=" << roleName(raft_->role()) << " term=" << raft_->term()
          << " leader=" << raft_->leaderId() << " commit=" << raft_->commitIndex() << " applied=" << appliedIndex_;
        return s.str();
    }

    if (raft_->lastIndex() - raft_->commitIndex() > kMaxUncommitted) return "ERR busy, retry";
    auto proposed = raft_->propose(encodeCommand(cmd));
    if (!proposed) {
        const Member* leader = member(raft_->leaderId());
        if (!leader) return "ERR no leader, retry";
        return "REDIRECT " + leader->host + ":" + std::to_string(leader->clientPort);
    }
    const uint64_t index = proposed->first;
    const uint64_t term = proposed->second;
    waiting_.insert(index);
    dispatchLocked();

    bool done = appliedCv_.wait_for(lock, std::chrono::milliseconds(cfg_.requestTimeoutMs),
                                    [&] { return appliedIndex_ >= index; });
    waiting_.erase(index);
    auto it = results_.find(index);
    if (!done || it == results_.end()) return "ERR timeout, outcome unknown";
    auto [appliedTerm, reply] = std::move(it->second);
    results_.erase(it);
    // Another leader's entry landed at our index: our command was discarded.
    if (appliedTerm != term) return "ERR leadership changed, retry";
    return reply;
}

}  // namespace kv::server
