#pragma once
// One cluster member: the Raft core, the LSM engine as its replicated state
// machine, a TCP listener for peer RPCs and one for clients.
//
// Threads: a ticker drives Raft's clock; one sender thread per peer owns the
// outgoing connection; each accepted connection gets a reader thread. All Raft
// and apply state is guarded by `mu_`. Every client command, reads included,
// goes through the log, so every answer is linearizable.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "net/socket.h"
#include "raft/raft.h"
#include "raft/storage.h"
#include "server/command.h"
#include "storage/engine.h"

namespace kv::server {

struct Member {
    uint64_t id = 0;
    std::string host;
    uint16_t raftPort = 0;
    uint16_t clientPort = 0;
};

struct NodeConfig {
    uint64_t id = 0;
    std::vector<Member> members;  // the whole cluster, including this node
    std::string dataDir;
    int tickMs = 10;
    bool fsync = true;
    int requestTimeoutMs = 3000;
};

class Node {
public:
    explicit Node(NodeConfig cfg);
    // Starts listeners and background threads, then blocks forever.
    [[noreturn]] void run();

private:
    struct Outbox {
        std::mutex mu;
        std::condition_variable cv;
        std::deque<std::string> frames;
    };

    const Member& self() const;
    const Member* member(uint64_t id) const;

    [[noreturn]] void tickLoop();
    void senderLoop(uint64_t peer);
    void acceptLoop(net::Socket listener, bool clients);
    void serveRaftConn(net::Socket conn);
    void serveClientConn(net::Socket conn);
    std::string execute(const Command& cmd);

    void dispatchLocked();
    void applyLocked(const raft::Entry& e);

    NodeConfig cfg_;
    std::unique_ptr<Engine> engine_;
    std::unique_ptr<raft::FileStorage> raftStorage_;
    std::unique_ptr<raft::Raft> raft_;

    std::mutex mu_;
    std::condition_variable appliedCv_;
    uint64_t appliedIndex_ = 0;
    std::set<uint64_t> waiting_;                                     // indexes a client waits on
    std::map<uint64_t, std::pair<uint64_t, std::string>> results_;  // index -> (term, reply)

    std::map<uint64_t, std::unique_ptr<Outbox>> outboxes_;
    std::atomic<int> activeRaftConns_{0};
    std::atomic<int> activeClientConns_{0};
};

}  // namespace kv::server
