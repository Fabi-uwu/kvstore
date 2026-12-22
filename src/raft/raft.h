#pragma once
// Raft consensus core: leader election and log replication.
//
// The core is a deterministic state machine with no threads, clocks or sockets.
// Time advances through tick(), input arrives through step(), and output is
// collected with takeOutbox() (messages to send) and takeCommitted() (entries
// safe to apply). The server wires it to TCP; the tests wire it to a simulated
// network that can drop, delay and partition messages.

#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "raft/message.h"
#include "raft/storage.h"

namespace kv::raft {

enum class Role { Follower, Candidate, Leader };

// Terms above this are treated as forged: honest clusters never get near it,
// and it keeps ++term far from overflowing.
constexpr uint64_t kMaxTerm = uint64_t{1} << 62;

struct Config {
    uint64_t id = 0;
    std::vector<uint64_t> peers;  // other members, excluding `id`
    int electionTicksMin = 10;    // election timeout is random in [min, max)
    int electionTicksMax = 20;
    int heartbeatTicks = 3;
    size_t maxEntriesPerAppend = 256;
    uint64_t randomSeed = 0;
};

class Raft {
public:
    Raft(Config config, Storage& storage);

    void tick();
    void step(const Message& m);
    // Appends a command if this node is the leader. Returns {index, term}.
    std::optional<std::pair<uint64_t, uint64_t>> propose(std::string data);

    std::vector<Message> takeOutbox();
    std::vector<Entry> takeCommitted();

    Role role() const { return role_; }
    uint64_t id() const { return cfg_.id; }
    uint64_t term() const { return hs_.term; }
    uint64_t leaderId() const { return leader_; }
    uint64_t commitIndex() const { return commit_; }
    uint64_t lastIndex() const { return storage_.entries().size(); }
    const std::vector<Entry>& log() const { return storage_.entries(); }
    uint64_t rejectedMessages() const { return rejected_; }

private:
    bool wellFormed(const Message& m) const;
    uint64_t termAt(uint64_t index) const;
    bool isMajority(size_t votes) const { return votes * 2 > cfg_.peers.size() + 1; }
    void resetElectionTimer();
    void becomeFollower(uint64_t term, uint64_t leader);
    void becomeLeader();
    void campaign();
    void persistHardState();
    void send(Message m);
    void sendAppend(uint64_t peer);
    void broadcastAppend();
    void maybeAdvanceCommit();

    void handleRequestVote(const Message& m);
    void handleVoteResponse(const Message& m);
    void handleAppendEntries(const Message& m);
    void handleAppendResponse(const Message& m);

    Config cfg_;
    Storage& storage_;
    HardState hs_;
    Role role_ = Role::Follower;
    uint64_t leader_ = 0;
    uint64_t commit_ = 0;
    uint64_t applied_ = 0;

    int electionElapsed_ = 0;
    int electionTimeout_ = 0;
    int heartbeatElapsed_ = 0;
    std::mt19937_64 rng_;

    std::set<uint64_t> votes_;
    std::map<uint64_t, uint64_t> nextIndex_;
    std::map<uint64_t, uint64_t> matchIndex_;

    std::vector<Message> outbox_;
    uint64_t rejected_ = 0;
};

}  // namespace kv::raft
