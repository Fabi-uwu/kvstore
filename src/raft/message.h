#pragma once
// Raft RPCs (Ongaro & Ousterhout, "In Search of an Understandable Consensus
// Algorithm", 2014) as plain messages, so the consensus core never does I/O
// and can be tested with a simulated network.

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace kv::raft {

struct Entry {
    uint64_t term = 0;
    uint64_t index = 0;
    std::string data;  // empty = no-op written by a new leader
};

enum class MsgType : uint8_t {
    RequestVote = 1,
    RequestVoteResp = 2,
    AppendEntries = 3,
    AppendEntriesResp = 4,
};

struct Message {
    MsgType type = MsgType::RequestVote;
    uint64_t from = 0;
    uint64_t to = 0;
    uint64_t term = 0;

    // RequestVote
    uint64_t lastLogIndex = 0;
    uint64_t lastLogTerm = 0;
    // RequestVoteResp / AppendEntriesResp
    bool success = false;  // vote granted, or entries accepted
    // AppendEntries
    uint64_t prevLogIndex = 0;
    uint64_t prevLogTerm = 0;
    uint64_t leaderCommit = 0;
    std::vector<Entry> entries;
    // AppendEntriesResp
    uint64_t matchIndex = 0;     // on success: last index known to match the leader
    uint64_t conflictIndex = 0;  // on failure: where the leader should retry from
};

std::string encodeEntry(const Entry& e);
std::optional<Entry> decodeEntry(const std::string& data);

std::string encodeMessage(const Message& m);
std::optional<Message> decodeMessage(const std::string& data);

}  // namespace kv::raft
