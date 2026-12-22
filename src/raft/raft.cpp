#include "raft/raft.h"

#include <algorithm>
#include <stdexcept>

namespace kv::raft {

Raft::Raft(Config config, Storage& storage)
    : cfg_(std::move(config)), storage_(storage), hs_(storage.hardState()), rng_(cfg_.randomSeed * 0x9E3779B97F4A7C15ull + cfg_.id) {
    if (cfg_.id == 0) throw std::invalid_argument("raft node id must be > 0");
    if (cfg_.electionTicksMin <= cfg_.heartbeatTicks || cfg_.electionTicksMax <= cfg_.electionTicksMin) {
        throw std::invalid_argument("need heartbeatTicks < electionTicksMin < electionTicksMax");
    }
    resetElectionTimer();
}

uint64_t Raft::termAt(uint64_t index) const {
    if (index == 0 || index > lastIndex()) return 0;
    return storage_.entries()[index - 1].term;
}

void Raft::resetElectionTimer() {
    electionElapsed_ = 0;
    // Randomized timeouts make split votes unlikely (Raft §5.2).
    auto span = static_cast<uint64_t>(cfg_.electionTicksMax - cfg_.electionTicksMin);
    electionTimeout_ = cfg_.electionTicksMin + static_cast<int>(rng_() % span);
}

void Raft::persistHardState() { storage_.saveHardState(hs_); }

void Raft::send(Message m) {
    m.from = cfg_.id;
    m.term = hs_.term;
    outbox_.push_back(std::move(m));
}

void Raft::tick() {
    if (role_ == Role::Leader) {
        if (++heartbeatElapsed_ >= cfg_.heartbeatTicks) {
            heartbeatElapsed_ = 0;
            broadcastAppend();
        }
        return;
    }
    if (++electionElapsed_ >= electionTimeout_) campaign();
}

void Raft::becomeFollower(uint64_t term, uint64_t leader) {
    if (term > hs_.term) {
        hs_.term = term;
        hs_.votedFor = 0;
        persistHardState();
    }
    role_ = Role::Follower;
    leader_ = leader;
    resetElectionTimer();
}

void Raft::campaign() {
    if (hs_.term >= kMaxTerm) return;  // unreachable in practice; never wrap the term
    role_ = Role::Candidate;
    leader_ = 0;
    ++hs_.term;
    hs_.votedFor = cfg_.id;
    persistHardState();
    resetElectionTimer();
    votes_ = {cfg_.id};
    if (isMajority(votes_.size())) {
        becomeLeader();
        return;
    }
    for (uint64_t peer : cfg_.peers) {
        Message m;
        m.type = MsgType::RequestVote;
        m.to = peer;
        m.lastLogIndex = lastIndex();
        m.lastLogTerm = termAt(lastIndex());
        send(std::move(m));
    }
}

void Raft::becomeLeader() {
    role_ = Role::Leader;
    leader_ = cfg_.id;
    heartbeatElapsed_ = 0;
    for (uint64_t peer : cfg_.peers) {
        nextIndex_[peer] = lastIndex() + 1;
        matchIndex_[peer] = 0;
    }
    // A leader may only count replicas for entries of its own term (§5.4.2),
    // so it appends a no-op to commit everything before it promptly.
    Entry noop{hs_.term, lastIndex() + 1, ""};
    storage_.truncateAndAppend(noop.index, {noop});
    maybeAdvanceCommit();
    broadcastAppend();
}

std::optional<std::pair<uint64_t, uint64_t>> Raft::propose(std::string data) {
    if (role_ != Role::Leader) return std::nullopt;
    Entry e{hs_.term, lastIndex() + 1, std::move(data)};
    storage_.truncateAndAppend(e.index, {e});
    maybeAdvanceCommit();
    broadcastAppend();
    return std::make_pair(e.index, e.term);
}

void Raft::broadcastAppend() {
    for (uint64_t peer : cfg_.peers) sendAppend(peer);
}

void Raft::sendAppend(uint64_t peer) {
    uint64_t next = nextIndex_[peer];
    Message m;
    m.type = MsgType::AppendEntries;
    m.to = peer;
    m.prevLogIndex = next - 1;
    m.prevLogTerm = termAt(next - 1);
    m.leaderCommit = commit_;
    const auto& log = storage_.entries();
    uint64_t end = std::min<uint64_t>(lastIndex(), next - 1 + cfg_.maxEntriesPerAppend);
    for (uint64_t i = next; i <= end; ++i) m.entries.push_back(log[i - 1]);
    // Pipelining: assume success and send only newer entries next time. A
    // rejection (or a heartbeat the follower cannot match) moves it back.
    if (!m.entries.empty()) nextIndex_[peer] = end + 1;
    send(std::move(m));
}

bool Raft::wellFormed(const Message& m) const {
    // Messages come off the network: anything a correct peer could never send is
    // dropped before it can touch persistent state.
    bool fromPeer = m.from != cfg_.id &&
                    std::find(cfg_.peers.begin(), cfg_.peers.end(), m.from) != cfg_.peers.end();
    if (!fromPeer || m.to != cfg_.id || m.term > kMaxTerm) return false;
    if (m.type == MsgType::AppendEntries) {
        if (m.prevLogTerm > m.term) return false;
        uint64_t prevTerm = m.prevLogTerm;
        for (size_t i = 0; i < m.entries.size(); ++i) {
            const Entry& e = m.entries[i];
            // Entries must be contiguous after prevLogIndex, with non-decreasing terms
            // no newer than the sender's term.
            if (e.index != m.prevLogIndex + 1 + i || e.term < prevTerm || e.term > m.term) return false;
            prevTerm = e.term;
        }
    }
    if (m.type == MsgType::AppendEntriesResp && m.success && m.matchIndex > lastIndex()) {
        return false;  // a follower cannot have matched entries we never had
    }
    return true;
}

void Raft::step(const Message& m) {
    if (!wellFormed(m)) {
        ++rejected_;
        return;
    }
    if (m.term > hs_.term) {
        // Any newer term demotes us; only an AppendEntries tells us who leads.
        becomeFollower(m.term, m.type == MsgType::AppendEntries ? m.from : 0);
    }
    switch (m.type) {
        case MsgType::RequestVote:
            handleRequestVote(m);
            break;
        case MsgType::RequestVoteResp:
            handleVoteResponse(m);
            break;
        case MsgType::AppendEntries:
            handleAppendEntries(m);
            break;
        case MsgType::AppendEntriesResp:
            handleAppendResponse(m);
            break;
    }
}

void Raft::handleRequestVote(const Message& m) {
    uint64_t myLastTerm = termAt(lastIndex());
    bool logUpToDate =
        m.lastLogTerm > myLastTerm || (m.lastLogTerm == myLastTerm && m.lastLogIndex >= lastIndex());
    bool grant = m.term == hs_.term && (hs_.votedFor == 0 || hs_.votedFor == m.from) && logUpToDate;
    if (grant) {
        hs_.votedFor = m.from;
        persistHardState();  // the vote must survive a crash before we answer
        resetElectionTimer();
    }
    Message resp;
    resp.type = MsgType::RequestVoteResp;
    resp.to = m.from;
    resp.success = grant;
    send(std::move(resp));
}

void Raft::handleVoteResponse(const Message& m) {
    if (role_ != Role::Candidate || m.term != hs_.term || !m.success) return;
    votes_.insert(m.from);
    if (isMajority(votes_.size())) becomeLeader();
}

void Raft::handleAppendEntries(const Message& m) {
    Message resp;
    resp.type = MsgType::AppendEntriesResp;
    resp.to = m.from;
    if (m.term < hs_.term) {
        send(std::move(resp));  // stale leader: our higher term makes it step down
        return;
    }
    // Same term: this sender is the legitimate leader.
    role_ = Role::Follower;
    leader_ = m.from;
    resetElectionTimer();

    if (m.prevLogIndex > lastIndex()) {
        resp.conflictIndex = lastIndex() + 1;
        send(std::move(resp));
        return;
    }
    if (termAt(m.prevLogIndex) != m.prevLogTerm) {
        // Skip back over the whole conflicting term instead of one entry per round trip.
        uint64_t badTerm = termAt(m.prevLogIndex);
        uint64_t i = m.prevLogIndex;
        while (i > 1 && termAt(i - 1) == badTerm) --i;
        resp.conflictIndex = std::max<uint64_t>(i, 1);
        send(std::move(resp));
        return;
    }

    // Log matching: find the first entry that is new or conflicts, keep the rest.
    size_t skip = 0;
    while (skip < m.entries.size()) {
        const Entry& e = m.entries[skip];
        if (e.index > lastIndex() || termAt(e.index) != e.term) break;
        ++skip;
    }
    if (skip < m.entries.size()) {
        std::vector<Entry> fresh(m.entries.begin() + static_cast<long>(skip), m.entries.end());
        storage_.truncateAndAppend(fresh.front().index, fresh);
    }

    uint64_t lastNew = m.prevLogIndex + m.entries.size();
    // max(): a delayed, shorter AppendEntries must never move the commit index back.
    commit_ = std::max(commit_, std::min({m.leaderCommit, lastNew, lastIndex()}));
    resp.success = true;
    resp.matchIndex = lastNew;
    send(std::move(resp));
}

void Raft::handleAppendResponse(const Message& m) {
    if (role_ != Role::Leader || m.term != hs_.term) return;
    uint64_t& match = matchIndex_[m.from];
    uint64_t& next = nextIndex_[m.from];
    if (m.success) {
        if (m.matchIndex <= match) return;  // stale or duplicate ack: nothing new to do
        match = m.matchIndex;
        next = std::max(next, match + 1);
        maybeAdvanceCommit();
        if (next <= lastIndex()) sendAppend(m.from);  // entries the follower has not been sent yet
        return;
    }
    // Rejected: retry from the follower's hint, never below what is known to match.
    next = std::max<uint64_t>(match + 1, std::min(next, std::max<uint64_t>(m.conflictIndex, 1)));
    sendAppend(m.from);
}

void Raft::maybeAdvanceCommit() {
    for (uint64_t n = lastIndex(); n > commit_; --n) {
        if (termAt(n) != hs_.term) break;  // never commit old-term entries by counting
        size_t replicas = 1;               // ourselves
        for (const auto& [peer, match] : matchIndex_) replicas += match >= n;
        if (isMajority(replicas)) {
            commit_ = n;
            break;
        }
    }
}

std::vector<Message> Raft::takeOutbox() {
    std::vector<Message> out;
    out.swap(outbox_);
    return out;
}

std::vector<Entry> Raft::takeCommitted() {
    std::vector<Entry> out;
    const auto& log = storage_.entries();
    for (; applied_ < commit_; ++applied_) out.push_back(log[applied_]);
    return out;
}

}  // namespace kv::raft
