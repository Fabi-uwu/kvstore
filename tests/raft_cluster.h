#pragma once
// In-process Raft cluster over a simulated network. Messages can be dropped,
// reordered, blocked by partitions, and nodes can crash and restart from their
// persisted storage. Every applied entry is checked against a global record so
// any violation of Raft's safety properties fails the test immediately.

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <random>
#include <set>
#include <vector>

#include "raft/raft.h"

namespace kv::raft::test {

class Cluster {
public:
    Cluster(int n, uint64_t seed) : rng_(seed), seed_(seed) {
        for (int i = 1; i <= n; ++i) ids_.push_back(static_cast<uint64_t>(i));
        for (uint64_t id : ids_) {
            storage_[id] = std::make_unique<MemoryStorage>();
            start(id);
        }
    }

    Raft& node(uint64_t id) { return *nodes_.at(id); }
    bool isUp(uint64_t id) const { return up_.count(id) > 0; }
    const std::vector<uint64_t>& ids() const { return ids_; }
    const std::vector<std::string>& applied(uint64_t id) { return applied_[id]; }

    void setDropRate(double p) { dropRate_ = p; }
    void crash(uint64_t id) { up_.erase(id); }
    void restart(uint64_t id) { start(id); }
    void partition(const std::set<uint64_t>& side) {
        blocked_.clear();
        for (uint64_t a : ids_) {
            for (uint64_t b : ids_) {
                if (side.count(a) != side.count(b)) blocked_.insert({a, b});
            }
        }
    }
    void heal() { blocked_.clear(); }

    // Advances every live node by one tick and delivers messages.
    void tick() {
        for (uint64_t id : ids_) {
            if (isUp(id)) nodes_[id]->tick();
        }
        deliver();
    }
    void run(int ticks) {
        for (int i = 0; i < ticks; ++i) tick();
    }

    // The live leader with the highest term, or 0.
    uint64_t leader() {
        uint64_t best = 0;
        for (uint64_t id : ids_) {
            if (isUp(id) && nodes_[id]->role() == Role::Leader &&
                (best == 0 || nodes_[id]->term() > nodes_[best]->term())) {
                best = id;
            }
        }
        return best;
    }

    uint64_t waitForLeader(int maxTicks = 500) {
        for (int i = 0; i < maxTicks; ++i) {
            if (uint64_t l = leader()) return l;
            tick();
        }
        return 0;
    }

    // Proposes on the current leader and runs until it commits. Returns false
    // if no leader was available or the entry did not commit in time.
    bool proposeAndCommit(const std::string& data, int maxTicks = 500) {
        uint64_t l = waitForLeader();
        if (l == 0) return false;
        auto r = nodes_[l]->propose(data);
        if (!r) return false;
        for (int i = 0; i < maxTicks; ++i) {
            auto it = committed_.find(r->first);
            if (it != committed_.end()) return it->second.term == r->second && it->second.data == data;
            tick();
        }
        return false;
    }

    const std::map<uint64_t, Entry>& committed() const { return committed_; }

private:
    void start(uint64_t id) {
        Config cfg;
        cfg.id = id;
        for (uint64_t p : ids_) {
            if (p != id) cfg.peers.push_back(p);
        }
        cfg.randomSeed = seed_ * 1000 + restarts_++;
        nodes_[id] = std::make_unique<Raft>(cfg, *storage_[id]);
        applied_[id].clear();  // the state machine is rebuilt by replaying the log
        up_.insert(id);
    }

    void collect(uint64_t id) {
        for (auto& m : nodes_[id]->takeOutbox()) queue_.push_back(std::move(m));
        for (auto& e : nodes_[id]->takeCommitted()) {
            // State machine safety: every node applies the same entry at each index.
            auto [it, inserted] = committed_.emplace(e.index, e);
            if (!inserted) {
                ASSERT_EQ(it->second.term, e.term) << "conflicting commit at index " << e.index;
                ASSERT_EQ(it->second.data, e.data) << "conflicting commit at index " << e.index;
            }
            ASSERT_EQ(applied_[id].size() + 1, e.index) << "node " << id << " applied out of order";
            applied_[id].push_back(e.data);
        }
        // Election safety: at most one leader per term.
        if (nodes_[id]->role() == Role::Leader) {
            auto [it, inserted] = leaders_.emplace(nodes_[id]->term(), id);
            ASSERT_EQ(it->second, id) << "two leaders in term " << nodes_[id]->term();
        }
    }

    void deliver() {
        for (uint64_t id : ids_) {
            if (isUp(id)) collect(id);
        }
        // Several rounds so request/response chains complete within one tick.
        for (int round = 0; round < 8 && !queue_.empty(); ++round) {
            std::vector<Message> batch;
            batch.swap(queue_);
            std::shuffle(batch.begin(), batch.end(), rng_);  // arbitrary reordering
            std::uniform_real_distribution<double> coin(0.0, 1.0);
            for (auto& m : batch) {
                if (!isUp(m.to) || !isUp(m.from) || blocked_.count({m.from, m.to})) continue;
                if (coin(rng_) < dropRate_) continue;
                nodes_[m.to]->step(m);
                collect(m.to);
            }
        }
        queue_.clear();  // undelivered messages are lost, like on a real network
    }

    std::vector<uint64_t> ids_;
    std::map<uint64_t, std::unique_ptr<MemoryStorage>> storage_;
    std::map<uint64_t, std::unique_ptr<Raft>> nodes_;
    std::map<uint64_t, std::vector<std::string>> applied_;
    std::set<uint64_t> up_;
    std::set<std::pair<uint64_t, uint64_t>> blocked_;
    std::vector<Message> queue_;
    std::map<uint64_t, Entry> committed_;
    std::map<uint64_t, uint64_t> leaders_;  // term -> leader
    std::mt19937_64 rng_;
    uint64_t seed_;
    uint64_t restarts_ = 0;
    double dropRate_ = 0.0;
};

}  // namespace kv::raft::test
