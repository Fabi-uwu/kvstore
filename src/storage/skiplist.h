#pragma once
// Ordered map backed by a skip list: O(log n) expected insert/lookup and
// in-order iteration, which is what a memtable needs to flush sorted SSTables.
// Nodes live in a deque arena, so pointers between nodes are non-owning and
// destruction is O(n) without recursion.

#include <array>
#include <cstdint>
#include <deque>
#include <random>
#include <string>

namespace kv {

template <typename Value>
class SkipList {
public:
    static constexpr int kMaxLevel = 16;

    struct Node {
        std::string key;
        Value value;
        int level = 1;
        std::array<Node*, kMaxLevel> next{};
    };

    SkipList() : head_(&arena_.emplace_back()) { head_->level = kMaxLevel; }
    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;

    // Inserts or overwrites. Returns true if the key was new.
    bool put(const std::string& key, Value value) {
        std::array<Node*, kMaxLevel> update{};
        Node* x = head_;
        for (int i = level_ - 1; i >= 0; --i) {
            while (x->next[i] && x->next[i]->key < key) x = x->next[i];
            update[i] = x;
        }
        Node* found = x->next[0];
        if (found && found->key == key) {
            found->value = std::move(value);
            return false;
        }
        int lvl = randomLevel();
        if (lvl > level_) {
            for (int i = level_; i < lvl; ++i) update[i] = head_;
            level_ = lvl;
        }
        Node* n = &arena_.emplace_back();
        n->key = key;
        n->value = std::move(value);
        n->level = lvl;
        for (int i = 0; i < lvl; ++i) {
            n->next[i] = update[i]->next[i];
            update[i]->next[i] = n;
        }
        ++size_;
        return true;
    }

    const Value* find(const std::string& key) const {
        const Node* x = lowerBoundNode(key);
        return (x && x->key == key) ? &x->value : nullptr;
    }

    // First node with key >= target, or nullptr.
    const Node* lowerBoundNode(const std::string& target) const {
        const Node* x = head_;
        for (int i = level_ - 1; i >= 0; --i) {
            while (x->next[i] && x->next[i]->key < target) x = x->next[i];
        }
        return x->next[0];
    }

    const Node* first() const { return head_->next[0]; }
    size_t size() const { return size_; }

private:
    int randomLevel() {
        // Each level is kept with probability 1/4 (same as LevelDB).
        int lvl = 1;
        while (lvl < kMaxLevel && (rng_() & 3) == 0) ++lvl;
        return lvl;
    }

    std::deque<Node> arena_;
    Node* head_;
    int level_ = 1;
    size_t size_ = 0;
    std::mt19937_64 rng_{0x5eed};
};

}  // namespace kv
