#pragma once
// K-way merge over sorted sources (memtable snapshot + SSTables). When several
// sources hold the same key, the one with the lowest rank (newest) wins and the
// older versions are skipped. Used by range scans and by compaction.

#include <memory>
#include <queue>
#include <string>
#include <vector>

#include "storage/sstable.h"

namespace kv {

class Source {
public:
    virtual ~Source() = default;
    virtual bool valid() const = 0;
    virtual const KeyRecord& current() const = 0;
    virtual void next() = 0;
};

// Sorted in-memory entries (a copied slice of the memtable).
class VectorSource : public Source {
public:
    explicit VectorSource(std::vector<KeyRecord> items) : items_(std::move(items)) {}
    bool valid() const override { return pos_ < items_.size(); }
    const KeyRecord& current() const override { return items_[pos_]; }
    void next() override { ++pos_; }

private:
    std::vector<KeyRecord> items_;
    size_t pos_ = 0;
};

// Streams an SSTable one block at a time starting at the first key >= start.
class TableSource : public Source {
public:
    TableSource(std::shared_ptr<SSTable> table, const std::string& start);
    bool valid() const override { return pos_ < block_.size(); }
    const KeyRecord& current() const override { return block_[pos_]; }
    void next() override;

private:
    void load(size_t block);

    std::shared_ptr<SSTable> table_;
    size_t blockIdx_ = 0;
    std::vector<KeyRecord> block_;
    size_t pos_ = 0;
};

class MergingIterator {
public:
    // sources[0] is the newest; it wins ties.
    explicit MergingIterator(std::vector<std::unique_ptr<Source>> sources);
    bool valid() const { return !heap_.empty(); }
    const KeyRecord& current() const { return sources_[heap_.top()]->current(); }
    void next();

private:
    struct Greater {
        const std::vector<std::unique_ptr<Source>>* sources;
        bool operator()(size_t a, size_t b) const {
            const auto& ka = (*sources)[a]->current().first;
            const auto& kb = (*sources)[b]->current().first;
            return ka != kb ? ka > kb : a > b;
        }
    };

    std::vector<std::unique_ptr<Source>> sources_;
    std::priority_queue<size_t, std::vector<size_t>, Greater> heap_;
};

}  // namespace kv
