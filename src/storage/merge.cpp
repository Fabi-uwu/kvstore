#include "storage/merge.h"

namespace kv {

TableSource::TableSource(std::shared_ptr<SSTable> table, const std::string& start)
    : table_(std::move(table)) {
    load(0);
    // Skip whole blocks cheaply, then position inside the block.
    while (valid() && blockIdx_ + 1 < table_->blockCount() && block_.back().first < start) {
        load(blockIdx_ + 1);
    }
    while (valid() && current().first < start) next();
}

void TableSource::load(size_t block) {
    blockIdx_ = block;
    pos_ = 0;
    block_ = block < table_->blockCount() ? table_->readBlock(block) : std::vector<KeyRecord>{};
}

void TableSource::next() {
    if (++pos_ < block_.size()) return;
    load(blockIdx_ + 1);
}

MergingIterator::MergingIterator(std::vector<std::unique_ptr<Source>> sources)
    : sources_(std::move(sources)), heap_(Greater{&sources_}) {
    for (size_t i = 0; i < sources_.size(); ++i) {
        if (sources_[i]->valid()) heap_.push(i);
    }
}

void MergingIterator::next() {
    std::string key = current().first;
    // Advance every source positioned at this key: older versions are shadowed.
    while (!heap_.empty() && sources_[heap_.top()]->current().first == key) {
        size_t i = heap_.top();
        heap_.pop();
        sources_[i]->next();
        if (sources_[i]->valid()) heap_.push(i);
    }
}

}  // namespace kv
