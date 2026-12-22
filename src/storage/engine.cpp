#include "storage/engine.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>
#include <stdexcept>

#include "storage/merge.h"
#include "util/coding.h"

namespace fs = std::filesystem;

namespace kv {
namespace {

constexpr size_t kEntryOverhead = 32;  // rough per-entry memtable bookkeeping cost

std::string encodeWalRecord(const std::string& key, const Record& rec) {
    std::string out;
    putU8(out, rec.tombstone ? 1 : 0);
    putBytes(out, key);
    putBytes(out, rec.value);
    return out;
}

bool decodeWalRecord(const std::string& data, std::string& key, Record& rec) {
    Decoder d(data);
    uint8_t type = 0;
    if (!d.u8(type) || type > 1 || !d.bytes(key) || !d.bytes(rec.value) || !d.empty()) return false;
    rec.tombstone = type == 1;
    return true;
}

// Parses "<prefix><number><suffix>"; returns 0 if the name does not match.
uint64_t fileNumber(const std::string& name, const std::string& prefix, const std::string& suffix) {
    if (name.size() <= prefix.size() + suffix.size() || name.rfind(prefix, 0) != 0 ||
        name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0) {
        return 0;
    }
    std::string digits = name.substr(prefix.size(), name.size() - prefix.size() - suffix.size());
    if (digits.empty() || !std::all_of(digits.begin(), digits.end(), ::isdigit)) return 0;
    return std::stoull(digits);
}

}  // namespace

Engine::Engine(std::string dir, EngineOptions options)
    : dir_(std::move(dir)), options_(options), memtable_(std::make_unique<SkipList<Record>>()) {
    if (options_.compactionTrigger < 2) throw std::invalid_argument("compactionTrigger must be >= 2");
    fs::create_directories(dir_);
    recover();
    if (options_.backgroundCompaction) compactor_ = std::thread([this] { compactionLoop(); });
}

Engine::~Engine() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        stop_ = true;
    }
    cv_.notify_all();
    if (compactor_.joinable()) compactor_.join();
}

std::string Engine::walPath(uint64_t n) const { return dir_ + "/wal-" + std::to_string(n) + ".log"; }
std::string Engine::sstPath(uint64_t n) const { return dir_ + "/sst-" + std::to_string(n) + ".sst"; }

void Engine::recover() {
    std::vector<uint64_t> live;  // newest first
    std::ifstream manifest(dir_ + "/MANIFEST");
    for (uint64_t n = 0; manifest >> n;) live.push_back(n);
    std::set<uint64_t> liveSet(live.begin(), live.end());

    std::vector<uint64_t> wals;
    uint64_t maxNo = 0;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        std::string name = entry.path().filename().string();
        if (name.size() > 4 && name.compare(name.size() - 4, 4, ".tmp") == 0) {
            fs::remove(entry.path());  // unfinished write from a crash
        } else if (uint64_t n = fileNumber(name, "sst-", ".sst")) {
            maxNo = std::max(maxNo, n);
            if (!liveSet.count(n)) fs::remove(entry.path());  // orphan: never reached the MANIFEST
        } else if (uint64_t w = fileNumber(name, "wal-", ".log")) {
            maxNo = std::max(maxNo, w);
            wals.push_back(w);
        }
    }
    for (uint64_t n : live) {
        maxNo = std::max(maxNo, n);
        tables_.push_back(SSTable::open(sstPath(n), n));
    }
    nextFileNo_ = maxNo + 1;

    std::sort(wals.begin(), wals.end());
    for (uint64_t w : wals) {
        if (liveSet.count(w)) continue;  // already flushed
        LogContents wal = readLog(walPath(w));
        for (const auto& raw : wal.records) {
            std::string key;
            Record rec;
            if (!decodeWalRecord(raw, key, rec)) break;
            memBytes_ += key.size() + rec.value.size() + kEntryOverhead;
            memtable_->put(key, std::move(rec));
        }
    }

    std::lock_guard<std::mutex> lock(mu_);
    // Persist anything recovered from old logs as a table, then start a fresh WAL.
    if (memtable_->size() > 0) flushLocked(nextFileNo_++);
    for (uint64_t w : wals) fs::remove(walPath(w));
    walNo_ = nextFileNo_++;
    wal_ = std::make_unique<LogWriter>(walPath(walNo_), options_.syncWrites);
    syncDir(dir_);
}

void Engine::put(const std::string& key, const std::string& value) { write(key, Record{value, false}); }

void Engine::del(const std::string& key) { write(key, Record{"", true}); }

void Engine::write(const std::string& key, Record rec) {
    if (key.empty()) throw std::invalid_argument("key must not be empty");
    std::lock_guard<std::mutex> lock(mu_);
    wal_->append(encodeWalRecord(key, rec));
    memBytes_ += key.size() + rec.value.size() + kEntryOverhead;
    memtable_->put(key, std::move(rec));
    if (memBytes_ >= options_.memtableBytes) rotateWalLocked();
}

void Engine::flush() {
    std::lock_guard<std::mutex> lock(mu_);
    if (memtable_->size() > 0) rotateWalLocked();
}

void Engine::rotateWalLocked() {
    uint64_t oldWal = walNo_;
    flushLocked(oldWal);
    walNo_ = nextFileNo_++;
    wal_ = std::make_unique<LogWriter>(walPath(walNo_), options_.syncWrites);
    syncDir(dir_);  // the new WAL's directory entry must be durable before writes land in it
    fs::remove(walPath(oldWal));
}

void Engine::flushLocked(uint64_t fileNo) {
    {
        SSTableBuilder builder(sstPath(fileNo), memtable_->size());
        for (auto* n = memtable_->first(); n; n = n->next[0]) builder.add(n->key, n->value);
        builder.finish();
    }
    tables_.insert(tables_.begin(), SSTable::open(sstPath(fileNo), fileNo));
    writeManifestLocked();  // the table is live only from this point on
    memtable_ = std::make_unique<SkipList<Record>>();
    memBytes_ = 0;
    ++stats_.flushes;
    if (tables_.size() >= options_.compactionTrigger) cv_.notify_all();
}

void Engine::writeManifestLocked() const {
    std::ostringstream out;
    for (const auto& t : tables_) out << t->seq() << "\n";
    writeFileAtomic(dir_ + "/MANIFEST", out.str());
}

std::optional<std::string> Engine::get(const std::string& key) const {
    std::vector<std::shared_ptr<SSTable>> tables;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (const Record* r = memtable_->find(key)) {
            if (r->tombstone) return std::nullopt;
            return r->value;
        }
        tables = tables_;
    }
    // SSTables are immutable, so they are read without holding the lock.
    for (const auto& t : tables) {
        if (auto r = t->get(key)) {
            if (r->tombstone) return std::nullopt;
            return std::move(r->value);
        }
    }
    return std::nullopt;
}

std::vector<std::pair<std::string, std::string>> Engine::scan(const std::string& start,
                                                              const std::string& end,
                                                              size_t limit) const {
    std::vector<std::unique_ptr<Source>> sources;
    {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<KeyRecord> mem;
        for (auto* n = memtable_->lowerBoundNode(start); n && (end.empty() || n->key < end); n = n->next[0]) {
            mem.emplace_back(n->key, n->value);
        }
        sources.push_back(std::make_unique<VectorSource>(std::move(mem)));
        for (const auto& t : tables_) sources.push_back(std::make_unique<TableSource>(t, start));
    }
    std::vector<std::pair<std::string, std::string>> out;
    for (MergingIterator it(std::move(sources)); it.valid() && out.size() < limit; it.next()) {
        const auto& [key, rec] = it.current();
        if (!end.empty() && key >= end) break;
        if (!rec.tombstone) out.emplace_back(key, rec.value);
    }
    return out;
}

void Engine::compact() { runCompaction(); }

void Engine::compactionLoop() {
    std::unique_lock<std::mutex> lock(mu_);
    while (!stop_) {
        cv_.wait(lock, [this] { return stop_ || tables_.size() >= options_.compactionTrigger; });
        if (stop_) break;
        lock.unlock();
        runCompaction();
        lock.lock();
    }
}

bool Engine::runCompaction() {
    std::lock_guard<std::mutex> serial(compactMu_);
    std::vector<std::shared_ptr<SSTable>> inputs;
    uint64_t outNo = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (tables_.size() < 2) return false;
        inputs = tables_;
        outNo = nextFileNo_++;
    }

    // Merge outside the lock: inputs are immutable and readers keep working.
    // The inputs are every table that existed, so nothing older can be hidden
    // under a tombstone and tombstones can be dropped.
    size_t expected = 0;
    for (const auto& t : inputs) expected += t->entryCount();
    std::vector<std::unique_ptr<Source>> sources;
    for (const auto& t : inputs) sources.push_back(std::make_unique<TableSource>(t, ""));
    bool wroteAny = false;
    {
        SSTableBuilder builder(sstPath(outNo), expected);
        for (MergingIterator it(std::move(sources)); it.valid(); it.next()) {
            const auto& [key, rec] = it.current();
            if (rec.tombstone) continue;
            builder.add(key, rec);
            wroteAny = true;
        }
        builder.finish();
    }
    std::shared_ptr<SSTable> output = wroteAny ? SSTable::open(sstPath(outNo), outNo) : nullptr;
    if (!output) fs::remove(sstPath(outNo));

    {
        std::lock_guard<std::mutex> lock(mu_);
        // Tables flushed while we were merging are newer: keep them in front.
        std::vector<std::shared_ptr<SSTable>> next(tables_.begin(), tables_.end() - inputs.size());
        if (output) next.push_back(output);
        tables_ = std::move(next);
        writeManifestLocked();
        ++stats_.compactions;
    }
    // Open readers keep their file descriptors, so unlinking is safe.
    for (const auto& t : inputs) fs::remove(t->path());
    return true;
}

EngineStats Engine::stats() const {
    std::lock_guard<std::mutex> lock(mu_);
    EngineStats s = stats_;
    s.tables = tables_.size();
    s.memtableEntries = memtable_->size();
    return s;
}

}  // namespace kv
