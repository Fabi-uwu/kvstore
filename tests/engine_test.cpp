#include "storage/engine.h"

#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <thread>

#include "test_util.h"

namespace kv {

namespace {
EngineOptions smallOptions() {
    EngineOptions o;
    o.memtableBytes = 4 * 1024;  // tiny, to force many flushes and compactions
    o.compactionTrigger = 3;
    return o;
}

void expectMatchesModel(const Engine& e, const std::map<std::string, std::string>& model, int keySpace) {
    for (int i = 0; i < keySpace; ++i) {
        std::string k = test::keyOf(i);
        auto it = model.find(k);
        auto got = e.get(k);
        if (it == model.end()) {
            ASSERT_FALSE(got.has_value()) << k;
        } else {
            ASSERT_TRUE(got.has_value()) << k;
            ASSERT_EQ(*got, it->second) << k;
        }
    }
    auto all = e.scan("", "", SIZE_MAX);
    ASSERT_EQ(all.size(), model.size());
    auto it = model.begin();
    for (const auto& [k, v] : all) {
        ASSERT_EQ(k, it->first);
        ASSERT_EQ(v, it->second);
        ++it;
    }
}
}  // namespace

TEST(Engine, PutGetDeleteOverwrite) {
    test::TempDir dir;
    Engine e(dir.str());
    EXPECT_FALSE(e.get("a").has_value());
    e.put("a", "1");
    e.put("a", "2");
    EXPECT_EQ(e.get("a"), "2");
    e.del("a");
    EXPECT_FALSE(e.get("a").has_value());
    EXPECT_THROW(e.put("", "x"), std::invalid_argument);
}

TEST(Engine, RecoversUnflushedWritesFromWal) {
    test::TempDir dir;
    {
        Engine e(dir.str());
        e.put("k1", "v1");
        e.put("k2", "v2");
        e.del("k1");
    }
    Engine e(dir.str());
    EXPECT_FALSE(e.get("k1").has_value());
    EXPECT_EQ(e.get("k2"), "v2");
}

TEST(Engine, TombstoneInMemtableShadowsOlderTable) {
    test::TempDir dir;
    EngineOptions o;
    o.backgroundCompaction = false;
    Engine e(dir.str(), o);
    e.put("k", "old");
    e.flush();
    e.del("k");
    EXPECT_FALSE(e.get("k").has_value());
    e.flush();
    EXPECT_FALSE(e.get("k").has_value());
    EXPECT_EQ(e.stats().tables, 2u);
}

TEST(Engine, CompactionMergesTablesAndDropsDeletedKeys) {
    test::TempDir dir;
    EngineOptions o;
    o.backgroundCompaction = false;
    o.compactionTrigger = 100;
    Engine e(dir.str(), o);
    for (int round = 0; round < 5; ++round) {
        for (int i = 0; i < 100; ++i) e.put(test::keyOf(i), "r" + std::to_string(round));
        e.flush();
    }
    for (int i = 0; i < 50; ++i) e.del(test::keyOf(i));
    e.flush();
    ASSERT_EQ(e.stats().tables, 6u);

    e.compact();
    EXPECT_EQ(e.stats().tables, 1u);
    for (int i = 0; i < 50; ++i) EXPECT_FALSE(e.get(test::keyOf(i)).has_value());
    for (int i = 50; i < 100; ++i) EXPECT_EQ(e.get(test::keyOf(i)), "r4");

    // Only the compacted table (plus MANIFEST and the live WAL) remain on disk.
    int ssts = 0;
    for (const auto& f : std::filesystem::directory_iterator(dir.str())) {
        ssts += f.path().extension() == ".sst";
    }
    EXPECT_EQ(ssts, 1);
}

TEST(Engine, ScanRespectsBoundsLimitAndDeletes) {
    test::TempDir dir;
    EngineOptions o;
    o.backgroundCompaction = false;
    Engine e(dir.str(), o);
    for (int i = 0; i < 20; ++i) e.put(test::keyOf(i), std::to_string(i));
    e.flush();
    e.del(test::keyOf(5));
    e.put(test::keyOf(6), "six");

    auto r = e.scan(test::keyOf(4), test::keyOf(9), 100);
    ASSERT_EQ(r.size(), 4u);  // 4, 6, 7, 8 (5 deleted, 9 excluded)
    EXPECT_EQ(r[0].first, test::keyOf(4));
    EXPECT_EQ(r[1].second, "six");
    EXPECT_EQ(r[3].first, test::keyOf(8));

    EXPECT_EQ(e.scan("", "", 3).size(), 3u);
}

// Property test: random operations against std::map as the reference model,
// with a tiny memtable so flushes and background compactions run constantly.
TEST(Engine, RandomOperationsMatchModelAcrossRestarts) {
    test::TempDir dir;
    std::map<std::string, std::string> model;
    std::mt19937 rng(7);
    const int keySpace = 500;
    for (int restart = 0; restart < 4; ++restart) {
        {
            Engine e(dir.str(), smallOptions());
            expectMatchesModel(e, model, keySpace);
            for (int op = 0; op < 3000; ++op) {
                std::string k = test::keyOf(static_cast<int>(rng() % keySpace));
                if (rng() % 4 == 0) {
                    e.del(k);
                    model.erase(k);
                } else {
                    std::string v = "v" + std::to_string(rng());
                    e.put(k, v);
                    model[k] = v;
                }
            }
            expectMatchesModel(e, model, keySpace);
            EXPECT_GT(e.stats().flushes, 0u);
        }
    }
}

// Kills a writer process without running any destructor and checks that every
// write that returned before the crash is still there.
TEST(Engine, SurvivesProcessCrash) {
    test::TempDir dir;
    const int n = 2000;
    pid_t pid = fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        auto* e = new Engine(dir.str(), smallOptions());  // intentionally leaked: we crash
        for (int i = 0; i < n; ++i) e->put(test::keyOf(i), "v" + std::to_string(i));
        _exit(0);
    }
    int status = 0;
    waitpid(pid, &status, 0);
    ASSERT_TRUE(WIFEXITED(status));

    Engine e(dir.str(), smallOptions());
    for (int i = 0; i < n; ++i) ASSERT_EQ(e.get(test::keyOf(i)), "v" + std::to_string(i)) << i;
}

TEST(Engine, IgnoresOrphanAndTempFilesLeftByACrash) {
    test::TempDir dir;
    {
        Engine e(dir.str());
        e.put("a", "1");
        e.flush();
    }
    // A table that never made it into the MANIFEST, and a half-written temp file.
    std::ofstream(dir.file("sst-999.sst")) << "garbage";
    std::ofstream(dir.file("sst-1000.sst.tmp")) << "garbage";

    Engine e(dir.str());
    EXPECT_EQ(e.get("a"), "1");
    EXPECT_FALSE(std::filesystem::exists(dir.file("sst-999.sst")));
    EXPECT_FALSE(std::filesystem::exists(dir.file("sst-1000.sst.tmp")));
}

TEST(Engine, ConcurrentReadersAndWriter) {
    test::TempDir dir;
    Engine e(dir.str(), smallOptions());
    const int n = 3000;
    std::atomic<int> written{0};
    std::atomic<bool> failed{false};

    std::thread writer([&] {
        for (int i = 0; i < n; ++i) {
            e.put(test::keyOf(i), "v" + std::to_string(i));
            written.store(i + 1, std::memory_order_release);
        }
    });
    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937 rng(static_cast<unsigned>(r));
            while (written.load(std::memory_order_acquire) < n) {
                int upto = written.load(std::memory_order_acquire);
                if (upto == 0) continue;
                int i = static_cast<int>(rng() % static_cast<unsigned>(upto));
                // Anything already written must always be visible.
                if (e.get(test::keyOf(i)) != "v" + std::to_string(i)) failed = true;
            }
        });
    }
    writer.join();
    for (auto& t : readers) t.join();
    EXPECT_FALSE(failed.load());
    for (int i = 0; i < n; ++i) ASSERT_EQ(e.get(test::keyOf(i)), "v" + std::to_string(i));
}

}  // namespace kv
