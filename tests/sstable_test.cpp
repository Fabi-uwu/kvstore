#include "storage/sstable.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "test_util.h"

namespace kv {

namespace {
std::shared_ptr<SSTable> buildTable(const std::string& path, int n) {
    SSTableBuilder b(path, static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        bool tomb = i % 10 == 9;
        b.add(test::keyOf(i * 2), Record{tomb ? "" : "v" + std::to_string(i), tomb});
    }
    b.finish();
    return SSTable::open(path, 1);
}
}  // namespace

TEST(SSTable, PointLookupsAcrossBlocks) {
    test::TempDir dir;
    auto t = buildTable(dir.file("t.sst"), 1000);  // even keys only
    EXPECT_EQ(t->entryCount(), 1000u);
    EXPECT_EQ(t->blockCount(), (1000 + SSTableBuilder::kBlockEntries - 1) / SSTableBuilder::kBlockEntries);

    for (int i = 0; i < 1000; ++i) {
        auto r = t->get(test::keyOf(i * 2));
        ASSERT_TRUE(r.has_value()) << i;
        if (i % 10 == 9) {
            EXPECT_TRUE(r->tombstone);
        } else {
            EXPECT_EQ(r->value, "v" + std::to_string(i));
        }
        EXPECT_FALSE(t->get(test::keyOf(i * 2 + 1)).has_value());  // odd keys absent
    }
    EXPECT_FALSE(t->get("").has_value());
    EXPECT_FALSE(t->get("zzz").has_value());
}

TEST(SSTable, BuilderRejectsUnsortedKeys) {
    test::TempDir dir;
    SSTableBuilder b(dir.file("t.sst"), 2);
    b.add("b", Record{"1", false});
    EXPECT_THROW(b.add("a", Record{"2", false}), std::logic_error);
    EXPECT_THROW(b.add("b", Record{"2", false}), std::logic_error);
}

TEST(SSTable, UnfinishedBuilderLeavesNoFile) {
    test::TempDir dir;
    {
        SSTableBuilder b(dir.file("t.sst"), 1);
        b.add("a", Record{"1", false});
    }  // destroyed without finish(), like a crash mid-flush
    EXPECT_FALSE(std::filesystem::exists(dir.file("t.sst")));
    EXPECT_FALSE(std::filesystem::exists(dir.file("t.sst.tmp")));
}

TEST(SSTable, DetectsCorruptFooter) {
    test::TempDir dir;
    std::string path = dir.file("t.sst");
    buildTable(path, 10);
    auto size = std::filesystem::file_size(path);
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(size - 1));
        f.put('\x00');  // break the magic number
    }
    EXPECT_THROW(SSTable::open(path, 1), std::runtime_error);
}

}  // namespace kv
