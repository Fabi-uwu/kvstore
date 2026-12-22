#include "storage/wal.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "test_util.h"

namespace kv {

TEST(Wal, AppendAndReadBack) {
    test::TempDir dir;
    std::string path = dir.file("a.log");
    {
        LogWriter w(path, /*syncEachWrite=*/true);
        w.append("one");
        w.append("");
        w.append(std::string(100000, 'x'));
    }
    LogContents c = readLog(path);
    ASSERT_EQ(c.records.size(), 3u);
    EXPECT_EQ(c.records[0], "one");
    EXPECT_EQ(c.records[1], "");
    EXPECT_EQ(c.records[2].size(), 100000u);
    EXPECT_FALSE(c.hadCorruptTail);
}

TEST(Wal, MissingFileIsEmptyLog) {
    test::TempDir dir;
    EXPECT_TRUE(readLog(dir.file("nope.log")).records.empty());
}

// Simulates a crash in the middle of writing the last record.
TEST(Wal, TornTailIsDiscardedAndNewAppendsStayReadable) {
    test::TempDir dir;
    std::string path = dir.file("a.log");
    {
        LogWriter w(path, false);
        w.append("first");
        w.append("second");
    }
    auto size = std::filesystem::file_size(path);
    std::filesystem::resize_file(path, size - 3);  // cut into "second"

    LogContents c = readLog(path);
    ASSERT_EQ(c.records.size(), 1u);
    EXPECT_TRUE(c.hadCorruptTail);

    {
        LogWriter w(path, false);  // must truncate the torn bytes before appending
        w.append("third");
    }
    c = readLog(path);
    ASSERT_EQ(c.records.size(), 2u);
    EXPECT_EQ(c.records[0], "first");
    EXPECT_EQ(c.records[1], "third");
    EXPECT_FALSE(c.hadCorruptTail);
}

TEST(Wal, ChecksumMismatchStopsReading) {
    test::TempDir dir;
    std::string path = dir.file("a.log");
    {
        LogWriter w(path, false);
        w.append("good");
        w.append("flipped");
        w.append("after");
    }
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(8 + 4 + 8 + 2);  // inside the payload of the second record
        f.put('#');
    }
    LogContents c = readLog(path);
    ASSERT_EQ(c.records.size(), 1u);
    EXPECT_EQ(c.records[0], "good");
    EXPECT_TRUE(c.hadCorruptTail);
}

TEST(Wal, RewriteReplacesContentsAtomically) {
    test::TempDir dir;
    std::string path = dir.file("a.log");
    {
        LogWriter w(path, false);
        w.append("old");
    }
    rewriteLog(path, {"x", "y"});
    LogContents c = readLog(path);
    ASSERT_EQ(c.records.size(), 2u);
    EXPECT_EQ(c.records[1], "y");
    EXPECT_FALSE(std::filesystem::exists(path + ".tmp"));
}

}  // namespace kv
