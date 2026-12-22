#include "storage/skiplist.h"

#include <gtest/gtest.h>

#include <map>
#include <random>

namespace kv {

TEST(SkipList, InsertFindAndOverwrite) {
    SkipList<int> list;
    EXPECT_TRUE(list.put("b", 2));
    EXPECT_TRUE(list.put("a", 1));
    EXPECT_FALSE(list.put("b", 20));  // overwrite, not a new key

    ASSERT_NE(list.find("b"), nullptr);
    EXPECT_EQ(*list.find("b"), 20);
    EXPECT_EQ(*list.find("a"), 1);
    EXPECT_EQ(list.find("c"), nullptr);
    EXPECT_EQ(list.size(), 2u);
}

TEST(SkipList, IteratesInSortedOrderMatchingStdMap) {
    SkipList<int> list;
    std::map<std::string, int> model;
    std::mt19937 rng(42);
    for (int i = 0; i < 20000; ++i) {
        std::string key = "k" + std::to_string(rng() % 5000);
        list.put(key, i);
        model[key] = i;
    }
    ASSERT_EQ(list.size(), model.size());
    auto it = model.begin();
    for (auto* n = list.first(); n; n = n->next[0], ++it) {
        ASSERT_EQ(n->key, it->first);
        ASSERT_EQ(n->value, it->second);
    }
    EXPECT_EQ(it, model.end());
}

TEST(SkipList, LowerBound) {
    SkipList<int> list;
    for (const char* k : {"b", "d", "f"}) list.put(k, 0);
    EXPECT_EQ(list.lowerBoundNode("a")->key, "b");
    EXPECT_EQ(list.lowerBoundNode("d")->key, "d");
    EXPECT_EQ(list.lowerBoundNode("e")->key, "f");
    EXPECT_EQ(list.lowerBoundNode("g"), nullptr);
}

}  // namespace kv
