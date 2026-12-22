#include "server/command.h"

#include <gtest/gtest.h>

namespace kv::server {

TEST(Command, ParsesEachVerb) {
    std::string err;
    auto put = parseCommand("PUT user:1 hello world", err);
    ASSERT_TRUE(put.has_value());
    EXPECT_EQ(put->op, Op::Put);
    EXPECT_EQ(put->key, "user:1");
    EXPECT_EQ(put->value, "hello world");  // value keeps its spaces

    auto get = parseCommand("get user:1", err);  // verbs are case-insensitive
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(get->op, Op::Get);

    EXPECT_EQ(parseCommand("DEL k", err)->op, Op::Del);
    EXPECT_EQ(parseCommand("STATUS", err)->op, Op::Status);
    EXPECT_EQ(parseCommand("PUT k", err)->value, "");
}

TEST(Command, RejectsInvalidInput) {
    std::string err;
    EXPECT_FALSE(parseCommand("", err).has_value());
    EXPECT_FALSE(parseCommand("FLY k", err).has_value());
    EXPECT_FALSE(parseCommand("GET", err).has_value());
    EXPECT_FALSE(parseCommand("GET a b", err).has_value());
    EXPECT_FALSE(parseCommand("GET " + std::string(kMaxKeyBytes + 1, 'k'), err).has_value());
    EXPECT_FALSE(parseCommand("PUT k " + std::string(kMaxValueBytes + 1, 'v'), err).has_value());
    EXPECT_FALSE(parseCommand(std::string("GET a\x01"), err).has_value());
    EXPECT_FALSE(err.empty());
}

TEST(Command, BinaryRoundTripAndRejectsCorruption) {
    Command c{Op::Put, "k", "v v"};
    auto d = decodeCommand(encodeCommand(c));
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->key, "k");
    EXPECT_EQ(d->value, "v v");
    EXPECT_FALSE(decodeCommand("").has_value());
    EXPECT_FALSE(decodeCommand(encodeCommand(c) + "x").has_value());
    Command status{Op::Status, "", ""};
    EXPECT_FALSE(decodeCommand(encodeCommand(status)).has_value());  // never stored in the log
}

}  // namespace kv::server
