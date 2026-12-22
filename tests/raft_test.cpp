#include "raft/raft.h"

#include <gtest/gtest.h>

#include "raft/storage.h"
#include "raft_cluster.h"
#include "test_util.h"

namespace kv::raft {

using test::Cluster;

namespace {
// Commands that were acknowledged as committed, without the leaders' no-ops.
std::vector<std::string> commands(const std::vector<std::string>& applied) {
    std::vector<std::string> out;
    for (const auto& d : applied) {
        if (!d.empty()) out.push_back(d);
    }
    return out;
}
}  // namespace

TEST(RaftMessage, EncodeDecodeRoundTrip) {
    Message m;
    m.type = MsgType::AppendEntries;
    m.from = 1;
    m.to = 2;
    m.term = 7;
    m.prevLogIndex = 3;
    m.prevLogTerm = 6;
    m.leaderCommit = 2;
    m.entries = {{7, 4, "put a 1"}, {7, 5, ""}};
    auto d = decodeMessage(encodeMessage(m));
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->type, MsgType::AppendEntries);
    EXPECT_EQ(d->term, 7u);
    ASSERT_EQ(d->entries.size(), 2u);
    EXPECT_EQ(d->entries[0].data, "put a 1");
    EXPECT_EQ(d->entries[1].index, 5u);
}

TEST(RaftMessage, RejectsTruncatedOrGarbageInput) {
    Message m;
    m.type = MsgType::RequestVote;
    std::string enc = encodeMessage(m);
    EXPECT_FALSE(decodeMessage(enc.substr(0, enc.size() - 1)).has_value());
    EXPECT_FALSE(decodeMessage(enc + "x").has_value());
    EXPECT_FALSE(decodeMessage("").has_value());
    enc[0] = 9;  // unknown type
    EXPECT_FALSE(decodeMessage(enc).has_value());
}

TEST(Raft, SingleNodeBecomesLeaderAndCommitsAlone) {
    Cluster c(1, 1);
    ASSERT_EQ(c.waitForLeader(), 1u);
    ASSERT_TRUE(c.proposeAndCommit("x"));
    EXPECT_EQ(commands(c.applied(1)), std::vector<std::string>{"x"});
}

TEST(Raft, ElectsExactlyOneLeader) {
    for (uint64_t seed = 1; seed <= 20; ++seed) {
        Cluster c(5, seed);
        uint64_t l = c.waitForLeader();
        ASSERT_NE(l, 0u) << "seed " << seed;
        c.run(50);
        int leaders = 0;
        for (uint64_t id : c.ids()) {
            leaders += c.node(id).role() == Role::Leader;
            EXPECT_EQ(c.node(id).leaderId(), c.leader()) << "node " << id << " disagrees on leader";
        }
        EXPECT_EQ(leaders, 1) << "seed " << seed;
    }
}

TEST(Raft, FollowersDoNotAcceptProposals) {
    Cluster c(3, 2);
    uint64_t l = c.waitForLeader();
    for (uint64_t id : c.ids()) {
        if (id != l) EXPECT_FALSE(c.node(id).propose("nope").has_value());
    }
}

TEST(Raft, ReplicatesCommandsInOrderToEveryNode) {
    Cluster c(3, 3);
    for (int i = 0; i < 50; ++i) ASSERT_TRUE(c.proposeAndCommit("cmd" + std::to_string(i)));
    c.run(20);
    std::vector<std::string> expected;
    for (int i = 0; i < 50; ++i) expected.push_back("cmd" + std::to_string(i));
    for (uint64_t id : c.ids()) EXPECT_EQ(commands(c.applied(id)), expected) << "node " << id;
}

TEST(Raft, NewLeaderAfterCrashKeepsCommittedEntries) {
    Cluster c(3, 4);
    for (int i = 0; i < 10; ++i) ASSERT_TRUE(c.proposeAndCommit("a" + std::to_string(i)));
    uint64_t old = c.leader();
    c.crash(old);

    uint64_t next = c.waitForLeader();
    ASSERT_NE(next, 0u);
    ASSERT_NE(next, old);
    for (int i = 0; i < 10; ++i) ASSERT_TRUE(c.proposeAndCommit("b" + std::to_string(i)));

    c.restart(old);  // replays its log and catches up from the new leader
    c.run(100);
    for (uint64_t id : c.ids()) EXPECT_EQ(commands(c.applied(id)).size(), 20u) << "node " << id;
    EXPECT_EQ(commands(c.applied(old)), commands(c.applied(next)));
}

TEST(Raft, MinorityPartitionCannotCommitAndIsOverwrittenAfterHeal) {
    Cluster c(5, 5);
    ASSERT_TRUE(c.proposeAndCommit("before"));
    uint64_t old = c.leader();
    uint64_t buddy = old == 1 ? 2 : 1;
    c.partition({old, buddy});

    // The old leader is cut off from the majority: its entry must not commit.
    auto stale = c.node(old).propose("lost");
    ASSERT_TRUE(stale.has_value());
    c.run(100);
    EXPECT_LT(c.node(old).commitIndex(), stale->first);

    // The majority side elects a leader and keeps making progress.
    uint64_t fresh = 0;
    for (int i = 0; i < 500 && fresh == 0; ++i) {
        c.tick();
        for (uint64_t id : c.ids()) {
            if (id != old && id != buddy && c.node(id).role() == Role::Leader) fresh = id;
        }
    }
    ASSERT_NE(fresh, 0u);
    auto r = c.node(fresh).propose("after");
    ASSERT_TRUE(r.has_value());
    c.run(50);

    c.heal();
    c.run(200);
    EXPECT_NE(c.node(old).role(), Role::Leader);
    for (uint64_t id : c.ids()) {
        EXPECT_EQ(commands(c.applied(id)), (std::vector<std::string>{"before", "after"})) << "node " << id;
    }
}

TEST(Raft, FileStoragePersistsAcrossRestartAndTruncates) {
    kv::test::TempDir dir;
    {
        FileStorage s(dir.str(), true);
        s.saveHardState({5, 2});
        s.truncateAndAppend(1, {{1, 1, "a"}, {1, 2, "b"}, {2, 3, "c"}});
    }
    {
        FileStorage s(dir.str(), true);
        EXPECT_EQ(s.hardState().term, 5u);
        EXPECT_EQ(s.hardState().votedFor, 2u);
        ASSERT_EQ(s.entries().size(), 3u);
        s.truncateAndAppend(3, {{3, 3, "c2"}});  // conflict at index 3
        s.truncateAndAppend(4, {{3, 4, "d"}});
    }
    FileStorage s(dir.str(), true);
    ASSERT_EQ(s.entries().size(), 4u);
    EXPECT_EQ(s.entries()[2].data, "c2");
    EXPECT_EQ(s.entries()[3].data, "d");
    EXPECT_THROW(s.truncateAndAppend(9, {}), std::out_of_range);
}

// Chaos test: message loss, reordering, partitions, crashes and restarts. The
// cluster checks election safety and state machine safety on every step; at
// the end every acknowledged command must be on every node, in the same order.
TEST(Raft, ChaosKeepsSafetyAndLosesNoAcknowledgedWrite) {
    for (uint64_t seed = 1; seed <= 100; ++seed) {
        Cluster c(5, seed);
        c.setDropRate(0.15);
        std::mt19937_64 rng(seed);
        std::vector<std::string> acked;
        for (int step = 0; step < 200; ++step) {
            switch (rng() % 6) {
                case 0: {
                    uint64_t victim = c.ids()[rng() % c.ids().size()];
                    int down = 0;
                    for (uint64_t id : c.ids()) down += !c.isUp(id);
                    if (c.isUp(victim) && down < 2) c.crash(victim);  // keep a majority alive
                    break;
                }
                case 1:
                    for (uint64_t id : c.ids()) {
                        if (!c.isUp(id)) c.restart(id);
                    }
                    break;
                case 2: {
                    std::set<uint64_t> side;
                    for (uint64_t id : c.ids()) {
                        if (rng() % 2) side.insert(id);
                    }
                    c.partition(side);
                    break;
                }
                case 3:
                    c.heal();
                    break;
                default: {
                    std::string cmd = "s" + std::to_string(seed) + "-" + std::to_string(step);
                    if (c.proposeAndCommit(cmd, 200)) acked.push_back(cmd);
                    break;
                }
            }
            c.run(5);
            if (::testing::Test::HasFatalFailure()) return;
        }
        c.heal();
        c.setDropRate(0.0);
        for (uint64_t id : c.ids()) {
            if (!c.isUp(id)) c.restart(id);
        }
        // A proposal made to a leader that is deposed right after is legitimately
        // dropped; like a real client, retry a few times.
        bool committed = false;
        for (int attempt = 0; attempt < 5 && !committed; ++attempt) committed = c.proposeAndCommit("final");
        ASSERT_TRUE(committed) << "cluster did not recover (seed " << seed << ")";
        c.run(300);

        auto reference = commands(c.applied(1));
        for (uint64_t id : c.ids()) EXPECT_EQ(commands(c.applied(id)), reference) << "seed " << seed;
        for (const auto& cmd : acked) {
            EXPECT_NE(std::find(reference.begin(), reference.end(), cmd), reference.end())
                << "acknowledged write lost: " << cmd << " (seed " << seed << ")";
        }
        EXPECT_GT(acked.size(), 5u) << "cluster made too little progress (seed " << seed << ")";
    }
}

}  // namespace kv::raft
