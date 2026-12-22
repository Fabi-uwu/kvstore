#include "storage/bloom.h"

#include <gtest/gtest.h>

namespace kv {

TEST(BloomFilter, NoFalseNegatives) {
    BloomFilter f(10000);
    for (int i = 0; i < 10000; ++i) f.add("present-" + std::to_string(i));
    for (int i = 0; i < 10000; ++i) ASSERT_TRUE(f.mayContain("present-" + std::to_string(i)));
}

TEST(BloomFilter, FalsePositiveRateNearOnePercent) {
    BloomFilter f(10000);
    for (int i = 0; i < 10000; ++i) f.add("present-" + std::to_string(i));
    int falsePositives = 0;
    const int probes = 100000;
    for (int i = 0; i < probes; ++i) falsePositives += f.mayContain("absent-" + std::to_string(i));
    double rate = static_cast<double>(falsePositives) / probes;
    EXPECT_LT(rate, 0.02) << "false positive rate " << rate;
}

TEST(BloomFilter, SerializeRoundTrip) {
    BloomFilter f(100);
    f.add("alpha");
    f.add("beta");
    BloomFilter g(1);
    ASSERT_TRUE(BloomFilter::deserialize(f.serialize(), g));
    EXPECT_TRUE(g.mayContain("alpha"));
    EXPECT_TRUE(g.mayContain("beta"));
}

TEST(BloomFilter, RejectsMalformedInput) {
    BloomFilter g(1);
    EXPECT_FALSE(BloomFilter::deserialize("", g));
    EXPECT_FALSE(BloomFilter::deserialize(std::string("\x05\x00\x00\x00\xff\x00\x00\x00", 8), g));
}

}  // namespace kv
