// Storage engine benchmark: random writes, then random point reads (hits and
// misses), reporting throughput and latency percentiles.
//
//   kvbench [--keys N] [--value-size B] [--sync] [--dir PATH]

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "storage/engine.h"

using Clock = std::chrono::steady_clock;

namespace {

struct Config {
    int keys = 1000000;
    int valueSize = 100;
    bool sync = false;
    std::string dir = "/tmp/kvbench-data";
};

Config parseArgs(int argc, char** argv) {
    Config c;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--keys" && i + 1 < argc) {
            c.keys = std::atoi(argv[++i]);
        } else if (a == "--value-size" && i + 1 < argc) {
            c.valueSize = std::atoi(argv[++i]);
        } else if (a == "--sync") {
            c.sync = true;
        } else if (a == "--dir" && i + 1 < argc) {
            c.dir = argv[++i];
        } else {
            std::fprintf(stderr, "usage: kvbench [--keys N] [--value-size B] [--sync] [--dir PATH]\n");
            std::exit(2);
        }
    }
    if (c.keys <= 0 || c.valueSize < 0) {
        std::fprintf(stderr, "--keys must be > 0 and --value-size >= 0\n");
        std::exit(2);
    }
    return c;
}

std::string key(uint64_t i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "user%016llx", static_cast<unsigned long long>(i));
    return buf;
}

double percentile(std::vector<double>& v, double p) {
    size_t idx = std::min(v.size() - 1, static_cast<size_t>(p * static_cast<double>(v.size())));
    std::nth_element(v.begin(), v.begin() + static_cast<long>(idx), v.end());
    return v[idx];
}

void report(const char* name, int ops, double seconds, std::vector<double>& latUs) {
    std::printf("%-14s %9d ops  %10.0f ops/s  p50 %7.2f us  p99 %8.2f us  p99.9 %8.2f us\n", name, ops,
                ops / seconds, percentile(latUs, 0.50), percentile(latUs, 0.99), percentile(latUs, 0.999));
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg = parseArgs(argc, argv);
    std::filesystem::remove_all(cfg.dir);

    std::vector<uint64_t> order(static_cast<size_t>(cfg.keys));
    std::iota(order.begin(), order.end(), 0);
    std::mt19937_64 rng(1);
    std::shuffle(order.begin(), order.end(), rng);
    std::string value(static_cast<size_t>(cfg.valueSize), 'x');

    kv::EngineOptions opts;
    opts.syncWrites = cfg.sync;
    kv::Engine engine(cfg.dir, opts);
    std::printf("keys=%d value=%dB key=20B sync=%s\n", cfg.keys, cfg.valueSize, cfg.sync ? "fsync-per-write" : "off");

    std::vector<double> lat(order.size());
    auto t0 = Clock::now();
    for (size_t i = 0; i < order.size(); ++i) {
        auto s = Clock::now();
        engine.put(key(order[i]), value);
        lat[i] = std::chrono::duration<double, std::micro>(Clock::now() - s).count();
    }
    double writeSecs = std::chrono::duration<double>(Clock::now() - t0).count();
    report("random write", cfg.keys, writeSecs, lat);

    engine.flush();
    engine.compact();
    auto st = engine.stats();
    std::printf("after compaction: %zu table(s), %llu flushes\n", st.tables,
                static_cast<unsigned long long>(st.flushes));

    std::shuffle(order.begin(), order.end(), rng);
    t0 = Clock::now();
    size_t found = 0;
    for (size_t i = 0; i < order.size(); ++i) {
        auto s = Clock::now();
        found += engine.get(key(order[i])).has_value();
        lat[i] = std::chrono::duration<double, std::micro>(Clock::now() - s).count();
    }
    report("random read", cfg.keys, std::chrono::duration<double>(Clock::now() - t0).count(), lat);
    if (found != order.size()) {
        std::fprintf(stderr, "ERROR: %zu of %zu keys missing\n", order.size() - found, order.size());
        return 1;
    }

    t0 = Clock::now();
    for (size_t i = 0; i < order.size(); ++i) {
        auto s = Clock::now();
        engine.get(key(order[i] + static_cast<uint64_t>(cfg.keys)));  // never written
        lat[i] = std::chrono::duration<double, std::micro>(Clock::now() - s).count();
    }
    report("missing read", cfg.keys, std::chrono::duration<double>(Clock::now() - t0).count(), lat);

    std::filesystem::remove_all(cfg.dir);
    return 0;
}
