// kvnode: one member of a replicated key-value cluster.
//
//   kvnode --id 1 --cluster 1=127.0.0.1:7001:8001,2=127.0.0.1:7002:8002,3=127.0.0.1:7003:8003 \
//          --data ./data/n1 [--no-fsync]
//
// Each cluster entry is id=host:raftPort:clientPort.

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <stdexcept>
#include <string>

#include "server/node.h"

namespace {

uint16_t parsePort(const std::string& s) {
    int p = std::stoi(s);
    if (p <= 0 || p > 65535) throw std::invalid_argument("bad port " + s);
    return static_cast<uint16_t>(p);
}

std::vector<kv::server::Member> parseCluster(const std::string& spec) {
    std::vector<kv::server::Member> out;
    std::stringstream ss(spec);
    std::string item;
    while (std::getline(ss, item, ',')) {
        auto eq = item.find('=');
        auto c1 = item.find(':', eq);
        auto c2 = item.find(':', c1 == std::string::npos ? c1 : c1 + 1);
        if (eq == std::string::npos || c1 == std::string::npos || c2 == std::string::npos) {
            throw std::invalid_argument("bad cluster entry '" + item + "', want id=host:raftPort:clientPort");
        }
        kv::server::Member m;
        m.id = std::stoull(item.substr(0, eq));
        m.host = item.substr(eq + 1, c1 - eq - 1);
        m.raftPort = parsePort(item.substr(c1 + 1, c2 - c1 - 1));
        m.clientPort = parsePort(item.substr(c2 + 1));
        if (m.id == 0) throw std::invalid_argument("node ids must be > 0");
        out.push_back(m);
    }
    return out;
}

[[noreturn]] void usage() {
    std::fprintf(stderr, "usage: kvnode --id N --cluster id=host:raftPort:clientPort,... --data DIR [--tick-ms N] [--no-fsync]\n");
    std::exit(2);
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);
    kv::server::NodeConfig cfg;
    try {
        for (int i = 1; i < argc; ++i) {
            std::string a = argv[i];
            if (a == "--id" && i + 1 < argc) {
                cfg.id = std::stoull(argv[++i]);
            } else if (a == "--cluster" && i + 1 < argc) {
                cfg.members = parseCluster(argv[++i]);
            } else if (a == "--data" && i + 1 < argc) {
                cfg.dataDir = argv[++i];
            } else if (a == "--tick-ms" && i + 1 < argc) {
                cfg.tickMs = std::stoi(argv[++i]);
                if (cfg.tickMs <= 0) throw std::invalid_argument("--tick-ms must be > 0");
            } else if (a == "--no-fsync") {
                cfg.fsync = false;
            } else {
                usage();
            }
        }
        if (cfg.id == 0 || cfg.members.empty() || cfg.dataDir.empty()) usage();
        kv::server::Node node(cfg);
        node.run();
    } catch (const std::exception& e) {
        std::fprintf(stderr, "kvnode: %s\n", e.what());
        return 1;
    }
}
