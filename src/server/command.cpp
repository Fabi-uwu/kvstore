#include "server/command.h"

#include <cctype>

#include "util/coding.h"

namespace kv::server {
namespace {

std::string nextToken(const std::string& s, size_t& pos) {
    while (pos < s.size() && s[pos] == ' ') ++pos;
    size_t start = pos;
    while (pos < s.size() && s[pos] != ' ') ++pos;
    return s.substr(start, pos - start);
}

bool validKey(const std::string& k) {
    if (k.empty() || k.size() > kMaxKeyBytes) return false;
    for (unsigned char c : k) {
        if (std::isspace(c) || std::iscntrl(c)) return false;
    }
    return true;
}

}  // namespace

std::optional<Command> parseCommand(const std::string& line, std::string& error) {
    size_t pos = 0;
    std::string verb = nextToken(line, pos);
    for (auto& ch : verb) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));

    Command c;
    if (verb == "STATUS") {
        c.op = Op::Status;
        return c;
    }
    if (verb == "PUT") {
        c.op = Op::Put;
    } else if (verb == "GET") {
        c.op = Op::Get;
    } else if (verb == "DEL") {
        c.op = Op::Del;
    } else {
        error = "unknown command";
        return std::nullopt;
    }

    c.key = nextToken(line, pos);
    if (!validKey(c.key)) {
        error = "key must be 1-1024 bytes without spaces or control characters";
        return std::nullopt;
    }
    if (c.op == Op::Put) {
        if (pos < line.size()) c.value = line.substr(pos + 1);  // rest of the line, spaces allowed
        if (c.value.size() > kMaxValueBytes) {
            error = "value larger than 64 KiB";
            return std::nullopt;
        }
    } else if (!nextToken(line, pos).empty()) {
        error = "too many arguments";
        return std::nullopt;
    }
    return c;
}

std::string encodeCommand(const Command& c) {
    std::string out;
    putU8(out, static_cast<uint8_t>(c.op));
    putBytes(out, c.key);
    putBytes(out, c.value);
    return out;
}

std::optional<Command> decodeCommand(const std::string& data) {
    Decoder d(data);
    Command c;
    uint8_t op = 0;
    if (!d.u8(op) || op < 1 || op > 3 || !d.bytes(c.key) || !d.bytes(c.value) || !d.empty()) {
        return std::nullopt;
    }
    c.op = static_cast<Op>(op);
    return c;
}

}  // namespace kv::server
