#pragma once
// Client commands: parsing of the text protocol and the binary form stored in
// Raft log entries.
//
//   PUT <key> <value...>   -> OK
//   GET <key>              -> VALUE <value> | NOT_FOUND
//   DEL <key>              -> OK
//   STATUS                 -> STATUS id=.. role=.. term=.. leader=.. commit=..
// Errors: "ERR <reason>"; a follower answers "REDIRECT <host:port>" of the leader.

#include <cstdint>
#include <optional>
#include <string>

namespace kv::server {

enum class Op : uint8_t { Put = 1, Del = 2, Get = 3, Status = 4 };

struct Command {
    Op op = Op::Get;
    std::string key;
    std::string value;
};

constexpr size_t kMaxKeyBytes = 1024;
constexpr size_t kMaxValueBytes = 64 * 1024;

// Parses one protocol line. On failure returns nullopt and sets `error`.
std::optional<Command> parseCommand(const std::string& line, std::string& error);

std::string encodeCommand(const Command& c);
std::optional<Command> decodeCommand(const std::string& data);

}  // namespace kv::server
