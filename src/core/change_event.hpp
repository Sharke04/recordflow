#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "core/version.hpp"

namespace recordflow::core {

struct Value {
    enum class Kind { Null, UnchangedToast, Text };

    Kind kind = Kind::Null;
    std::string text;
};

using Row = std::vector<std::pair<std::string, Value>>;

enum class Op { Unknown, Insert, Update, Delete, Truncate, Read };

enum class EventSource { Log, Snapshot };

struct ChangeEvent {
    Op op = Op::Unknown;
    EventSource source = EventSource::Log;
    std::string schema_name;
    std::string table;
    std::vector<std::string> key_columns;
    std::vector<std::string> key;
    std::optional<Row> before;
    std::optional<Row> after;
    Version version;
    Xid xid = 0;
    std::int64_t commit_ts = 0;
};

inline constexpr std::int64_t kPostgresEpochUnixMicros = 946'684'800'000'000;

}
