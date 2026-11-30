#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "core/change_event.hpp"
#include "core/version.hpp"

namespace recordflow::pgoutput {

struct ColumnInfo {
    std::string name;
    std::uint32_t type_oid = 0;
    std::int32_t type_mod = -1;
    bool part_of_key = false;
};

struct TableInfo {
    std::uint32_t oid = 0;
    std::string schema;
    std::string name;
    char replica_identity = '\0';
    std::vector<ColumnInfo> columns;
};

struct Begin {
    core::Lsn final_lsn = 0;
    std::int64_t commit_ts = 0;
    core::Xid xid = 0;
};

struct Commit {
    std::uint8_t flags = 0;
    core::Lsn commit_lsn = 0;
    core::Lsn end_lsn = 0;
    std::int64_t commit_ts = 0;
};

struct Relation {
    std::shared_ptr<const TableInfo> table;
};

struct Change {
    core::Op op = core::Op::Unknown;
    std::shared_ptr<const TableInfo> table;
    std::optional<core::Row> before;
    bool before_is_key_only = false;
    std::optional<core::Row> after;
};

struct Truncate {
    std::uint8_t options = 0;
    std::vector<std::shared_ptr<const TableInfo>> tables;
};

struct LogicalMessage {
    bool transactional = false;
    core::Lsn lsn = 0;
    std::string prefix;
    std::string content;
};

struct Other {
    char type = 0;
};

using Message = std::variant<Begin, Commit, Relation, Change, Truncate, LogicalMessage, Other>;

}
