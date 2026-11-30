#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace recordflow::core {

struct ColumnSchema {
    std::string name;
    std::uint32_t type_oid = 0;
    std::int32_t type_mod = -1;
    std::string type_name;
    bool not_null = false;
    bool is_enum = false;
};

struct TableSchema {
    std::string schema;
    std::string name;
    std::uint32_t oid = 0;
    char replica_identity = 'd';
    std::vector<ColumnSchema> columns;
    std::vector<std::string> primary_key;

    std::string qualified() const { return schema + "." + name; }
};

}
