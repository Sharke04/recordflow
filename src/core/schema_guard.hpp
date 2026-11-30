#pragma once

#include <functional>
#include <string>
#include <vector>

#include "core/table_schema.hpp"
#include "pgoutput/messages.hpp"

namespace recordflow::core {

struct TargetColumn {
    std::string name;
    std::string type;
    std::string source_type;

    bool operator==(const TargetColumn& other) const { return name == other.name && type == other.type; }
};

struct TargetSchema {
    std::vector<TargetColumn> columns;
    std::vector<std::string> sorting_key;
};

struct SchemaDiff {
    std::vector<std::string> lines;

    bool empty() const { return lines.empty(); }
    std::string text() const;
};

TargetSchema derive_target(const TableSchema& table);

SchemaDiff compare(const TargetSchema& existing, const TargetSchema& derived);

using TypeLookup = std::function<void(ColumnSchema& column)>;

bool same_table(const TableSchema& known, const pgoutput::TableInfo& relation);

SchemaDiff compare_relation(const TableSchema& known, const pgoutput::TableInfo& relation,
                            const TypeLookup& lookup);

}
