#pragma once

#include <cstdint>
#include <string>

#include "core/table_schema.hpp"

namespace recordflow::sink::clickhouse {

enum class ChKind {
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    String,
    LowCardinalityString,
    Decimal,
    Date32,
    DateTime64,
    DateTime64Utc,
    Uuid,
};

enum class PgText { Integer, Float, Bool, Numeric, Date, Timestamp, TimestampTz, Uuid, Bytea, Text };

struct ChType {
    ChKind kind = ChKind::String;
    PgText source = PgText::Text;
    bool nullable = false;
    int precision = 0;
    int scale = 0;

    std::string name() const;

    bool operator==(const ChType&) const = default;
};

ChType map_type(const core::ColumnSchema& column, bool part_of_primary_key);

namespace pg_oid {
inline constexpr std::uint32_t kBool = 16;
inline constexpr std::uint32_t kBytea = 17;
inline constexpr std::uint32_t kChar = 18;
inline constexpr std::uint32_t kName = 19;
inline constexpr std::uint32_t kInt8 = 20;
inline constexpr std::uint32_t kInt2 = 21;
inline constexpr std::uint32_t kInt4 = 23;
inline constexpr std::uint32_t kText = 25;
inline constexpr std::uint32_t kJson = 114;
inline constexpr std::uint32_t kFloat4 = 700;
inline constexpr std::uint32_t kFloat8 = 701;
inline constexpr std::uint32_t kBpchar = 1042;
inline constexpr std::uint32_t kVarchar = 1043;
inline constexpr std::uint32_t kDate = 1082;
inline constexpr std::uint32_t kTimestamp = 1114;
inline constexpr std::uint32_t kTimestampTz = 1184;
inline constexpr std::uint32_t kNumeric = 1700;
inline constexpr std::uint32_t kUuid = 2950;
inline constexpr std::uint32_t kJsonb = 3802;
}

}
