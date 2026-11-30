#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "core/change_event.hpp"
#include "core/table_schema.hpp"

namespace recordflow::pg {

inline constexpr std::string_view kWatermarkPrefix = "recordflow";

enum class WatermarkKind : char { Low = 'L', High = 'H' };

struct Watermark {
    WatermarkKind kind = WatermarkKind::Low;
    std::string slot;
    std::string id;
};

inline std::string format_watermark(const Watermark& mark) {
    return std::string(1, static_cast<char>(mark.kind)) + ":" + mark.slot + ":" + mark.id;
}

inline std::optional<Watermark> parse_watermark(std::string_view content) {
    if (content.size() < 4 || content[1] != ':') return std::nullopt;
    if (content[0] != 'L' && content[0] != 'H') return std::nullopt;
    const auto colon = content.find(':', 2);
    if (colon == std::string_view::npos || colon == 2 || colon + 1 == content.size()) return std::nullopt;
    return Watermark{static_cast<WatermarkKind>(content[0]), std::string(content.substr(2, colon - 2)),
                     std::string(content.substr(colon + 1))};
}

struct ChunkRequest {
    std::vector<std::string> after;
    std::optional<std::vector<std::string>> upto;
    bool read_max = false;
    std::size_t limit = 1000;
};

struct ChunkResult {
    std::string snapshot;
    std::optional<std::vector<std::string>> max_pk;
    std::vector<core::Row> rows;
};

class SnapshotQueries {
public:
    virtual ~SnapshotQueries() = default;

    virtual void emit_watermark(const Watermark& mark) = 0;

    virtual ChunkResult select_chunk(const core::TableSchema& table, const ChunkRequest& request) = 0;
};

}
