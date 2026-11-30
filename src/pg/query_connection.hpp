#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "pg/conninfo.hpp"
#include "pg/snapshot_queries.hpp"

struct pg_conn;

namespace recordflow::pg {

using Param = std::optional<std::string>;

struct QueryResult {
    std::vector<std::string> column_names;
    std::vector<std::uint32_t> column_types;
    std::vector<std::int32_t> column_mods;
    std::vector<std::uint32_t> column_tables;
    std::vector<std::vector<std::optional<std::string>>> rows;

    std::size_t size() const { return rows.size(); }
    bool empty() const { return rows.empty(); }
};

class QueryConnection : public SnapshotQueries {
public:
    explicit QueryConnection(KeyValues params);
    ~QueryConnection() override;
    QueryConnection(const QueryConnection&) = delete;
    QueryConnection& operator=(const QueryConnection&) = delete;

    QueryResult exec(const std::string& sql, const std::vector<Param>& params = {});

    std::string escape_identifier(const std::string& name);

    void emit_watermark(const Watermark& mark) override;

    ChunkResult select_chunk(const core::TableSchema& table, const ChunkRequest& request) override;

    void reset();

private:
    void ensure_connected();
    void rollback_quietly() noexcept;
    void check_chunk_columns(const core::TableSchema& table, const QueryResult& rows);

    KeyValues params_;
    pg_conn* conn_ = nullptr;
};

}
