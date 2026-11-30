#pragma once

#include <clickhouse/block.h>
#include <clickhouse/columns/date.h>
#include <clickhouse/columns/enum.h>
#include <clickhouse/columns/numeric.h>

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "core/change_event.hpp"
#include "core/table_schema.hpp"
#include "sink/clickhouse/value_converter.hpp"

namespace recordflow::sink::clickhouse {

class TableSink {
public:
    explicit TableSink(const core::TableSchema& source);

    void add(const core::ChangeEvent& event);

    std::size_t rows() const { return rows_; }

    ::clickhouse::Block take();

    void discard();

private:
    void add_upsert(const core::ChangeEvent& event);
    void add_delete(const core::ChangeEvent& event, const std::vector<std::string>& key);
    void add_meta(const core::ChangeEvent& event, core::Op op, bool deleted);
    void reset_meta();
    static const core::Value* find(const core::Row& row, const std::string& name, std::size_t hint);

    std::string table_;
    std::vector<ColumnBuilder> columns_;
    std::shared_ptr<::clickhouse::ColumnUInt128> versions_;
    std::shared_ptr<::clickhouse::ColumnUInt8> deleted_;
    std::shared_ptr<::clickhouse::ColumnEnum8> ops_;
    std::shared_ptr<::clickhouse::ColumnEnum8> sources_;
    std::shared_ptr<::clickhouse::ColumnDateTime64> commit_ts_;
    std::size_t rows_ = 0;
    std::size_t unchanged_toast_ = 0;
};

}
