#pragma once

#include <clickhouse/columns/column.h>
#include <clickhouse/columns/numeric.h>

#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "core/change_event.hpp"
#include "sink/clickhouse/type_mapping.hpp"

namespace recordflow::sink::clickhouse {

class ConversionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

enum class AppendOutcome { Ok, UnchangedToast };

class ColumnBuilder {
public:
    ColumnBuilder(std::string name, ChType type);

    const std::string& name() const { return name_; }
    const ChType& type() const { return type_; }
    std::size_t size() const { return size_; }

    AppendOutcome append(const core::Value& value);

    void append_default();

    ::clickhouse::ColumnRef take();

private:
    void append_text(std::string_view text);
    void append_nested_default();
    void append_null();

    std::string name_;
    ChType type_;
    ::clickhouse::ColumnRef nested_;
    std::shared_ptr<::clickhouse::ColumnUInt8> nulls_;
    std::size_t size_ = 0;
};

}
