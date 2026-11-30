#pragma once

#include <optional>
#include <string>

#include "core/table_schema.hpp"
#include "core/version.hpp"
#include "pg/query_connection.hpp"

namespace recordflow::pg {

core::TableSchema read_table_schema(QueryConnection& query, const std::string& qualified_table);

void check_publication(QueryConnection& query, const std::string& publication,
                       const core::TableSchema& table);

void check_watermark_privilege(QueryConnection& query);

struct SlotInfo {
    core::Lsn confirmed_flush_lsn = 0;
    std::optional<int> active_pid;
};

SlotInfo read_slot(QueryConnection& query, const std::string& slot);

std::string describe_slot_holder(QueryConnection& query, const std::string& slot);

}
