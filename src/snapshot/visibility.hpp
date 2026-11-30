#pragma once

#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

#include "core/version.hpp"

namespace recordflow::snapshot {

using FullXid = std::uint64_t;

struct PgSnapshot {
    FullXid xmin = 0;
    FullXid xmax = 0;
    std::vector<FullXid> xip;

    core::Xid xmin32() const { return static_cast<core::Xid>(xmin); }
};

std::optional<PgSnapshot> parse_snapshot(std::string_view text);

FullXid widen_xid(core::Xid xid, FullXid reference);

bool is_visible(const PgSnapshot& snapshot, core::Xid xid);

}
