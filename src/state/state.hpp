#pragma once

#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "core/version.hpp"

namespace recordflow::state {

inline constexpr int kFormatVersion = 1;

enum class SnapshotStatus { Pending, Running, Done };

std::string_view to_string(SnapshotStatus status);

struct SourceIdentity {
    std::string system_id;
    std::string slot;
    std::string table;
};

struct TargetIdentity {
    std::string table;
    std::string table_uuid;
};

struct SnapshotProgress {
    SnapshotStatus status = SnapshotStatus::Pending;
    std::optional<core::Lsn> start_lsn;
    std::optional<std::vector<std::string>> max_pk;
    std::vector<std::string> last_pk;
    std::optional<core::Lsn> version_lsn;

    bool operator==(const SnapshotProgress&) const = default;
};

struct State {
    int format_version = kFormatVersion;
    SourceIdentity source;
    TargetIdentity target;
    core::Lsn last_flushed_lsn = 0;
    SnapshotProgress snapshot;
};

class StateFormatError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

std::string to_json(const State& state);

State from_json(std::string_view text);

}
