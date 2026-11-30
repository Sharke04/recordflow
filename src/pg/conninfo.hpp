#pragma once

#include <string>
#include <utility>
#include <vector>

namespace recordflow::pg {

using KeyValues = std::vector<std::pair<std::string, std::string>>;

enum class ConnectionKind { Replication, Query };

inline const std::vector<std::pair<std::string, std::string>>& required_gucs() {
    static const std::vector<std::pair<std::string, std::string>> gucs{
        {"TimeZone", "UTC"},
        {"DateStyle", "ISO"},
        {"extra_float_digits", "1"},
        {"bytea_output", "hex"},
    };
    return gucs;
}

KeyValues build_connection_params(const std::string& conninfo, ConnectionKind kind);

}
