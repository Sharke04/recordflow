#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "config/config.hpp"

namespace recordflow::config {

enum class FieldKind { String, Integer, Enum };

struct Field {
    std::string_view section;
    std::string_view key;
    FieldKind kind;
    bool secret = false;
    bool file_allowed = true;

    std::function<void(Config&, const std::string& text, std::int64_t number, Source)> set;
    std::function<std::string(const Config&)> show;
    std::function<Source(const Config&)> source;

    std::string name() const;
    std::string env_name() const;
    std::string allowed_values() const;
    std::vector<std::string_view> choices;
};

const std::vector<Field>& fields();
const Field* find_field(std::string_view section, std::string_view key);
bool is_section(std::string_view section);

const char* source_name(Source source);

}
