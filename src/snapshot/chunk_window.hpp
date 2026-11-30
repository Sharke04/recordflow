#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/change_event.hpp"

namespace recordflow::snapshot {

std::string serialize_key(const std::vector<std::string>& values);

class ChunkWindow {
public:
    void load(std::vector<std::string> key_columns, std::vector<core::Row> rows);

    void on_change(const core::ChangeEvent& event);
    void on_truncate();

    std::vector<core::Row> survivors() const;
    std::size_t surviving() const { return alive_; }

    std::size_t raw_size() const { return rows_.size(); }
    const std::optional<std::vector<std::string>>& last_raw_key() const { return last_raw_key_; }

    void clear();

private:
    struct Entry {
        core::Row row;
        bool alive = true;
    };

    std::optional<std::vector<std::string>> key_of(const core::Row& row) const;
    void remove(const std::optional<core::Row>& row);

    std::vector<std::string> key_columns_;
    std::vector<Entry> rows_;
    std::unordered_map<std::string, std::size_t> index_;
    std::size_t alive_ = 0;
    std::optional<std::vector<std::string>> last_raw_key_;
};

}
