#pragma once

#include <filesystem>
#include <optional>

#include "state/state.hpp"

namespace recordflow::state {

class StateStore {
public:
    static constexpr const char* kFileName = "recordflow.state.json";

    explicit StateStore(std::filesystem::path data_dir);

    void prepare_directory() const;

    std::optional<State> load() const;

    void save(const State& state) const;

    const std::filesystem::path& directory() const { return dir_; }
    const std::filesystem::path& file() const { return file_; }

private:
    std::filesystem::path dir_;
    std::filesystem::path file_;
};

}
