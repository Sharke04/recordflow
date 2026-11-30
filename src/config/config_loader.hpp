#pragma once

#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include "config/config.hpp"

namespace recordflow::config {

void apply_toml(Config& config, std::string_view text, const std::string& origin);

void apply_toml_file(Config& config, const std::string& path);

using EnvLookup = std::function<std::optional<std::string>(const std::string& name)>;

EnvLookup process_environment();

void apply_env(Config& config, const EnvLookup& env);

struct LoadOptions {
    std::optional<std::string> config_path;
    std::string default_path = "recordflow.toml";
    EnvLookup env = process_environment();
};

Config load(const LoadOptions& options);

}
