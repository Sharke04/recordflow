#pragma once

#include <string>
#include <string_view>

#include "config/config.hpp"

namespace recordflow::config {

std::string describe(const Config& config);

std::string mask_conninfo(std::string_view conninfo);

}
