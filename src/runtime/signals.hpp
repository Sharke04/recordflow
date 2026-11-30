#pragma once

#include <chrono>

namespace recordflow::runtime {

void install_signal_handlers();

bool shutdown_requested();

void arm_shutdown_deadline(std::chrono::seconds timeout);

bool sleep_unless_shutdown(std::chrono::milliseconds duration);

}
