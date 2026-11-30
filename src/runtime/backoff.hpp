#pragma once

#include <chrono>
#include <random>
#include <string>
#include <string_view>

#include "config/config.hpp"

namespace recordflow::runtime {

class Backoff {
public:
    using Clock = std::chrono::steady_clock;

    Backoff(std::string what, std::chrono::milliseconds initial, std::chrono::milliseconds max);
    Backoff(std::string what, const config::RetrySection& retry);

    std::chrono::milliseconds failure(std::string_view reason, Clock::time_point now = Clock::now());

    void success(Clock::time_point now = Clock::now());

    int attempts() const { return attempts_; }

    static constexpr int kVerboseAttempts = 5;
    static constexpr std::chrono::minutes kQuietLogInterval{1};
    static constexpr double kJitter = 0.2;

private:
    std::string what_;
    std::chrono::milliseconds initial_;
    std::chrono::milliseconds max_;
    std::chrono::milliseconds next_;
    int attempts_ = 0;
    Clock::time_point first_failure_{};
    Clock::time_point last_log_{};
    std::mt19937_64 random_;
};

}
