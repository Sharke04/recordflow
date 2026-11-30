#pragma once

#include <chrono>
#include <cstddef>

#include "config/config.hpp"
#include "sink/tx_buffer.hpp"

namespace recordflow::sink {

struct FlushLimits {
    std::size_t max_rows = 50000;
    std::size_t max_bytes = 32u << 20;
    std::chrono::milliseconds max_delay{1000};

    static FlushLimits from(const config::BatchSection& batch);
};

enum class FlushDecision {
    None,
    Complete,
    Oversized,
};

class FlushPolicy {
public:
    static constexpr std::size_t kHardLimitFactor = 4;

    explicit FlushPolicy(FlushLimits limits) : limits_(limits) {}

    FlushDecision decide(const BufferStats& stats, bool in_transaction,
                         std::chrono::steady_clock::time_point now) const;

    const FlushLimits& limits() const { return limits_; }

private:
    FlushLimits limits_;
};

}
