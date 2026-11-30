#pragma once

#include <optional>
#include <string>
#include <vector>

#include "config/config.hpp"
#include "core/version.hpp"
#include "state/state.hpp"

namespace recordflow::app {

struct StartupFacts {
    std::optional<state::State> stored;
    std::string slot;
    std::string source_table;
    std::string target_table;
    std::string system_id;
    std::string target_uuid;
    core::Lsn confirmed_flush_lsn = 0;
    config::SnapshotOnStart snapshot_on_start = config::SnapshotOnStart::Always;
};

enum class StartupAction {
    Resume,
    ResetSnapshot,
    NewSnapshot,
    Refuse,
};

struct StartupDecision {
    StartupAction action = StartupAction::Refuse;
    std::optional<state::State> state;
    std::vector<std::string> messages;
};

StartupDecision decide_startup(const StartupFacts& facts);

state::SnapshotProgress fresh_snapshot();

}
