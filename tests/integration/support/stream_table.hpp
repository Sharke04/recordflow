#pragma once

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "state/state.hpp"
#include "support/process.hpp"
#include "support/support.hpp"

namespace recordflow::it {

class StreamTable {
public:
    explicit StreamTable(const std::string& prefix = "it_orders");
    ~StreamTable();
    StreamTable(const StreamTable&) = delete;
    StreamTable& operator=(const StreamTable&) = delete;

    const std::string& name() const { return name_; }
    std::string qualified() const { return "public." + name_; }
    std::string target() const { return "recordflow.public__" + name_; }
    const std::string& slot() const { return slot_; }
    const std::filesystem::path& data_dir() const { return data_dir_; }

    PgAdmin& pg() { return pg_; }

    std::map<std::string, std::string> env() const;

    std::unique_ptr<RecordflowProcess> start(const std::map<std::string, std::string>& extra = {});
    std::unique_ptr<RecordflowProcess> start_streaming(const std::map<std::string, std::string>& extra = {});

    std::string slot_confirmed_lsn();
    std::string state_last_flushed_lsn() const;
    std::optional<state::State> state() const;

    std::vector<std::string> source_rows();
    std::vector<std::string> target_rows();

private:
    std::string name_;
    std::string publication_;
    std::string slot_;
    std::filesystem::path root_;
    std::filesystem::path data_dir_;
    int starts_ = 0;
    PgAdmin pg_;
};

::testing::AssertionResult target_equals_source(StreamTable& table,
                                                std::chrono::milliseconds timeout = std::chrono::seconds(20));

}
