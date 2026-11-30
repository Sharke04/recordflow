#pragma once

#include <clickhouse/block.h>
#include <clickhouse/client.h>

#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "config/config.hpp"

namespace recordflow::sink::clickhouse {

class ServerError : public std::runtime_error {
public:
    ServerError(int code, const std::string& what) : std::runtime_error(what), code_(code) {}
    int code() const { return code_; }

private:
    int code_;
};

bool is_transient_code(int code);

::clickhouse::ClientOptions client_options(const config::ClickHouseSection& section);

class Client {
public:
    explicit Client(::clickhouse::ClientOptions options);

    void Execute(const std::string& sql);
    void Select(const std::string& sql, const std::function<void(const ::clickhouse::Block&)>& on_block);
    void Insert(const std::string& table, const ::clickhouse::Block& block);

    void ResetConnection();

private:
    template <typename Call>
    void call(std::string_view what, Call&& body);

    ::clickhouse::ClientOptions options_;
    std::unique_ptr<::clickhouse::Client> client_;
};

}
