#pragma once

#include <charconv>
#include <compare>
#include <cstdint>
#include <format>
#include <optional>
#include <string>
#include <string_view>

namespace recordflow::core {

using Lsn = std::uint64_t;

using Xid = std::uint32_t;

inline std::string format_lsn(Lsn lsn) {
    return std::format("{:X}/{:X}", static_cast<std::uint32_t>(lsn >> 32),
                       static_cast<std::uint32_t>(lsn));
}

inline std::optional<Lsn> parse_lsn(std::string_view text) {
    const auto slash = text.find('/');
    if (slash == std::string_view::npos || slash == 0 || slash + 1 == text.size()) return std::nullopt;
    std::uint32_t high = 0;
    std::uint32_t low = 0;
    const auto parse = [](std::string_view part, std::uint32_t& out) {
        const auto [ptr, ec] = std::from_chars(part.data(), part.data() + part.size(), out, 16);
        return ec == std::errc() && ptr == part.data() + part.size();
    };
    if (!parse(text.substr(0, slash), high) || !parse(text.substr(slash + 1), low)) return std::nullopt;
    return (static_cast<Lsn>(high) << 32) | low;
}

struct Version {
    Lsn commit_lsn = 0;
    std::uint64_t seq = 0;

    auto operator<=>(const Version&) const = default;

    std::string str() const { return std::format("{}:{}", format_lsn(commit_lsn), seq); }
};

}
