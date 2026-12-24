#pragma once
// Strict command-line numbers: the whole text must be a number the target holds.
#include <charconv>
#include <cstring>
#include <system_error>

namespace fabric_tools {

template <typename T>
bool parse_number(const char* text, T& out) {
    const char* end = text + std::strlen(text);
    const auto [stop, error] = std::from_chars(text, end, out);
    return text != end && error == std::errc() && stop == end;
}

}  // namespace fabric_tools
