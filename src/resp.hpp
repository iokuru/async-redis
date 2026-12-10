#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

enum class ParseStatus {
    Ok,
    Incomplete,
    Error
};

ParseStatus parse_resp(std::string_view buf, size_t& consumed, std::vector<std::string>& args);

void append_simple(std::string& out, std::string_view s);
void append_error(std::string& out, std::string_view s);
void append_int(std::string& out, long long v);
void append_bulk(std::string& out, std::string_view s);
void append_null(std::string& out);
void append_array_hdr(std::string& out, size_t count);
