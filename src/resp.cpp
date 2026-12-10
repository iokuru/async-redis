#include "resp.hpp"

#include <cctype>
#include <cstdio>
#include <limits>

namespace {

constexpr long long kMaxArgc = 1024 * 1024;
constexpr long long kMaxBulkLen = 512LL * 1024 * 1024;

bool parse_ll(std::string_view s, long long& out) {
    if (s.empty()) {
        return false;
    }
    size_t i = 0;
    bool neg = false;
    if (s[0] == '-') {
        neg = true;
        i = 1;
        if (s.size() == 1) {
            return false;
        }
    }
    long long v = 0;
    for (; i < s.size(); i++) {
        auto ch = static_cast<unsigned char>(s[i]);
        if (!std::isdigit(ch)) {
            return false;
        }
        int d = ch - '0';
        if (v > (std::numeric_limits<long long>::max() - d) / 10) {
            return false;
        }
        v = v * 10 + d;
    }
    out = neg ? -v : v;
    return true;
}

ParseStatus parse_inline(std::string_view buf, size_t& consumed, std::vector<std::string>& args) {
    size_t nl = buf.find('\n');
    if (nl == std::string_view::npos) {
        return ParseStatus::Incomplete;
    }
    consumed = nl + 1;
    std::string_view line = buf.substr(0, nl);
    if (!line.empty() && line.back() == '\r') {
        line.remove_suffix(1);
    }

    size_t i = 0;
    while (i < line.size()) {
        while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
            i++;
        }
        if (i >= line.size()) {
            break;
        }
        size_t start = i;
        while (i < line.size() && line[i] != ' ' && line[i] != '\t') {
            i++;
        }
        args.emplace_back(line.substr(start, i - start));
    }
    return ParseStatus::Ok;
}

}  // namespace

ParseStatus parse_resp(std::string_view buf, size_t& consumed, std::vector<std::string>& args) {
    args.clear();
    consumed = 0;

    if (buf.empty()) {
        return ParseStatus::Incomplete;
    }
    if (buf[0] != '*') {
        return parse_inline(buf, consumed, args);
    }

    size_t eol = buf.find("\r\n", 1);
    if (eol == std::string_view::npos) {
        return ParseStatus::Incomplete;
    }

    long long argc_ll = 0;
    if (!parse_ll(buf.substr(1, eol - 1), argc_ll) || argc_ll > kMaxArgc) {
        return ParseStatus::Error;
    }

    size_t pos = eol + 2;
    if (argc_ll <= 0) {
        consumed = pos;
        return ParseStatus::Ok;
    }

    size_t argc = static_cast<size_t>(argc_ll);
    args.reserve(argc);

    for (size_t i = 0; i < argc; i++) {
        if (pos >= buf.size()) {
            args.clear();
            return ParseStatus::Incomplete;
        }
        if (buf[pos] != '$') {
            args.clear();
            return ParseStatus::Error;
        }
        size_t beol = buf.find("\r\n", pos + 1);
        if (beol == std::string_view::npos) {
            args.clear();
            return ParseStatus::Incomplete;
        }
        long long blen_ll = 0;
        if (!parse_ll(buf.substr(pos + 1, beol - (pos + 1)), blen_ll) ||
            blen_ll < 0 || blen_ll > kMaxBulkLen) {
            args.clear();
            return ParseStatus::Error;
        }
        size_t blen = static_cast<size_t>(blen_ll);
        pos = beol + 2;
        if (pos + blen + 2 > buf.size()) {
            args.clear();
            return ParseStatus::Incomplete;
        }
        if (buf[pos + blen] != '\r' || buf[pos + blen + 1] != '\n') {
            args.clear();
            return ParseStatus::Error;
        }
        args.emplace_back(buf.substr(pos, blen));
        pos += blen + 2;
    }

    consumed = pos;
    return ParseStatus::Ok;
}

void append_simple(std::string& out, std::string_view s) {
    out.push_back('+');
    out.append(s);
    out.append("\r\n");
}

void append_error(std::string& out, std::string_view s) {
    out.push_back('-');
    out.append(s);
    out.append("\r\n");
}

void append_int(std::string& out, long long v) {
    char buf[64];
    int n = std::snprintf(buf, sizeof(buf), ":%lld\r\n", v);
    out.append(buf, static_cast<size_t>(n));
}

void append_bulk(std::string& out, std::string_view s) {
    char hdr[64];
    int n = std::snprintf(hdr, sizeof(hdr), "$%zu\r\n", s.size());
    out.append(hdr, static_cast<size_t>(n));
    out.append(s);
    out.append("\r\n");
}

void append_null(std::string& out) {
    out.append("$-1\r\n");
}

void append_array_hdr(std::string& out, size_t count) {
    char hdr[64];
    int n = std::snprintf(hdr, sizeof(hdr), "*%zu\r\n", count);
    out.append(hdr, static_cast<size_t>(n));
}
