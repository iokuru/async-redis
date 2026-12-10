#include "db.hpp"

#include <algorithm>

bool glob_match(std::string_view pat, std::string_view str) {
    while (!pat.empty()) {
        switch (pat[0]) {
        case '*':
            while (pat.size() > 1 && pat[1] == '*') {
                pat.remove_prefix(1);
            }
            if (pat.size() == 1) {
                return true;
            }
            while (!str.empty()) {
                if (glob_match(pat.substr(1), str)) {
                    return true;
                }
                str.remove_prefix(1);
            }
            return glob_match(pat.substr(1), str);
        case '?':
            if (str.empty()) {
                return false;
            }
            str.remove_prefix(1);
            break;
        case '[': {
            if (str.empty()) {
                return false;
            }
            pat.remove_prefix(1);
            bool neg = false;
            if (!pat.empty() && pat[0] == '^') {
                neg = true;
                pat.remove_prefix(1);
            }
            bool match = false;
            while (!pat.empty()) {
                if (pat[0] == '\\' && pat.size() >= 2) {
                    pat.remove_prefix(1);
                    if (pat[0] == str[0]) {
                        match = true;
                    }
                } else if (pat[0] == ']') {
                    break;
                } else if (pat.size() >= 3 && pat[1] == '-') {
                    auto start = static_cast<unsigned char>(pat[0]);
                    auto end = static_cast<unsigned char>(pat[2]);
                    auto c = static_cast<unsigned char>(str[0]);
                    if (start > end) {
                        std::swap(start, end);
                    }
                    if (c >= start && c <= end) {
                        match = true;
                    }
                    pat.remove_prefix(2);
                } else if (pat[0] == str[0]) {
                    match = true;
                }
                pat.remove_prefix(1);
            }
            if (pat.empty()) {
                return false;
            }
            if (neg) {
                match = !match;
            }
            if (!match) {
                return false;
            }
            str.remove_prefix(1);
            break;
        }
        case '\\':
            if (pat.size() >= 2) {
                pat.remove_prefix(1);
            }
            if (str.empty() || pat[0] != str[0]) {
                return false;
            }
            str.remove_prefix(1);
            break;
        default:
            if (str.empty() || pat[0] != str[0]) {
                return false;
            }
            str.remove_prefix(1);
            break;
        }
        pat.remove_prefix(1);
    }
    return str.empty();
}

bool Database::get(const std::string& key, std::string& out) const {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = store_.find(key);
    if (it == store_.end()) {
        return false;
    }
    out = it->second;
    return true;
}

void Database::set(std::string key, std::string val) {
    std::lock_guard<std::mutex> lock(mu_);
    store_.insert_or_assign(std::move(key), std::move(val));
}

bool Database::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mu_);
    return store_.erase(key) > 0;
}

std::vector<std::string> Database::keys(std::string_view pattern) const {
    std::vector<std::string> snapshot;
    {
        std::lock_guard<std::mutex> lock(mu_);
        snapshot.reserve(store_.size());
        for (const auto& [k, v] : store_) {
            (void)v;
            snapshot.push_back(k);
        }
    }

    std::vector<std::string> matched;
    for (auto& k : snapshot) {
        if (glob_match(pattern, k)) {
            matched.push_back(std::move(k));
        }
    }
    return matched;
}
