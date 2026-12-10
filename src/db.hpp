#pragma once

#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

class Database {
public:
    bool get(const std::string& key, std::string& out) const;
    void set(std::string key, std::string val);
    bool del(const std::string& key);
    std::vector<std::string> keys(std::string_view pattern) const;

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, std::string> store_;
};

bool glob_match(std::string_view pat, std::string_view str);
