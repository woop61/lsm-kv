#pragma once

// Minimal --name=value command line flags for the tools.

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>
#include <stdexcept>
#include <string>

class Flags {
public:
    Flags(int argc, char** argv) {
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            if (arg == "--help" || arg == "-h") {
                help_ = true;
                continue;
            }
            if (arg.rfind("--", 0) != 0) throw std::invalid_argument("unexpected argument: " + arg);
            arg = arg.substr(2);
            const auto eq = arg.find('=');
            if (eq == std::string::npos) {
                values_[arg] = "true";
            } else {
                values_[arg.substr(0, eq)] = arg.substr(eq + 1);
            }
        }
    }

    [[nodiscard]] bool help() const { return help_; }

    std::string Str(const std::string& name, const std::string& def) {
        used_.insert(name);
        auto it = values_.find(name);
        return it == values_.end() ? def : it->second;
    }
    int64_t Int(const std::string& name, int64_t def) {
        const std::string v = Str(name, std::to_string(def));
        char* end = nullptr;
        const long long n = std::strtoll(v.c_str(), &end, 10);
        if (end == v.c_str() || *end != '\0') throw std::invalid_argument("--" + name + " needs a number");
        return n;
    }
    bool Bool(const std::string& name, bool def) {
        const std::string v = Str(name, def ? "true" : "false");
        if (v == "true" || v == "1") return true;
        if (v == "false" || v == "0") return false;
        throw std::invalid_argument("--" + name + " needs true or false");
    }

    // Call after reading every flag: rejects misspelled ones.
    void CheckAllUsed() const {
        for (const auto& [name, value] : values_) {
            if (!used_.count(name)) throw std::invalid_argument("unknown flag --" + name);
        }
    }

private:
    std::map<std::string, std::string> values_;
    std::set<std::string> used_;
    bool help_ = false;
};
