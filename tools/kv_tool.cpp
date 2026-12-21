// kv_tool: inspect and administer a database from the command line.
//
//   kv_tool get DIR KEY                  print one value
//   kv_tool put DIR KEY VALUE            write one value (sync)
//   kv_tool delete DIR KEY               delete one key (sync)
//   kv_tool scan DIR [--from=K] [--to=K] [--limit=N] [--reverse]
//   kv_tool stats DIR                    GetProperty("kv.stats") and the tables
//   kv_tool approximate_size DIR [--from=K] [--to=K]
//   kv_tool verify DIR                   check every block of every table
//   kv_tool compact DIR [--from=K] [--to=K]
//   kv_tool manifest_dump DIR            the live manifest: tables per level, numbers
//   kv_tool sst_dump FILE [--limit=N] [--verify]   a table's properties and entries
//   kv_tool wal_dump FILE [--limit=N]    the entries a WAL holds
//   kv_tool repair DIR                   rebuild a lost or damaged manifest (DB::Repair)
//   kv_tool destroy DIR                  delete the database (DB::Destroy)
//   kv_tool list_column_families DIR
//   kv_tool create_column_family DIR NAME
//   kv_tool drop_column_family DIR NAME
//
// get, put, delete, scan, stats, approximate_size and compact work on the
// default column family, or on the one named by --cf=NAME. get, scan,
// stats, verify and approximate_size open the database read-only, so they
// work while another process has it open.
//
// Keys and values are printed as text, with bytes outside printable ASCII
// escaped as \xNN (--hex prints everything as hex). Commands that change the
// database take its lock, so they fail while another process has it open;
// the others only read files and work any time.

#include "engine/db.hpp"
#include "engine/manifest.hpp"
#include "engine/wal_recovery.hpp"
#include "table/table.hpp"
#include "flags.hpp"

#include <cstdio>
#include <iostream>
#include <map>
#include <string>
#include <vector>

namespace {

bool g_hex = false;

std::string Printable(std::string_view s, size_t max = 200) {
    static const char* kHex = "0123456789abcdef";
    std::string out;
    for (size_t i = 0; i < s.size(); ++i) {
        if (out.size() >= max) {
            out += "...(" + std::to_string(s.size()) + " bytes)";
            break;
        }
        const auto c = static_cast<unsigned char>(s[i]);
        if (g_hex) {
            out += kHex[c >> 4];
            out += kHex[c & 15];
        } else if (c >= 0x20 && c < 0x7f && c != '\\') {
            out += static_cast<char>(c);
        } else {
            out += "\\x";
            out += kHex[c >> 4];
            out += kHex[c & 15];
        }
    }
    return out;
}

const char* TypeName(ValueType type) {
    switch (type) {
        case ValueType::kTypeValue:
            return "PUT";
        case ValueType::kTypeDeletion:
            return "DEL";
        case ValueType::kTypeMerge:
            return "MERGE";
        case ValueType::kTypeRangeDeletion:
            return "RANGE_DEL";
        case ValueType::kTypeBlobIndex:
            return "BLOB_INDEX";
    }
    return "?";
}

void Usage() {
    std::fputs(
            "usage: kv_tool COMMAND ARGS [--flags]\n"
            "  get DIR KEY | put DIR KEY VALUE | delete DIR KEY\n"
            "  scan DIR [--from=K] [--to=K] [--limit=N] [--reverse]\n"
            "  stats DIR | verify DIR | compact DIR [--from=K] [--to=K]\n"
            "  approximate_size DIR [--from=K] [--to=K]\n"
            "  manifest_dump DIR | sst_dump FILE [--limit=N] [--verify] | wal_dump FILE [--limit=N]\n"
            "  repair DIR | destroy DIR\n"
            "  list_column_families DIR | create_column_family DIR NAME | drop_column_family DIR NAME\n"
            "  common: --hex (print keys and values in hex), --cf=NAME (column family)\n",
            stderr);
}

std::optional<std::string> OptStr(Flags& flags, const std::string& name) {
    const std::string v = flags.Str(name, "\x01");
    if (v == "\x01") return std::nullopt;
    return v;
}

Options ToolOptions() {
    Options o;
    o.create_if_missing = false;
    o.use_background_thread = false;  // a one-shot tool: do the work inline
    return o;
}

int Run(const std::vector<std::string>& args, Flags& flags) {
    g_hex = flags.Bool("hex", false);
    const std::string& cmd = args[0];
    auto need = [&](size_t n) {
        if (args.size() != n + 1) throw std::invalid_argument(cmd + " takes " + std::to_string(n) + " argument(s)");
    };

    if (cmd == "get" || cmd == "put" || cmd == "delete" || cmd == "scan" || cmd == "stats" || cmd == "verify" ||
        cmd == "compact" || cmd == "approximate_size") {
        const auto from = (cmd == "scan" || cmd == "compact" || cmd == "approximate_size") ? OptStr(flags, "from")
                                                                                          : std::nullopt;
        const auto to = (cmd == "scan" || cmd == "compact" || cmd == "approximate_size") ? OptStr(flags, "to")
                                                                                        : std::nullopt;
        const int64_t limit = cmd == "scan" ? flags.Int("limit", -1) : -1;
        const bool reverse = cmd == "scan" && flags.Bool("reverse", false);
        const std::string cf_name = flags.Str("cf", std::string(kDefaultColumnFamilyName));
        flags.CheckAllUsed();
        need(cmd == "put" ? 3 : (cmd == "get" || cmd == "delete") ? 2 : 1);
        // Reads open the database read-only (no lock, nothing written), so
        // they work while another process has it open.
        const bool writes = cmd == "put" || cmd == "delete" || cmd == "compact";
        auto db = writes ? DB::Open(ToolOptions(), args[1]) : DB::OpenForReadOnly(ToolOptions(), args[1]);
        ColumnFamilyHandle* cf = db->GetColumnFamily(cf_name);
        if (cf == nullptr) throw std::invalid_argument("no column family '" + cf_name + "'");
        if (cmd == "get") {
            const auto v = db->Get({}, cf, args[2]);
            if (!v) {
                std::fprintf(stderr, "not found\n");
                return 1;
            }
            std::printf("%s\n", Printable(*v, SIZE_MAX).c_str());
        } else if (cmd == "put") {
            db->Put(WriteOptions{.sync = true}, cf, args[2], args[3]);
        } else if (cmd == "delete") {
            db->Delete(WriteOptions{.sync = true}, cf, args[2]);
        } else if (cmd == "scan") {
            ReadOptions ro;
            ro.lower_bound = from;
            ro.upper_bound = to;
            ro.fill_cache = false;
            auto it = db->NewIterator(ro, cf);
            int64_t n = 0;
            for (reverse ? it->SeekToLast() : it->SeekToFirst(); it->Valid() && (limit < 0 || n < limit);
                 reverse ? it->Prev() : it->Next(), ++n) {
                std::printf("%s => %s\n", Printable(it->key()).c_str(), Printable(it->value()).c_str());
            }
            std::fprintf(stderr, "%lld keys\n", static_cast<long long>(n));
        } else if (cmd == "stats") {
            std::printf("%s\n%s", db->GetProperty(cf, "kv.stats")->c_str(),
                        db->GetProperty(cf, "kv.sstables")->c_str());
        } else if (cmd == "verify") {
            db->VerifyChecksums();
            std::printf("OK: %zu tables verified\n", db->NumTableFiles());
        } else if (cmd == "compact") {
            db->CompactRange(cf, from, to);
            std::printf("%s", db->GetProperty(cf, "kv.levels")->c_str());
        } else {
            const auto sizes = db->GetApproximateSizes(cf, {{from, to}});
            std::printf("%llu\n", static_cast<unsigned long long>(sizes[0]));
        }
        return 0;
    }
    if (cmd == "manifest_dump") {
        flags.CheckAllUsed();
        need(1);
        const std::filesystem::path dir = args[1];
        const auto current = manifest::ReadCurrentFile(dir);
        if (!current) throw std::runtime_error("no CURRENT file in " + dir.string());
        const manifest::ReadResult r = manifest::ReadManifest(dir / *current);
        std::printf("manifest %s: %zu edits%s\n", current->c_str(), r.edits, r.torn_tail ? " (torn tail ignored)" : "");
        std::printf("log_number %llu  next_file_number %llu  last_sequence %llu\n",
                    static_cast<unsigned long long>(r.state.log_number),
                    static_cast<unsigned long long>(r.state.next_file_number),
                    static_cast<unsigned long long>(r.state.last_sequence));
        std::map<uint32_t, std::string> names{{kDefaultColumnFamilyId, std::string(kDefaultColumnFamilyName)}};
        for (const auto& [id, cf] : r.state.column_families) names[id] = cf.name;
        for (const auto& [id, name] : names) {
            std::printf("column family #%u '%s': log number %llu\n", id, name.c_str(),
                        static_cast<unsigned long long>(r.state.LogNumberOf(id)));
        }
        for (const auto& [id, name] : names) {
        for (int level = 0; level < VersionEdit::kNumLevels; ++level) {
            for (const auto& [number, f] : r.state.files) {
                if (f.level != level || f.column_family != id) continue;
                if (names.size() > 1) std::printf("[%s] ", name.c_str());
                std::printf("L%d #%06llu %10llu bytes %8llu entries  max_seq %llu  ['%s' .. '%s']%s\n", level,
                            static_cast<unsigned long long>(number), static_cast<unsigned long long>(f.file_size),
                            static_cast<unsigned long long>(f.num_entries),
                            static_cast<unsigned long long>(f.max_sequence),
                            Printable(f.smallest.user_key(), 40).c_str(), Printable(f.largest.user_key(), 40).c_str(),
                            f.num_range_deletions ? " +range deletes" : "");
            }
        }
        }
        return 0;
    }
    if (cmd == "sst_dump") {
        const int64_t limit = flags.Int("limit", -1);
        const bool verify = flags.Bool("verify", false);
        flags.CheckAllUsed();
        need(1);
        auto table = sstable::Table::Open(args[1]);
        std::printf("file %s: %llu bytes\n", args[1].c_str(), static_cast<unsigned long long>(table->FileSize()));
        for (const auto& [name, value] : table->Properties()) {
            std::printf("  property %s = %s\n", name.c_str(), Printable(value, 80).c_str());
        }
        if (verify) {
            std::printf("  verified: %llu entries\n", static_cast<unsigned long long>(table->VerifyChecksums()));
        }
        if (const auto& t = table->RangeTombstones()) {
            for (const auto& f : t->fragments()) {
                for (SequenceNumber seq : f.seqs) {
                    std::printf("RANGE_DEL [%s, %s) @%llu\n", Printable(f.begin).c_str(), Printable(f.end).c_str(),
                                static_cast<unsigned long long>(seq));
                }
            }
        }
        sstable::Table::Iterator it(table.get(), false);
        int64_t n = 0;
        for (it.SeekToFirst(); it.Valid() && (limit < 0 || n < limit); it.Next(), ++n) {
            const auto k = sstable::ParseInternalKey(it.key());
            std::printf("%s @%llu %s => %s\n", Printable(k.user_key).c_str(),
                        static_cast<unsigned long long>(k.sequence), TypeName(k.type),
                        Printable(it.value()).c_str());
        }
        return 0;
    }
    if (cmd == "wal_dump") {
        const int64_t limit = flags.Int("limit", -1);
        flags.CheckAllUsed();
        need(1);
        // Entries in WAL order, each with its column family (a WAL is shared).
        WalRecoveryOptions ro;
        ro.mode = WalRecoveryMode::kPointInTime;
        ro.truncate_invalid_tail = false;  // read only
        int64_t n = 0;
        const WalRecoveryResult r = RecoverWal(
                args[1],
                [&](const WalRecord& rec) {
                    if (limit >= 0 && n >= limit) return;
                    ++n;
                    std::printf("%s @%llu %s => %s", Printable(rec.key).c_str(),
                                static_cast<unsigned long long>(rec.sequence), TypeName(rec.type),
                                Printable(rec.value).c_str());
                    if (rec.column_family != kDefaultColumnFamilyId) std::printf("  (column family #%u)", rec.column_family);
                    std::printf("\n");
                },
                ro);
        std::printf("%llu records, max sequence %llu%s\n", static_cast<unsigned long long>(r.records_applied),
                    static_cast<unsigned long long>(r.max_sequence),
                    r.stop_status == WalReadStatus::kEof ? "" : (", stopped early: " + r.error).c_str());
        return 0;
    }
    if (cmd == "list_column_families") {
        flags.CheckAllUsed();
        need(1);
        for (const std::string& name : DB::ListColumnFamilies(args[1])) std::printf("%s\n", name.c_str());
        return 0;
    }
    if (cmd == "create_column_family" || cmd == "drop_column_family") {
        flags.CheckAllUsed();
        need(2);
        auto db = DB::Open(ToolOptions(), args[1]);
        if (cmd == "create_column_family") {
            ColumnFamilyHandle* h = db->CreateColumnFamily(args[2], {});
            std::printf("created column family '%s' (#%u)\n", h->name().c_str(), h->id());
        } else {
            ColumnFamilyHandle* h = db->GetColumnFamily(args[2]);
            if (h == nullptr) throw std::invalid_argument("no column family '" + args[2] + "'");
            db->DropColumnFamily(h);
            std::printf("dropped column family '%s'\n", args[2].c_str());
        }
        return 0;
    }
    if (cmd == "repair") {
        flags.CheckAllUsed();
        need(1);
        const RepairInfo r = DB::Repair(args[1]);
        std::printf("kept %zu tables, replayed %zu WALs (%llu records), wrote %zu tables with %llu entries, "
                    "last sequence %llu\n",
                    r.tables_read, r.logs_replayed, static_cast<unsigned long long>(r.log_records), r.tables_written,
                    static_cast<unsigned long long>(r.entries), static_cast<unsigned long long>(r.last_sequence));
        for (const auto& p : r.lost) std::printf("damaged, moved to %s\n", p.string().c_str());
        return 0;
    }
    if (cmd == "destroy") {
        flags.CheckAllUsed();
        need(1);
        DB::Destroy(args[1]);
        return 0;
    }
    Usage();
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    std::vector<std::string> args;
    std::vector<char*> flag_argv{argv[0]};
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a.rfind("--", 0) == 0 || a == "-h") {
            flag_argv.push_back(argv[i]);
        } else {
            args.push_back(a);
        }
    }
    try {
        Flags flags(static_cast<int>(flag_argv.size()), flag_argv.data());
        if (flags.help() || args.empty()) {
            Usage();
            return args.empty() && !flags.help() ? 2 : 0;
        }
        return Run(args, flags);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
}
