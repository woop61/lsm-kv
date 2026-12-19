// Real crash test: a writer process (db_stress --mode=crash_writer) is
// killed with SIGKILL at random moments, often in the middle of a WAL
// append, a flush, a compaction or a manifest switch running in its
// background thread. After each kill the database must open cleanly and
// contain exactly the acknowledged writes, plus possibly the one write that
// was in flight. A process crash keeps everything already written to the
// OS, so this holds even without WriteOptions::sync.

// POSIX only: spawns and SIGKILLs a writer process.
#ifndef _WIN32

#include <gtest/gtest.h>
#include "crash_ops.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <chrono>
#include <cstring>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

namespace {

constexpr uint64_t kSeed = 42;
constexpr uint64_t kNumKeys = 2000;

// Runs the writer from op `start` until `kill_after` has passed, then
// SIGKILLs it. Returns the last acknowledged op, or nullopt if none.
std::optional<uint64_t> RunAndKill(const std::filesystem::path& dir, uint64_t start, bool sync,
                                   std::chrono::milliseconds kill_after) {
    int fds[2];
    if (::pipe(fds) != 0) throw std::system_error(errno, std::generic_category(), "pipe");
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_adddup2(&actions, fds[1], STDOUT_FILENO);
    posix_spawn_file_actions_addclose(&actions, fds[0]);
    posix_spawn_file_actions_addclose(&actions, fds[1]);

    std::vector<std::string> args = {KVSTORE_DB_STRESS_PATH,
                                     "--mode=crash_writer",
                                     "--db=" + dir.string(),
                                     "--seed=" + std::to_string(kSeed),
                                     "--crash_keys=" + std::to_string(kNumKeys),
                                     "--start=" + std::to_string(start),
                                     std::string("--sync=") + (sync ? "true" : "false")};
    std::vector<char*> argv;
    for (auto& a : args) argv.push_back(a.data());
    argv.push_back(nullptr);
    pid_t pid = 0;
    const int rc = posix_spawn(&pid, argv[0], &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    ::close(fds[1]);
    if (rc != 0) {
        ::close(fds[0]);
        throw std::system_error(rc, std::generic_category(), "posix_spawn");
    }

    std::string pending;
    std::optional<uint64_t> last;
    auto consume = [&](const char* data, size_t n) {
        pending.append(data, n);
        size_t pos = 0;
        size_t nl = 0;
        while ((nl = pending.find('\n', pos)) != std::string::npos) {
            last = std::stoull(pending.substr(pos, nl - pos));
            pos = nl + 1;
        }
        pending.erase(0, pos);  // a partial line was not fully acknowledged
    };

    const auto deadline = std::chrono::steady_clock::now() + kill_after;
    char buf[4096];
    while (true) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline -
                                                                                std::chrono::steady_clock::now());
        if (left.count() <= 0) break;
        pollfd p{fds[0], POLLIN, 0};
        if (::poll(&p, 1, static_cast<int>(left.count())) > 0) {
            const ssize_t n = ::read(fds[0], buf, sizeof(buf));
            if (n <= 0) break;  // writer died on its own: reported below
            consume(buf, static_cast<size_t>(n));
        }
    }
    ::kill(pid, SIGKILL);
    int status = 0;
    ::waitpid(pid, &status, 0);
    // Drain what the writer printed before it died.
    ssize_t n = 0;
    while ((n = ::read(fds[0], buf, sizeof(buf))) > 0) consume(buf, static_cast<size_t>(n));
    ::close(fds[0]);
    if (!(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL)) {
        ADD_FAILURE() << "writer exited on its own (status " << status << ") before the kill";
    }
    return last;
}

}  // namespace

TEST(CrashTest, SigkillAtRandomPointsLosesNoAcknowledgedWrite) {
    ScopedTempDir tmp;
    const auto dir = tmp.path() / "db";
    std::mt19937 rng(7);
    // model[key] = value after applying ops [0, next).
    std::map<std::string, std::optional<std::string>> model;
    uint64_t next = 0;
    uint64_t total_acked = 0;
    for (int round = 0; round < 12; ++round) {
        // Some kills land during Open()/recovery, most during writes.
        const auto kill_after = std::chrono::milliseconds(round % 4 == 0 ? 5 + rng() % 40 : 100 + rng() % 400);
        const bool sync = round % 3 == 0;
        const auto acked = RunAndKill(dir, next, sync, kill_after);
        if (acked) {
            for (uint64_t i = next; i <= *acked; ++i) {
                const auto op = crash_ops::OpAt(kSeed, i, kNumKeys);
                model[op.key] = op.value;
            }
            total_acked += *acked + 1 - next;
            next = *acked + 1;
        }
        // Op `next` may or may not have been applied before the kill.
        const auto in_flight = crash_ops::OpAt(kSeed, next, kNumKeys);

        Options o;
        o.use_background_thread = false;
        std::unique_ptr<DB> db;
        ASSERT_NO_THROW(db = DB::Open(o, dir)) << "round " << round;
        for (const auto& [key, value] : model) {
            const auto got = db->Get({}, key);
            if (key == in_flight.key) {
                EXPECT_TRUE(got == value || got == in_flight.value) << "round " << round << " key " << key;
            } else {
                ASSERT_EQ(got, value) << "round " << round << " key " << key << " (next op " << next << ")";
            }
        }
        // Nothing beyond the in-flight op: every key the model lacks is absent.
        auto it = db->NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
            const std::string key(it->key());
            const auto m = model.find(key);
            const bool known = (m != model.end() && m->second) || key == in_flight.key;
            ASSERT_TRUE(known) << "round " << round << ": unexpected key " << key;
        }
        // The "mirror" column family got every op in the same batch: it
        // matches the default one exactly, the in-flight op included.
        if (ColumnFamilyHandle* mirror = db->GetColumnFamily("mirror")) {
            std::map<std::string, std::string> main_kv;
            std::map<std::string, std::string> mirror_kv;
            for (it->SeekToFirst(); it->Valid(); it->Next()) main_kv.emplace(it->key(), it->value());
            auto mit = db->NewIterator({}, mirror);
            for (mit->SeekToFirst(); mit->Valid(); mit->Next()) mirror_kv.emplace(mit->key(), mit->value());
            ASSERT_EQ(main_kv, mirror_kv) << "round " << round;
        } else {
            ASSERT_EQ(round, 0) << "mirror column family missing";  // only before the writer first ran Open
        }
    }
    // Make sure the test did real work: a thousand or more acknowledged
    // writes (each a two-column-family batch; sanitizer builds under load
    // manage fewer than 2,000).
    EXPECT_GT(total_acked, 1000u);
    std::printf("crash test: %llu acknowledged writes over 12 kills\n", static_cast<unsigned long long>(total_acked));
}

#endif  // _WIN32
