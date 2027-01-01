#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>

// Disk space for the table and blob files of one or more databases
// (Options::sst_file_manager; share one instance to cover several).
//
// Space limit. Each database reports the bytes its live tables and blob
// files take after every change to its set of files. Once the total
// (plus files waiting to be deleted) reaches max_allowed_space, flushes
// fail with ENOSPC before writing anything (writers then stall and get the
// error, as with a full disk: the database stays writable and the flush is
// retried), and a compaction that could write its inputs' size again
// without staying under the limit (less compaction_buffer_size) does not
// start. Tables that only old versions (iterators, snapshots' reads) still
// use are not counted, nor are WALs and manifests: the limit is a soft one,
// and the disk needs some headroom beyond it.
//
// Paced deletion. With delete_rate_bytes_per_sec > 0, a table or blob file
// that the database no longer needs is renamed to NAME.trash and deleted by
// this manager's own thread at that rate; a file larger than
// delete_chunk_bytes is cut down from its end a chunk at a time, so freeing
// many gigabytes after a large compaction doesn't stall the disk (on many
// file systems one unlink of a big file is one long burst of I/O). Once the
// files waiting exceed max_trash_ratio of the live bytes, files are deleted
// at once. Files still waiting when the manager is destroyed are deleted
// then; a database removes *.trash files it finds when it opens.
//
// Thread-safe. A database unregisters when it closes.
class SstFileManager {
public:
    struct Options {
        uint64_t max_allowed_space = 0;           // 0 = no limit
        uint64_t compaction_buffer_size = 0;      // kept free beyond a compaction's estimate
        uint64_t delete_rate_bytes_per_sec = 0;   // 0 = delete at once
        uint64_t delete_chunk_bytes = 64u << 20;  // a bigger file is truncated a chunk at a time
        double max_trash_ratio = 0.25;            // of the live bytes; past it, delete at once
    };

    explicit SstFileManager(Options options) : options_(options) {
        if (options_.delete_chunk_bytes == 0) throw std::invalid_argument("SstFileManager: delete_chunk_bytes must be > 0");
        if (options_.max_trash_ratio < 0) throw std::invalid_argument("SstFileManager: max_trash_ratio must be >= 0");
    }
    SstFileManager() : SstFileManager(Options{}) {}
    ~SstFileManager() {
        {
            std::lock_guard lock(mutex_);
            stop_ = true;
        }
        cv_.notify_all();
        if (thread_.joinable()) thread_.join();
        for (const Pending& p : queue_) {
            std::error_code ec;
            std::filesystem::remove(p.path, ec);
        }
    }
    SstFileManager(const SstFileManager&) = delete;
    SstFileManager& operator=(const SstFileManager&) = delete;

    [[nodiscard]] const Options& options() const noexcept { return options_; }

    // Changes the limit or the deletion rate at any time.
    void SetMaxAllowedSpace(uint64_t bytes) {
        std::lock_guard lock(mutex_);
        options_.max_allowed_space = bytes;
    }
    void SetDeleteRateBytesPerSecond(uint64_t rate) {
        {
            std::lock_guard lock(mutex_);
            options_.delete_rate_bytes_per_sec = rate;
        }
        cv_.notify_all();
    }

    // Live bytes of every registered database plus the files waiting to be
    // deleted.
    [[nodiscard]] uint64_t total_size() const {
        std::lock_guard lock(mutex_);
        return TotalLocked();
    }
    [[nodiscard]] uint64_t trash_size() const {
        std::lock_guard lock(mutex_);
        return trash_bytes_;
    }
    [[nodiscard]] bool IsMaxAllowedSpaceReached() const {
        std::lock_guard lock(mutex_);
        return options_.max_allowed_space > 0 && TotalLocked() >= options_.max_allowed_space;
    }
    // How often a flush failed or a compaction didn't start because of the
    // limit, and how many files went through paced deletion.
    [[nodiscard]] uint64_t space_limit_hits() const {
        std::lock_guard lock(mutex_);
        return limit_hits_;
    }
    [[nodiscard]] uint64_t files_deleted_paced() const {
        std::lock_guard lock(mutex_);
        return paced_deletes_;
    }

    // For the databases.
    void Report(const void* db, uint64_t live_bytes) {
        std::lock_guard lock(mutex_);
        live_[db] = live_bytes;
    }
    void Unregister(const void* db) {
        std::lock_guard lock(mutex_);
        live_.erase(db);
    }

    // Throws ENOSPC if the limit is reached (before a flush).
    void CheckRoomForFlush() {
        std::lock_guard lock(mutex_);
        if (options_.max_allowed_space == 0) return;
        const uint64_t total = TotalLocked();
        if (total < options_.max_allowed_space) return;
        ++limit_hits_;
        throw std::system_error(ENOSPC, std::generic_category(),
                                "space limit reached: " + std::to_string(total) + " of " +
                                        std::to_string(options_.max_allowed_space) + " bytes in use");
    }
    // Throws ENOSPC if a compaction that may write `output_estimate` bytes
    // (before it frees its inputs) would not fit.
    void CheckRoomForCompaction(uint64_t output_estimate) {
        std::lock_guard lock(mutex_);
        if (options_.max_allowed_space == 0) return;
        const uint64_t need = TotalLocked() + output_estimate + options_.compaction_buffer_size;
        if (need <= options_.max_allowed_space) return;
        ++limit_hits_;
        throw std::system_error(ENOSPC, std::generic_category(),
                                "space limit: a compaction writing up to " + std::to_string(output_estimate) +
                                        " bytes would not fit under " + std::to_string(options_.max_allowed_space));
    }

    // Deletes a file the database no longer needs: at once, or paced.
    void DeleteFile(const std::filesystem::path& path) noexcept {
        try {
            std::unique_lock lock(mutex_);
            const uint64_t live = LiveLocked();
            const bool paced = options_.delete_rate_bytes_per_sec > 0 &&
                               static_cast<double>(trash_bytes_) <= options_.max_trash_ratio * static_cast<double>(live);
            if (!paced) {
                lock.unlock();
                std::error_code ec;
                std::filesystem::remove(path, ec);
                return;
            }
            std::error_code ec;
            const uint64_t size = std::filesystem::file_size(path, ec);
            if (ec) return;  // gone already
            std::filesystem::path trash = path;
            trash += ".trash";
            std::filesystem::rename(path, trash, ec);
            if (ec) {
                std::filesystem::remove(path, ec);  // can't rename: don't pace this one
                return;
            }
            queue_.push_back(Pending{trash, size});
            trash_bytes_ += size;
            if (!thread_.joinable()) thread_ = std::thread([this] { DeleteLoop(); });
            lock.unlock();
            cv_.notify_all();
        } catch (...) {
            std::error_code ec;
            std::filesystem::remove(path, ec);
        }
    }
    // A leftover NAME.trash (the process ended with it queued): paced too.
    void DeleteTrash(const std::filesystem::path& trash) noexcept {
        try {
            std::unique_lock lock(mutex_);
            std::error_code ec;
            const uint64_t size = std::filesystem::file_size(trash, ec);
            if (ec) return;
            if (options_.delete_rate_bytes_per_sec == 0) {
                lock.unlock();
                std::filesystem::remove(trash, ec);
                return;
            }
            queue_.push_back(Pending{trash, size});
            trash_bytes_ += size;
            if (!thread_.joinable()) thread_ = std::thread([this] { DeleteLoop(); });
            lock.unlock();
            cv_.notify_all();
        } catch (...) {
        }
    }

    // Blocks until no file waits for deletion (tests).
    void WaitForEmptyTrash() {
        std::unique_lock lock(mutex_);
        idle_cv_.wait(lock, [&] { return queue_.empty() && !deleting_; });
    }

private:
    struct Pending {
        std::filesystem::path path;
        uint64_t bytes;  // still counted in trash_bytes_
    };

    uint64_t LiveLocked() const {
        uint64_t total = 0;
        for (const auto& [db, bytes] : live_) total += bytes;
        return total;
    }
    uint64_t TotalLocked() const { return LiveLocked() + trash_bytes_; }

    void DeleteLoop() {
        std::unique_lock lock(mutex_);
        for (;;) {
            cv_.wait(lock, [&] { return stop_ || !queue_.empty(); });
            if (stop_) return;
            Pending p = queue_.front();
            queue_.pop_front();
            deleting_ = true;
            // Cut from the end a chunk at a time, then unlink what is left,
            // sleeping so the bytes go at the configured rate.
            uint64_t left = p.bytes;
            while (!stop_) {
                const uint64_t rate = options_.delete_rate_bytes_per_sec;
                const bool last = left <= options_.delete_chunk_bytes || rate == 0;
                const uint64_t step = last ? left : options_.delete_chunk_bytes;
                lock.unlock();
                std::error_code ec;
                bool ok = true;
                if (last) {
                    std::filesystem::remove(p.path, ec);
                } else {
                    std::filesystem::resize_file(p.path, left - step, ec);
                    ok = !ec;
                    if (!ok) std::filesystem::remove(p.path, ec);  // can't truncate: drop it whole
                }
                lock.lock();
                const uint64_t freed = ok ? step : left;
                trash_bytes_ -= freed;
                left -= freed;
                if (left == 0) break;
                if (rate > 0) {
                    const auto pause = std::chrono::microseconds(freed * 1000000 / rate);
                    cv_.wait_for(lock, pause, [&] { return stop_; });
                }
            }
            if (left > 0) {  // stopping: the destructor deletes it
                queue_.push_front(Pending{p.path, left});
                deleting_ = false;
                return;
            }
            ++paced_deletes_;
            const uint64_t rate = options_.delete_rate_bytes_per_sec;
            const uint64_t tail = std::min(p.bytes, options_.delete_chunk_bytes);
            if (rate > 0) {
                const auto pause = std::chrono::microseconds(tail * 1000000 / rate);
                cv_.wait_for(lock, pause, [&] { return stop_; });
            }
            deleting_ = false;
            if (queue_.empty()) idle_cv_.notify_all();
        }
    }

    Options options_;  // mutex_ for the fields that can change
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable idle_cv_;
    std::map<const void*, uint64_t> live_;
    std::deque<Pending> queue_;
    uint64_t trash_bytes_ = 0;
    uint64_t limit_hits_ = 0;
    uint64_t paced_deletes_ = 0;
    bool deleting_ = false;
    bool stop_ = false;
    std::thread thread_;
};
