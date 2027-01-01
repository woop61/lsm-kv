#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <optional>
#include <random>
#include <utility>
#include <vector>

// Skip list with one writer and any number of concurrent lock-free readers.
//
// Concurrency contract (the same as LevelDB's memtable skip list):
//   * Writers (Put) must be serialized by the caller.
//   * Readers (Get, iterators, lower_bound, FindLessThan, FindLast) need no
//     lock and may run concurrently with one writer.
//   * Nodes are never removed or modified after insertion, so anything a
//     reader has found stays valid until the list is destroyed. The one
//     exception is Put() of a key that already exists, which overwrites the
//     value in place: never do that while readers may look at that key (the
//     DB never does: every entry has a unique sequence number).
//   * Destruction and moves need exclusive access.
//
// A new node is fully built before it is linked in; links are published with
// release stores and read with acquire loads, so a reader that sees a node
// also sees its key and value.
template <typename Key, typename Value, typename Less = std::less<Key>>
class SkipList {
public:
    static constexpr size_t kMaxHeight = 16;
    static constexpr double kBranching = 0.5;

    struct Node {
        Key key;
        Value value;
        // forward[i]: next node on level i.
        std::vector<std::atomic<Node*>> forward;

        Node(Key k, Value v, size_t height)
                : key(std::move(k)), value(std::move(v)), forward(height) {
            for (auto& f : forward) f.store(nullptr, std::memory_order_relaxed);
        }

        Node* Next(size_t level) const { return forward[level].load(std::memory_order_acquire); }
    };

    explicit SkipList(Less less = Less())
            : less_(std::move(less)),
              head_(new Node(Key{}, Value{}, kMaxHeight)),
              dist_(0.0, 1.0) {}

    ~SkipList() { Destroy(); }

    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;

    // A moved-from SkipList may only be destroyed or assigned to.
    SkipList(SkipList&& other) noexcept
            : less_(other.less_),
              head_(std::exchange(other.head_, nullptr)),
              max_height_(other.max_height_.exchange(1, std::memory_order_relaxed)),
              size_(std::exchange(other.size_, 0)),
              node_memory_(std::exchange(other.node_memory_, 0)),
              rng_(std::move(other.rng_)),
              dist_(other.dist_) {}

    SkipList& operator=(SkipList&& other) noexcept {
        if (this != &other) {
            Destroy();
            less_ = other.less_;
            head_ = std::exchange(other.head_, nullptr);
            max_height_.store(other.max_height_.exchange(1, std::memory_order_relaxed), std::memory_order_relaxed);
            size_ = std::exchange(other.size_, 0);
            node_memory_ = std::exchange(other.node_memory_, 0);
            rng_ = std::move(other.rng_);
            dist_ = other.dist_;
        }
        return *this;
    }

    // Insert, or overwrite the value if an equal key already exists (see the
    // class comment). Returns true if a new node was inserted.
    bool Put(Key key, Value value) {
        Node* update[kMaxHeight];
        Node* current = FindGreaterOrEqualNode(key, update);

        if (current != nullptr && current->key == key) {
            current->value = std::move(value);
            return false;
        }

        const size_t node_height = RandomHeight();
        const size_t height = GetMaxHeight();
        if (node_height > height) {
            for (size_t i = height; i < node_height; ++i) {
                update[i] = head_;
            }
            // A reader that sees the new height before the node is linked
            // finds nullptr on the new levels from head_ and just moves down.
            max_height_.store(node_height, std::memory_order_relaxed);
        }

        Node* new_node = new Node(std::move(key), std::move(value), node_height);
        for (size_t i = 0; i < node_height; ++i) {
            // The node is not reachable yet: a relaxed store is enough.
            new_node->forward[i].store(update[i]->Next(i), std::memory_order_relaxed);
            // Publish: everything written to new_node becomes visible to a
            // reader that loads this pointer with acquire.
            update[i]->forward[i].store(new_node, std::memory_order_release);
        }
        ++size_;
        node_memory_ += sizeof(Node) + node_height * sizeof(std::atomic<Node*>);
        return true;
    }

    std::optional<Value> Get(const Key& key) const {
        Iterator it = lower_bound(key);
        if (it.Valid() && it.key() == key) {
            return it.value();
        }
        return std::nullopt;
    }

    bool Contains(const Key& key) const {
        Iterator it = lower_bound(key);
        return it.Valid() && it.key() == key;
    }

    // Writer-side counters (read them under the writer's serialization).
    [[nodiscard]] size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }

    // Bytes taken by node structures (node object + forward pointer array).
    // Does not include heap memory owned by Key/Value themselves.
    [[nodiscard]] size_t NodeMemoryUsage() const noexcept { return node_memory_; }

    class Iterator {
    public:
        explicit Iterator(Node* node) : current_(node) {}

        const Key& key() const { return current_->key; }
        const Value& value() const { return current_->value; }

        Iterator& operator++() {
            if (current_ != nullptr) {
                current_ = current_->Next(0);
            }
            return *this;
        }

        bool operator==(const Iterator& other) const { return current_ == other.current_; }
        bool operator!=(const Iterator& other) const { return current_ != other.current_; }

        [[nodiscard]] bool Valid() const { return current_ != nullptr; }

    private:
        Node* current_;
    };

    Iterator begin() const { return Iterator(head_->Next(0)); }
    Iterator end() const { return Iterator(nullptr); }

    // First entry with key >= target (like std::map::lower_bound).
    Iterator lower_bound(const Key& target) const { return Iterator(FindGreaterOrEqualNode(target, nullptr)); }

    // Like LevelDB
    Iterator FindGreaterOrEqual(const Key& target) const { return lower_bound(target); }

    // Last entry with key < target, or end() if there is none. Used to step
    // backwards: there are no back links, so Prev() is an O(log n) search.
    Iterator FindLessThan(const Key& target) const {
        Node* current = head_;
        for (size_t i = GetMaxHeight(); i-- > 0;) {
            for (Node* next = current->Next(i); next != nullptr && less_(next->key, target); next = current->Next(i)) {
                current = next;
            }
        }
        return Iterator(current == head_ ? nullptr : current);
    }

    // Last entry, or end() if the list is empty.
    Iterator FindLast() const {
        Node* current = head_;
        for (size_t i = GetMaxHeight(); i-- > 0;) {
            for (Node* next = current->Next(i); next != nullptr; next = current->Next(i)) {
                current = next;
            }
        }
        return Iterator(current == head_ ? nullptr : current);
    }

private:
    size_t GetMaxHeight() const { return max_height_.load(std::memory_order_relaxed); }

    // First node >= target; fills prev[level] with the last node < target
    // on each level when `prev` is not null.
    //
    // Returns the level-0 successor the search itself compared against
    // target. Loading current->Next(0) again here would race with the
    // writer: a node smaller than target inserted right after `current` in
    // between would be returned.
    Node* FindGreaterOrEqualNode(const Key& target, Node** prev) const {
        Node* current = head_;
        Node* next = nullptr;
        for (size_t i = GetMaxHeight(); i-- > 0;) {
            for (next = current->Next(i); next != nullptr && less_(next->key, target); next = current->Next(i)) {
                current = next;
            }
            if (prev != nullptr) prev[i] = current;
        }
        return next;  // from the level-0 pass: the first node >= target
    }

    void Destroy() noexcept {
        Node* current = head_;
        while (current != nullptr) {
            Node* next = current->Next(0);
            delete current;
            current = next;
        }
        head_ = nullptr;
    }

    size_t RandomHeight() {
        size_t height = 1;
        while (height < kMaxHeight && dist_(rng_) < kBranching) {
            height++;
        }
        return height;
    }

    Less less_;
    Node* head_;
    std::atomic<size_t> max_height_{1};
    size_t size_{0};
    size_t node_memory_{0};
    std::mt19937 rng_{std::random_device{}()};
    std::uniform_real_distribution<double> dist_;
};
