#pragma once

#include <cstddef>
#include <optional>
#include <random>
#include <utility>
#include <vector>

// Single-writer skip list. Not thread-safe: callers must serialize writers
// against each other and against readers (DB does this with a shared_mutex).
template <typename Key, typename Value>
class SkipList {
public:
    static constexpr size_t kMaxHeight = 16;
    static constexpr double kBranching = 0.5;

    struct Node {
        Key key;
        Value value;
        // forward[i] — pointer to the next node on i`th level
        std::vector<Node*> forward;

        Node(Key k, Value v, size_t height)
                : key(std::move(k)), value(std::move(v)), forward(height, nullptr) {}
    };

    SkipList()
            : head_(new Node(Key{}, Value{}, kMaxHeight)),
              max_height_(1),
              dist_(0.0, 1.0) {}

    ~SkipList() { Destroy(); }

    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;

    // A moved-from SkipList may only be destroyed or assigned to.
    SkipList(SkipList&& other) noexcept
            : head_(std::exchange(other.head_, nullptr)),
              max_height_(std::exchange(other.max_height_, 1)),
              size_(std::exchange(other.size_, 0)),
              node_memory_(std::exchange(other.node_memory_, 0)),
              rng_(std::move(other.rng_)),
              dist_(other.dist_) {}

    SkipList& operator=(SkipList&& other) noexcept {
        if (this != &other) {
            Destroy();
            head_ = std::exchange(other.head_, nullptr);
            max_height_ = std::exchange(other.max_height_, 1);
            size_ = std::exchange(other.size_, 0);
            node_memory_ = std::exchange(other.node_memory_, 0);
            rng_ = std::move(other.rng_);
            dist_ = other.dist_;
        }
        return *this;
    }

    // Insert, or overwrite the value if an equal key already exists.
    // Returns true if a new node was inserted.
    bool Put(Key key, Value value) {
        Node* update[kMaxHeight];
        Node* current = head_;

        for (size_t i = max_height_; i-- > 0;) {
            while (current->forward[i] != nullptr && current->forward[i]->key < key) {
                current = current->forward[i];
            }
            update[i] = current;
        }

        current = current->forward[0];

        if (current != nullptr && current->key == key) {
            current->value = std::move(value);
            return false;
        }

        const size_t node_height = RandomHeight();
        if (node_height > max_height_) {
            for (size_t i = max_height_; i < node_height; ++i) {
                update[i] = head_;
            }
            max_height_ = node_height;
        }

        Node* new_node = new Node(std::move(key), std::move(value), node_height);
        for (size_t i = 0; i < node_height; ++i) {
            new_node->forward[i] = update[i]->forward[i];
            update[i]->forward[i] = new_node;
        }
        ++size_;
        node_memory_ += sizeof(Node) + node_height * sizeof(Node*);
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
                current_ = current_->forward[0];
            }
            return *this;
        }

        bool operator==(const Iterator& other) const { return current_ == other.current_; }
        bool operator!=(const Iterator& other) const { return current_ != other.current_; }

        [[nodiscard]] bool Valid() const { return current_ != nullptr; }

    private:
        Node* current_;
    };

    Iterator begin() const { return Iterator(head_->forward[0]); }
    Iterator end() const { return Iterator(nullptr); }

    // Return iterator with key >= target (like std::map::lower_bound)
    Iterator lower_bound(const Key& target) const {
        Node* current = head_;
        for (size_t i = max_height_; i-- > 0;) {
            while (current->forward[i] != nullptr && current->forward[i]->key < target) {
                current = current->forward[i];
            }
        }
        return Iterator(current->forward[0]);
    }

    // Like LevelDB
    Iterator FindGreaterOrEqual(const Key& target) const { return lower_bound(target); }

private:
    void Destroy() noexcept {
        Node* current = head_;
        while (current != nullptr) {
            Node* next = current->forward[0];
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

    Node* head_;
    size_t max_height_;
    size_t size_{0};
    size_t node_memory_{0};
    std::mt19937 rng_{std::random_device{}()};
    std::uniform_real_distribution<double> dist_;
};
