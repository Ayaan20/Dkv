// lru_cache.h - thread-safe write-through LRU cache used by the coordinator.
//
// Write-through, not write-back: on a committed PUT we update the cache *after*
// the replicas have durably committed.  A write-back cache would be faster and
// wrong -- it would let the cache serve a value the cluster never accepted.
#pragma once
#include <list>
#include <string>
#include <unordered_map>
#include <mutex>
#include <atomic>
#include <cstddef>

namespace dkv {

class LruCache {
public:
    explicit LruCache(size_t capacity) : cap_(capacity) {}

    bool get(const std::string& k, std::string& out) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = map_.find(k);
        if (it == map_.end()) { ++misses_; return false; }
        order_.splice(order_.begin(), order_, it->second);   // touch: O(1)
        out = it->second->second;
        ++hits_;
        return true;
    }

    void put(const std::string& k, const std::string& v) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = map_.find(k);
        if (it != map_.end()) {
            it->second->second = v;
            order_.splice(order_.begin(), order_, it->second);
            return;
        }
        order_.emplace_front(k, v);
        map_[k] = order_.begin();
        if (map_.size() > cap_) {
            auto& victim = order_.back();
            map_.erase(victim.first);
            order_.pop_back();
            ++evictions_;
        }
    }

    void invalidate(const std::string& k) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = map_.find(k);
        if (it == map_.end()) return;
        order_.erase(it->second);
        map_.erase(it);
    }

    // Called when the ring changes: keys may now live on different nodes and
    // any cached value could be stale relative to the new owner.
    void clear() {
        std::lock_guard<std::mutex> lk(mu_);
        map_.clear(); order_.clear();
    }

    struct Stats { uint64_t hits, misses, evictions; size_t size, cap; };
    Stats stats() const {
        std::lock_guard<std::mutex> lk(mu_);
        return { hits_, misses_, evictions_, map_.size(), cap_ };
    }

private:
    using ListT = std::list<std::pair<std::string, std::string>>;
    size_t   cap_;
    ListT    order_;                                        // front = most recent
    std::unordered_map<std::string, ListT::iterator> map_;
    mutable std::mutex mu_;
    uint64_t hits_ = 0, misses_ = 0, evictions_ = 0;
};

} // namespace dkv
