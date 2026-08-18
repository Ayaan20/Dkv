// consistent_hash.h - consistent hash ring with virtual nodes.
//
// The whole point: when a node joins or dies, only ~1/N of the keyspace moves,
// instead of the ~all-of-it that naive `hash(key) % num_nodes` would move.
// Virtual nodes (vnodes) exist because with a handful of physical nodes the
// random placement of N points on a ring is very uneven -- 128 vnodes per node
// brings the load imbalance down to a few percent.
#pragma once
#include <map>
#include <set>
#include <string>
#include <vector>
#include <cstdint>
#include <mutex>
#include <algorithm>

namespace dkv {

// FNV-1a over the bytes.
inline uint64_t fnv1a(const std::string& s) {
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : s) { h ^= c; h *= 1099511628211ULL; }
    return h;
}

// splitmix64 finalizer.
//
// This exists because of a real bug found by the load-distribution unit test.
// Raw FNV-1a over near-identical short strings ("n1#0", "n1#1", ...) leaves the
// high bits barely mixed, so each node's vnodes landed in clumps on the ring
// instead of scattering.  With 4 nodes the primary-key share came out 15/39/22/24
// percent -- a 92% spread, which would have made "consistent hashing balances
// load" a false claim.  Running the FNV output through splitmix64's avalanche
// step fixes the distribution without changing anything else.
inline uint64_t mix64(uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

// The hash every ring position and every key goes through.  Node and
// coordinator must agree on this or migration ranges will not line up.
inline uint64_t ringHash(const std::string& s) { return mix64(fnv1a(s)); }

struct NodeInfo {
    std::string id;        // "n1"
    std::string host;
    int         port = 0;
    bool        alive = true;
};

class HashRing {
public:
    explicit HashRing(int vnodes_per_node = 128) : vnodes_(vnodes_per_node) {}

    void addNode(const NodeInfo& n) {
        std::lock_guard<std::mutex> lk(mu_);
        if (nodes_.count(n.id)) return;
        nodes_[n.id] = n;
        for (int i = 0; i < vnodes_; ++i)
            ring_[ringHash(n.id + "#" + std::to_string(i))] = n.id;
    }

    void removeNode(const std::string& id) {
        std::lock_guard<std::mutex> lk(mu_);
        if (!nodes_.count(id)) return;
        for (int i = 0; i < vnodes_; ++i)
            ring_.erase(ringHash(id + "#" + std::to_string(i)));
        nodes_.erase(id);
    }

    void setAlive(const std::string& id, bool alive) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = nodes_.find(id);
        if (it != nodes_.end()) it->second.alive = alive;
    }

    // The replica set for a key: walk clockwise from hash(key) and collect the
    // first `rf` *distinct physical* nodes.  Distinct matters -- without the
    // dedup you can hand all R replicas of a key to one machine because two of
    // its vnodes happened to be adjacent, and your replication factor is a lie.
    std::vector<NodeInfo> replicasFor(const std::string& key, int rf, bool only_alive) const {
        std::lock_guard<std::mutex> lk(mu_);
        std::vector<NodeInfo> out;
        if (ring_.empty()) return out;
        std::set<std::string> seen;
        uint64_t h = ringHash(key);
        auto it = ring_.lower_bound(h);
        if (it == ring_.end()) it = ring_.begin();
        size_t steps = 0, limit = ring_.size();
        while (out.size() < static_cast<size_t>(rf) && steps++ < limit) {
            const std::string& nid = it->second;
            if (!seen.count(nid)) {
                auto ni = nodes_.find(nid);
                if (ni != nodes_.end() && (!only_alive || ni->second.alive)) {
                    seen.insert(nid);
                    out.push_back(ni->second);
                }
                else if (ni != nodes_.end() && only_alive) {
                    seen.insert(nid);   // skip a dead node but don't revisit it
                }
            }
            if (++it == ring_.end()) it = ring_.begin();
        }
        return out;
    }

    std::vector<NodeInfo> allNodes() const {
        std::lock_guard<std::mutex> lk(mu_);
        std::vector<NodeInfo> out;
        for (auto& [k, v] : nodes_) out.push_back(v);
        return out;
    }

    bool getNode(const std::string& id, NodeInfo& out) const {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = nodes_.find(id);
        if (it == nodes_.end()) return false;
        out = it->second;
        return true;
    }

    size_t nodeCount() const { std::lock_guard<std::mutex> lk(mu_); return nodes_.size(); }
    size_t ringSize()  const { std::lock_guard<std::mutex> lk(mu_); return ring_.size();  }

    // Diagnostic: how evenly would `samples` random keys spread over the ring?
    std::map<std::string, int> loadDistribution(int samples) const {
        std::map<std::string, int> hist;
        for (auto& n : allNodes()) hist[n.id] = 0;
        for (int i = 0; i < samples; ++i) {
            auto r = replicasFor("probe-key-" + std::to_string(i), 1, false);
            if (!r.empty()) hist[r[0].id]++;
        }
        return hist;
    }

private:
    int vnodes_;
    std::map<uint64_t, std::string>      ring_;    // ordered => lower_bound is the clockwise walk
    std::map<std::string, NodeInfo>      nodes_;
    mutable std::mutex mu_;
};

} // namespace dkv
