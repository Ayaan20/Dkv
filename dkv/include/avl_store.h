// avl_store.h - ordered key/value store backed by a hand-written AVL tree.
//
// Why an AVL tree and not std::unordered_map?  Because an ordered structure
// gives us O(log n) range scans, which is what makes shard migration cheap:
// when a node joins we need every key whose hash lands in an arc of the ring,
// and with an ordered index that is one in-order walk instead of a full scan.
#pragma once
#include <string>
#include <vector>
#include <functional>
#include <algorithm>
#include <cstdint>
#include <mutex>
#include <shared_mutex>

namespace dkv {

class AvlStore {
public:
    struct Node {
        std::string key, val;
        uint64_t    version = 0;
        int         height  = 1;
        Node*       left    = nullptr;
        Node*       right   = nullptr;
        Node(std::string k, std::string v, uint64_t ver)
            : key(std::move(k)), val(std::move(v)), version(ver) {}
    };

    AvlStore() = default;
    ~AvlStore() { destroy(root_); }
    AvlStore(const AvlStore&) = delete;
    AvlStore& operator=(const AvlStore&) = delete;

    // Returns true if the key was newly inserted, false if it was updated.
    bool put(const std::string& k, const std::string& v, uint64_t version) {
        std::unique_lock lk(mu_);
        bool inserted = false;
        root_ = insert(root_, k, v, version, inserted);
        if (inserted) ++count_;
        return inserted;
    }

    bool get(const std::string& k, std::string& out) const {
        std::shared_lock lk(mu_);
        const Node* n = root_;
        while (n) {
            if (k < n->key)      n = n->left;
            else if (k > n->key) n = n->right;
            else { out = n->val; return true; }
        }
        return false;
    }

    bool erase(const std::string& k) {
        std::unique_lock lk(mu_);
        bool removed = false;
        root_ = remove(root_, k, removed);
        if (removed) --count_;
        return removed;
    }

    size_t size() const { std::shared_lock lk(mu_); return count_; }

    int height() const { std::shared_lock lk(mu_); return h(root_); }

    // In-order walk.  `fn` receives (key, value, version) and returns false to
    // stop early.  Used by migration to stream a hash range out.
    void scan(const std::function<bool(const std::string&, const std::string&, uint64_t)>& fn) const {
        std::shared_lock lk(mu_);
        walk(root_, fn);
    }

    std::vector<std::string> keys() const {
        std::vector<std::string> out;
        scan([&](const std::string& k, const std::string&, uint64_t) { out.push_back(k); return true; });
        return out;
    }

private:
    static int  h(const Node* n)   { return n ? n->height : 0; }
    static int  bf(const Node* n)  { return n ? h(n->left) - h(n->right) : 0; }
    static void fix(Node* n)       { n->height = 1 + std::max(h(n->left), h(n->right)); }

    static Node* rotateRight(Node* y) {
        Node* x = y->left; Node* t = x->right;
        x->right = y; y->left = t;
        fix(y); fix(x);
        return x;
    }
    static Node* rotateLeft(Node* x) {
        Node* y = x->right; Node* t = y->left;
        y->left = x; x->right = t;
        fix(x); fix(y);
        return y;
    }
    static Node* rebalance(Node* n) {
        fix(n);
        int b = bf(n);
        if (b > 1) {
            if (bf(n->left) < 0) n->left = rotateLeft(n->left);
            return rotateRight(n);
        }
        if (b < -1) {
            if (bf(n->right) > 0) n->right = rotateRight(n->right);
            return rotateLeft(n);
        }
        return n;
    }

    static Node* insert(Node* n, const std::string& k, const std::string& v,
                        uint64_t ver, bool& inserted) {
        if (!n) { inserted = true; return new Node(k, v, ver); }
        if (k < n->key)      n->left  = insert(n->left,  k, v, ver, inserted);
        else if (k > n->key) n->right = insert(n->right, k, v, ver, inserted);
        else { n->val = v; n->version = ver; return n; }   // overwrite, no rebalance needed
        return rebalance(n);
    }

    static Node* minNode(Node* n) { while (n->left) n = n->left; return n; }

    static Node* remove(Node* n, const std::string& k, bool& removed) {
        if (!n) return nullptr;
        if (k < n->key)      n->left  = remove(n->left,  k, removed);
        else if (k > n->key) n->right = remove(n->right, k, removed);
        else {
            removed = true;
            if (!n->left || !n->right) {
                Node* child = n->left ? n->left : n->right;
                delete n;
                return child;
            }
            Node* s = minNode(n->right);
            n->key = s->key; n->val = s->val; n->version = s->version;
            bool dummy = false;
            n->right = remove(n->right, s->key, dummy);
        }
        return rebalance(n);
    }

    static void walk(const Node* n,
                     const std::function<bool(const std::string&, const std::string&, uint64_t)>& fn) {
        if (!n) return;
        walk(n->left, fn);
        if (!fn(n->key, n->val, n->version)) return;
        walk(n->right, fn);
    }

    static void destroy(Node* n) {
        if (!n) return;
        destroy(n->left); destroy(n->right); delete n;
    }

    Node*  root_  = nullptr;
    size_t count_ = 0;
    mutable std::shared_mutex mu_;
};

} // namespace dkv
