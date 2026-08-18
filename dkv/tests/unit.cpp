// Unit tests for the data structures.  Deliberately dependency-free.
#include "avl_store.h"
#include "lru_cache.h"
#include "consistent_hash.h"
#include "wal.h"

#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <set>
#include <string>

using namespace dkv;

static int failures = 0;
#define CHECK(cond, msg) do { if (!(cond)) { std::printf("  FAIL: %s\n", msg); ++failures; } \
                              else std::printf("  ok:   %s\n", msg); } while (0)

static void testAvl() {
    std::printf("AVL store\n");
    AvlStore s;
    const int N = 20000;
    std::mt19937 rng(42);
    std::vector<int> ks(N);
    for (int i = 0; i < N; ++i) ks[i] = i;
    std::shuffle(ks.begin(), ks.end(), rng);
    for (int k : ks) s.put("key" + std::to_string(k), "val" + std::to_string(k), 1);

    CHECK(s.size() == N, "size after N inserts");

    // AVL guarantees height <= 1.4405 * log2(n+2) - 0.3277
    int hbound = static_cast<int>(1.4405 * std::log2(N + 2) - 0.3277) + 1;
    std::printf("        height=%d  AVL bound=%d  (a plain BST would be ~%d)\n",
                s.height(), hbound, N);
    CHECK(s.height() <= hbound, "height within AVL bound");

    std::string v;
    CHECK(s.get("key777", v) && v == "val777", "point lookup");
    CHECK(!s.get("nope", v), "missing key returns false");

    s.put("key777", "updated", 2);
    CHECK(s.get("key777", v) && v == "updated", "overwrite");
    CHECK(s.size() == N, "overwrite does not change size");

    CHECK(s.erase("key777") && !s.get("key777", v), "erase");
    CHECK(s.size() == N - 1, "size after erase");

    // in-order property
    std::string prev;
    bool sorted = true;
    s.scan([&](const std::string& k, const std::string&, uint64_t) {
        if (!prev.empty() && k < prev) sorted = false;
        prev = k; return true;
    });
    CHECK(sorted, "scan returns keys in sorted order");

    for (int i = 0; i < N; i += 2) s.erase("key" + std::to_string(i));
    CHECK(s.height() <= hbound, "height still bounded after 10k deletions");
}

static void testLru() {
    std::printf("LRU cache\n");
    LruCache c(3);
    std::string v;
    c.put("a", "1"); c.put("b", "2"); c.put("c", "3");
    CHECK(c.get("a", v) && v == "1", "hit on a");        // a is now most recent
    c.put("d", "4");                                      // should evict b
    CHECK(!c.get("b", v), "b evicted as least recently used");
    CHECK(c.get("a", v) && c.get("c", v) && c.get("d", v), "a, c, d retained");
    auto st = c.stats();
    CHECK(st.evictions == 1, "one eviction recorded");
    c.invalidate("a");
    CHECK(!c.get("a", v), "invalidate removes entry");
    c.clear();
    CHECK(c.stats().size == 0, "clear empties cache");
}

static void testRing() {
    std::printf("Consistent hash ring\n");
    HashRing r(128);
    for (int i = 1; i <= 4; ++i)
        r.addNode({"n" + std::to_string(i), "127.0.0.1", 7100 + i, true});

    CHECK(r.nodeCount() == 4, "4 nodes");
    CHECK(r.ringSize() == 4 * 128, "512 vnodes on the ring");

    // Replica sets must contain distinct physical nodes.
    bool distinct = true;
    for (int i = 0; i < 5000; ++i) {
        auto rep = r.replicasFor("k" + std::to_string(i), 2, false);
        if (rep.size() != 2 || rep[0].id == rep[1].id) { distinct = false; break; }
    }
    CHECK(distinct, "replica sets hold distinct physical nodes");

    // Load balance, and how it improves with more vnodes.  The expected relative
    // standard deviation of a node's share is ~1/sqrt(vnodes), so this is a
    // measurable prediction, not a vibe: 4 vnodes ~50%, 128 ~9%, 512 ~4%.
    std::printf("        vnodes -> max deviation from an even share (40k probe keys, 4 nodes)\n");
    for (int v : {1, 4, 32, 128, 512}) {
        HashRing rv(v);
        for (int i = 1; i <= 4; ++i)
            rv.addNode({"n" + std::to_string(i), "127.0.0.1", 7100 + i, true});
        auto d = rv.loadDistribution(40000);
        double even = 40000.0 / 4.0, worst = 0;
        for (auto& [id, c] : d) worst = std::max(worst, std::fabs(c - even) / even * 100.0);
        std::printf("          %4d vnodes: worst node is %.1f%% off even  (theory ~%.0f%%)\n",
                    v, worst, 100.0 / std::sqrt(static_cast<double>(v)));
        if (v == 128) CHECK(worst < 25.0, "128 vnodes keeps every node within 25% of an even share");
        if (v == 512) CHECK(worst < 15.0, "512 vnodes keeps every node within 15% of an even share");
    }

    // The headline property: adding a node should move ~1/N of the keys, not all.
    const int K = 20000;
    std::vector<std::string> owner_before(K);
    for (int i = 0; i < K; ++i)
        owner_before[static_cast<size_t>(i)] = r.replicasFor("key" + std::to_string(i), 1, false)[0].id;

    r.addNode({"n5", "127.0.0.1", 7105, true});
    int moved = 0;
    for (int i = 0; i < K; ++i)
        if (r.replicasFor("key" + std::to_string(i), 1, false)[0].id != owner_before[static_cast<size_t>(i)]) ++moved;

    double pct_moved = 100.0 * moved / K;
    double ideal     = 100.0 / 5.0;   // 1/N with N = new node count
    std::printf("        adding a 5th node moved %.1f%% of keys (ideal %.1f%%, "
                "hash-mod would move ~80%%)\n", pct_moved, ideal);
    CHECK(pct_moved < 30.0, "node addition moves well under 30% of keys");

    // Dead nodes are skipped when only_alive is set.
    r.setAlive("n3", false);
    bool skipped = true;
    for (int i = 0; i < 3000; ++i)
        for (auto& n : r.replicasFor("k" + std::to_string(i), 2, true))
            if (n.id == "n3") { skipped = false; break; }
    CHECK(skipped, "dead nodes excluded from replica sets");
}

static void testWal() {
    std::printf("Write-ahead log\n");
    const std::string path = "/tmp/dkv-test.wal";
    std::remove(path.c_str());
    {
        Wal w;
        w.open(path, false);
        w.appendPrepare(1, "PUT", "alpha", "one");
        w.appendCommit(1);
        w.appendPrepare(2, "PUT", "beta", "two");
        w.appendAbort(2);
        w.appendPrepare(3, "PUT", "gamma", "three");     // left in doubt
        w.appendPrepare(4, "DEL", "alpha", "");
        w.appendCommit(4);
    }
    std::vector<WalRecord> committed;
    std::vector<uint64_t>  indoubt;
    Wal::replay(path, committed, indoubt);
    CHECK(committed.size() == 2, "two committed transactions recovered");
    CHECK(indoubt.size() == 1 && indoubt[0] == 3, "one transaction left in doubt");
    bool has_del = false;
    for (auto& r : committed) if (r.op == "DEL" && r.key == "alpha") has_del = true;
    CHECK(has_del, "committed DEL recovered with its key");
    std::remove(path.c_str());
}

int main() {
    std::printf("\n== dkv unit tests ==\n\n");
    testAvl();   std::printf("\n");
    testLru();   std::printf("\n");
    testRing();  std::printf("\n");
    testWal();   std::printf("\n");
    if (failures) { std::printf("== %d CHECK(S) FAILED ==\n\n", failures); return 1; }
    std::printf("== all unit tests passed ==\n\n");
    return 0;
}
