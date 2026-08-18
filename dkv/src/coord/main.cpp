// kvcoord - the coordinator / routing tier.
//
// Responsibilities:
//   * map key -> replica set via a consistent hash ring with virtual nodes
//   * drive two-phase commit across that replica set for every write
//   * serve reads from a write-through LRU, falling back to a replica
//   * detect dead nodes with heartbeats and re-replicate their data
//   * admit and retire nodes at runtime, migrating only the affected keys
//
// Threading: blocking thread-per-connection for clients (they are few and
// long-lived), and a thread_local pool of persistent connections to storage
// nodes so a worker never pays connect() cost on the hot path.
#include "consistent_hash.h"
#include "lru_cache.h"
#include "net.h"
#include "proto.h"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace dkv;

namespace {

std::atomic<bool> g_running{true};
void onSignal(int) { g_running = false; }

struct CoordStats {
    std::atomic<uint64_t> gets{0}, puts{0}, dels{0};
    std::atomic<uint64_t> tx_committed{0}, tx_aborted{0};
    std::atomic<uint64_t> read_fallbacks{0}, unavailable{0};
    std::atomic<uint64_t> failovers{0}, keys_migrated{0}, rebalances{0};
};

class Coordinator {
public:
    Coordinator(int port, int rf, int vnodes, size_t cache_cap, int hb_ms, int hb_misses)
        : port_(port), rf_(rf), ring_(vnodes), cache_(cache_cap),
          hb_ms_(hb_ms), hb_misses_(hb_misses) {}

    void addNode(const NodeInfo& n) { ring_.addNode(n); }

    bool start() {
        listen_fd_ = listenOn(port_);
        if (listen_fd_ < 0) { std::cerr << "coord: listen failed on " << port_ << "\n"; return false; }
        hb_thread_ = std::thread([this] { heartbeatLoop(); });
        std::cerr << "coord: listening on " << port_ << " rf=" << rf_
                  << " nodes=" << ring_.nodeCount() << " vnodes/node=" << ring_.ringSize() / std::max<size_t>(1, ring_.nodeCount())
                  << "\n";
        while (g_running) {
            int fd = ::accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) { if (errno == EINTR) continue; break; }
            setNoDelay(fd);
            std::thread([this, fd] { clientLoop(fd); }).detach();
        }
        return true;
    }

    void stop() {
        g_running = false;
        if (listen_fd_ >= 0) ::close(listen_fd_);
        if (hb_thread_.joinable()) hb_thread_.join();
    }

private:
    // ---- per-worker persistent connections to storage nodes ---------------
    Conn* connTo(const NodeInfo& n) {
        thread_local std::unordered_map<std::string, std::unique_ptr<Conn>> pool;
        auto it = pool.find(n.id);
        if (it == pool.end()) {
            auto c = std::make_unique<Conn>(n.host, n.port);
            c->connect(conn_timeout_ms_);
            it = pool.emplace(n.id, std::move(c)).first;
        }
        return it->second.get();
    }

    bool callNode(const NodeInfo& n, const Msg& req, Msg& resp) {
        Conn* c = connTo(n);
        return c && c->call(req, resp);
    }

    // ---- two-phase commit -------------------------------------------------
    // Phase 1: ask every replica to PREPARE.  Any NO, or any unreachable
    // replica, and we ABORT the whole thing.  Phase 2: COMMIT to all.
    //
    // Note the honest limitation, which is the thing to say out loud in an
    // interview: if the coordinator dies after sending the first COMMIT, some
    // replicas commit and some stay locked until their reaper fires.  2PC is
    // blocking; that is precisely why Raft exists.
    bool twoPhaseCommit(const std::string& op, const std::string& key,
                        const std::string& val, std::string& why) {
        auto replicas = ring_.replicasFor(key, rf_, /*only_alive=*/true);
        if (replicas.size() < static_cast<size_t>(write_quorum())) {
            stats_.unavailable++;
            why = "insufficient_replicas(" + std::to_string(replicas.size()) + ")";
            return false;
        }
        uint64_t txid = next_txid_.fetch_add(1);

        Msg prep; prep.verb = "PREPARE";
        prep.a1 = std::to_string(txid); prep.a2 = op; prep.a3 = key; prep.payload = val;

        std::vector<NodeInfo> voted_yes;
        bool all_yes = true;
        for (auto& r : replicas) {
            Msg resp;
            if (!callNode(r, prep, resp) || resp.verb != "VOTE_YES") {
                all_yes = false;
                why = resp.verb == "VOTE_NO" ? ("vote_no:" + resp.a1) : ("unreachable:" + r.id);
                break;
            }
            voted_yes.push_back(r);
        }

        Msg fin; fin.a1 = std::to_string(txid);
        fin.verb = all_yes ? "COMMIT" : "ABORT";
        for (auto& r : voted_yes) { Msg resp; callNode(r, fin, resp); }

        if (all_yes) { stats_.tx_committed++; return true; }
        stats_.tx_aborted++;
        return false;
    }

    int write_quorum() const { return rf_; }   // strict: all replicas must ack

    // ---- client verbs ------------------------------------------------------
    Msg doGet(const std::string& key) {
        stats_.gets++;
        std::string v;
        if (cache_.get(key, v)) return ok(v);

        auto replicas = ring_.replicasFor(key, rf_, /*only_alive=*/true);
        for (size_t i = 0; i < replicas.size(); ++i) {
            Msg req; req.verb = "NGET"; req.a1 = key;
            Msg resp;
            if (callNode(replicas[i], req, resp) && resp.verb == "OK") {
                cache_.put(key, resp.payload);          // populate on read
                if (i > 0) stats_.read_fallbacks++;      // primary was down/slow
                return ok(resp.payload);
            }
            if (i + 1 < replicas.size()) stats_.read_fallbacks++;
        }
        return err("notfound");
    }

    Msg doPut(const std::string& key, const std::string& val) {
        stats_.puts++;
        std::string why;
        if (!twoPhaseCommit("PUT", key, val, why)) return err(why);
        cache_.put(key, val);                            // write-through, after commit
        return ok();
    }

    Msg doDel(const std::string& key) {
        stats_.dels++;
        std::string why;
        if (!twoPhaseCommit("DEL", key, "", why)) return err(why);
        cache_.invalidate(key);
        return ok();
    }

    Msg doJoin(const std::string& id, const std::string& host, int port) {
        NodeInfo n{id, host, port, true};
        ring_.addNode(n);
        cache_.clear();                                  // ownership changed
        size_t moved = rebalance();
        std::cerr << "coord: JOIN " << id << " -> " << moved << " keys migrated\n";
        return ok("joined=" + id + " keys_migrated=" + std::to_string(moved));
    }

    Msg doLeave(const std::string& id) {
        // Drain first: while the node is still reachable, push its keys to the
        // replicas that will own them once it is gone.
        size_t moved = rebalanceExcluding(id);
        ring_.removeNode(id);
        cache_.clear();
        std::cerr << "coord: LEAVE " << id << " -> " << moved << " keys migrated\n";
        return ok("left=" + id + " keys_migrated=" + std::to_string(moved));
    }

    // Pull every key from every live node, recompute its replica set, and push
    // it wherever it is missing.  Simple and obviously correct; the number that
    // matters is how *few* keys move, which is the consistent-hashing payoff.
    size_t rebalance(const std::string& exclude = "") {
        stats_.rebalances++;
        struct KV { std::string k, v; };
        std::vector<KV> all;
        std::map<std::string, std::vector<std::string>> present;   // key -> node ids holding it

        for (auto& n : ring_.allNodes()) {
            if (!n.alive || n.id == exclude) continue;
            Msg req; req.verb = "RANGE"; req.a1 = "0"; req.a2 = "18446744073709551615";
            Msg resp;
            if (!callNode(n, req, resp) || resp.verb != "OK") continue;
            const std::string& p = resp.payload;
            size_t i = 0;
            while (i < p.size()) {
                auto readField = [&](std::string& out) -> bool {
                    size_t z = p.find('\0', i); if (z == std::string::npos) return false;
                    size_t len = std::strtoull(p.substr(i, z - i).c_str(), nullptr, 10);
                    i = z + 1;
                    if (i + len > p.size()) return false;
                    out = p.substr(i, len);
                    i += len;
                    if (i >= p.size() || p[i] != '\0') return false;
                    ++i;
                    return true;
                };
                std::string k, v;
                if (!readField(k) || !readField(v)) break;
                if (!present.count(k)) all.push_back({k, v});
                present[k].push_back(n.id);
            }
        }

        size_t moved = 0;
        for (auto& kv : all) {
            auto want = ring_.replicasFor(kv.k, rf_, /*only_alive=*/true);
            auto& have = present[kv.k];
            for (auto& w : want) {
                if (w.id == exclude) continue;
                bool has = false;
                for (auto& h : have) if (h == w.id) { has = true; break; }
                if (has) continue;
                Msg req; req.verb = "INGEST"; req.a1 = kv.k; req.payload = kv.v;
                Msg resp;
                if (callNode(w, req, resp) && resp.verb == "OK") { ++moved; stats_.keys_migrated++; }
            }
        }
        return moved;
    }
    size_t rebalanceExcluding(const std::string& id) { return rebalance(id); }

    Msg doRing() {
        std::ostringstream os;
        os << "rf=" << rf_ << " vnodes_total=" << ring_.ringSize() << "\n";
        for (auto& n : ring_.allNodes())
            os << "  " << n.id << " " << n.host << ":" << n.port
               << (n.alive ? " ALIVE" : " DOWN") << "\n";
        os << "load distribution over 10000 probe keys (primary replica):\n";
        for (auto& [id, c] : ring_.loadDistribution(10000))
            os << "  " << id << " " << c << " (" << (c / 100.0) << "%)\n";
        return ok(os.str());
    }

    Msg doStat() {
        auto cs = cache_.stats();
        double hr = (cs.hits + cs.misses) ? (100.0 * static_cast<double>(cs.hits) / static_cast<double>(cs.hits + cs.misses)) : 0.0;
        char b[768];
        std::snprintf(b, sizeof(b),
            "gets=%llu puts=%llu dels=%llu committed=%llu aborted=%llu "
            "unavailable=%llu read_fallbacks=%llu failovers=%llu rebalances=%llu keys_migrated=%llu "
            "cache_size=%zu/%zu cache_hits=%llu cache_misses=%llu hit_rate=%.1f%% evictions=%llu",
            (unsigned long long)stats_.gets.load(), (unsigned long long)stats_.puts.load(),
            (unsigned long long)stats_.dels.load(), (unsigned long long)stats_.tx_committed.load(),
            (unsigned long long)stats_.tx_aborted.load(), (unsigned long long)stats_.unavailable.load(),
            (unsigned long long)stats_.read_fallbacks.load(), (unsigned long long)stats_.failovers.load(),
            (unsigned long long)stats_.rebalances.load(), (unsigned long long)stats_.keys_migrated.load(),
            cs.size, cs.cap, (unsigned long long)cs.hits, (unsigned long long)cs.misses, hr,
            (unsigned long long)cs.evictions);
        return ok(b);
    }

    void clientLoop(int fd) {
        while (g_running) {
            Msg m;
            if (!recvMsg(fd, m)) break;
            Msg r;
            if      (m.verb == "GET")   r = doGet(m.a1);
            else if (m.verb == "PUT")   r = doPut(m.a1, m.payload);
            else if (m.verb == "DEL")   r = doDel(m.a1);
            else if (m.verb == "STAT")  r = doStat();
            else if (m.verb == "RING")  r = doRing();
            else if (m.verb == "JOIN")  r = doJoin(m.a1, m.a2, std::stoi(m.a3));
            else if (m.verb == "LEAVE") r = doLeave(m.a1);
            else if (m.verb == "REBALANCE") r = ok("keys_migrated=" + std::to_string(rebalance()));
            else r = err("unknown_verb");
            if (!sendMsg(fd, r)) break;
        }
        ::close(fd);
    }

    // ---- failure detection -------------------------------------------------
    // Phi-accrual would be better; consecutive-miss counting is what almost
    // every teaching system uses and it is easy to reason about. The tradeoff
    // to state in an interview: hb_ms * hb_misses is your detection latency,
    // and lowering it trades false positives against slower failover.
    void heartbeatLoop() {
        std::unordered_map<std::string, int> misses;
        while (g_running) {
            std::this_thread::sleep_for(std::chrono::milliseconds(hb_ms_));
            for (auto& n : ring_.allNodes()) {
                Msg req; req.verb = "PING";
                Msg resp;
                bool up = callNode(n, req, resp) && resp.verb == "PONG";
                if (up) {
                    if (!n.alive) {
                        ring_.setAlive(n.id, true);
                        misses[n.id] = 0;
                        cache_.clear();
                        std::cerr << "coord: node " << n.id << " RECOVERED, re-replicating\n";
                        rebalance();
                    }
                    misses[n.id] = 0;
                } else if (n.alive) {
                    if (++misses[n.id] >= hb_misses_) {
                        ring_.setAlive(n.id, false);
                        stats_.failovers++;
                        cache_.clear();
                        std::cerr << "coord: node " << n.id << " marked DOWN after "
                                  << misses[n.id] << " missed heartbeats; re-replicating\n";
                        rebalance();
                    }
                }
            }
        }
    }

    int         port_, rf_;
    HashRing    ring_;
    LruCache    cache_;
    int         hb_ms_, hb_misses_;
    int         conn_timeout_ms_ = 500;
    int         listen_fd_ = -1;
    std::atomic<uint64_t> next_txid_{1};
    CoordStats  stats_;
    std::thread hb_thread_;
};

} // namespace

int main(int argc, char** argv) {
    int port = 7000, rf = 2, vnodes = 128, hb_ms = 400, hb_misses = 3;
    size_t cache = 10000;
    std::vector<NodeInfo> nodes;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() { return (i + 1 < argc) ? std::string(argv[++i]) : std::string(); };
        if      (a == "--port")      port = std::stoi(next());
        else if (a == "--rf")        rf = std::stoi(next());
        else if (a == "--vnodes")    vnodes = std::stoi(next());
        else if (a == "--cache")     cache = static_cast<size_t>(std::stoul(next()));
        else if (a == "--hb-ms")     hb_ms = std::stoi(next());
        else if (a == "--hb-misses") hb_misses = std::stoi(next());
        else if (a == "--node") {                     // --node n1:127.0.0.1:7101
            std::string spec = next();
            size_t c1 = spec.find(':'), c2 = spec.rfind(':');
            nodes.push_back({spec.substr(0, c1), spec.substr(c1 + 1, c2 - c1 - 1),
                             std::stoi(spec.substr(c2 + 1)), true});
        } else if (a == "--help") {
            std::cout << "kvcoord --port 7000 --rf 2 --vnodes 128 --cache 10000 "
                         "--hb-ms 400 --hb-misses 3 --node n1:127.0.0.1:7101 ...\n";
            return 0;
        }
    }
    std::signal(SIGINT,  onSignal);
    std::signal(SIGTERM, onSignal);
    std::signal(SIGPIPE, SIG_IGN);

    Coordinator c(port, rf, vnodes, cache, hb_ms, hb_misses);
    for (auto& n : nodes) c.addNode(n);
    if (!c.start()) return 1;
    c.stop();
    return 0;
}
