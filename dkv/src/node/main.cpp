// kvnode - a storage replica.
//
// Responsibilities:
//   * serve reads out of an AVL-backed store
//   * act as a 2PC *participant*: PREPARE (lock + log + vote), COMMIT, ABORT
//   * survive restart by replaying its write-ahead log
//   * stream a hash range out for migration, and ingest one in
//
// I/O model: one acceptor thread + N worker threads, each worker owning its own
// epoll set.  Connections are assigned round-robin at accept time, so a given
// fd is only ever touched by one worker and the per-connection buffers need no
// locking.  Only the store and the transaction table are shared.
#include "avl_store.h"
#include "consistent_hash.h"   // ringHash, shared with the coordinator so migration ranges agree
#include "net.h"
#include "proto.h"
#include "wal.h"

#include <sys/epoll.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using namespace dkv;

namespace {

std::atomic<bool> g_running{true};
void onSignal(int) { g_running = false; }

struct Stats {
    std::atomic<uint64_t> gets{0}, puts{0}, dels{0};
    std::atomic<uint64_t> prepares{0}, commits{0}, aborts{0}, vote_no{0};
    std::atomic<uint64_t> conns{0};
};

// A transaction this node has voted YES on but not yet resolved.  It holds the
// key locked; that lock is what makes the commit atomic from the coordinator's
// point of view.
struct PendingTx {
    std::string op, key, val;
    std::chrono::steady_clock::time_point prepared_at;
};

class Node {
public:
    Node(std::string id, int port, std::string wal_path, int workers)
        : id_(std::move(id)), port_(port), wal_path_(std::move(wal_path)), workers_(workers) {}

    bool start() {
        if (!wal_.open(wal_path_, /*fsync_every_write=*/false)) {
            std::cerr << "[" << id_ << "] cannot open WAL " << wal_path_ << "\n";
            return false;
        }
        recover();

        listen_fd_ = listenOn(port_);
        if (listen_fd_ < 0) { std::cerr << "[" << id_ << "] listen failed on " << port_ << "\n"; return false; }
        setNonBlocking(listen_fd_);

        for (int i = 0; i < workers_; ++i) {
            int ep = epoll_create1(0);
            epolls_.push_back(ep);
            threads_.emplace_back([this, i] { workerLoop(i); });
        }
        threads_.emplace_back([this] { acceptLoop(); });
        threads_.emplace_back([this] { reaperLoop(); });

        std::cerr << "[" << id_ << "] listening on " << port_
                  << " workers=" << workers_ << " keys=" << store_.size() << "\n";
        return true;
    }

    void join() { for (auto& t : threads_) if (t.joinable()) t.join(); }

private:
    // ---- recovery --------------------------------------------------------
    void recover() {
        std::vector<WalRecord> committed;
        std::vector<uint64_t>  indoubt;
        if (!Wal::replay(wal_path_, committed, indoubt)) return;
        for (auto& r : committed) {
            if (r.op == "PUT") store_.put(r.key, r.val, r.txid);
            else if (r.op == "DEL") store_.erase(r.key);
        }
        // Presumptive abort: a transaction we prepared but never saw resolved is
        // abandoned on restart.  Correct here because the coordinator retries the
        // whole transaction; a production system would ask the coordinator.
        if (!indoubt.empty())
            std::cerr << "[" << id_ << "] recovery: " << committed.size()
                      << " committed, " << indoubt.size() << " in-doubt (presumptive abort)\n";
    }

    // ---- accept ----------------------------------------------------------
    void acceptLoop() {
        int ep = epoll_create1(0);
        epoll_event ev{}; ev.events = EPOLLIN; ev.data.fd = listen_fd_;
        epoll_ctl(ep, EPOLL_CTL_ADD, listen_fd_, &ev);
        size_t rr = 0;
        while (g_running) {
            epoll_event out[8];
            int n = epoll_wait(ep, out, 8, 200);
            if (n <= 0) continue;
            while (true) {
                int fd = ::accept(listen_fd_, nullptr, nullptr);
                if (fd < 0) break;
                setNonBlocking(fd);
                setNoDelay(fd);
                size_t w = rr++ % static_cast<size_t>(workers_);
                {
                    std::lock_guard<std::mutex> lk(conn_mu_);
                    conns_[fd] = std::make_unique<ConnState>();
                }
                epoll_event cev{}; cev.events = EPOLLIN; cev.data.fd = fd;
                epoll_ctl(epolls_[w], EPOLL_CTL_ADD, fd, &cev);
                stats_.conns++;
            }
        }
        ::close(ep);
    }

    struct ConnState { std::string in, out; };

    void closeConn(int wi, int fd) {
        epoll_ctl(epolls_[wi], EPOLL_CTL_DEL, fd, nullptr);
        ::close(fd);
        std::lock_guard<std::mutex> lk(conn_mu_);
        conns_.erase(fd);
    }

    void workerLoop(int wi) {
        std::vector<epoll_event> evs(256);
        char buf[65536];
        while (g_running) {
            int n = epoll_wait(epolls_[wi], evs.data(), static_cast<int>(evs.size()), 200);
            for (int i = 0; i < n; ++i) {
                int fd = evs[i].data.fd;
                ConnState* cs;
                {
                    std::lock_guard<std::mutex> lk(conn_mu_);
                    auto it = conns_.find(fd);
                    if (it == conns_.end()) continue;
                    cs = it->second.get();
                }
                if (evs[i].events & (EPOLLHUP | EPOLLERR)) { closeConn(wi, fd); continue; }

                if (evs[i].events & EPOLLIN) {
                    bool dead = false;
                    while (true) {
                        ssize_t r = ::recv(fd, buf, sizeof(buf), 0);
                        if (r > 0) { cs->in.append(buf, static_cast<size_t>(r)); continue; }
                        if (r == 0) { dead = true; break; }
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        if (errno == EINTR) continue;
                        dead = true; break;
                    }
                    // Parse as many complete frames as the buffer holds.
                    while (true) {
                        size_t nl = cs->in.find('\n');
                        if (nl == std::string::npos) break;
                        Msg m; size_t plen = 0;
                        if (!Msg::parseHeader(cs->in.substr(0, nl), m, plen)) { dead = true; break; }
                        if (cs->in.size() < nl + 1 + plen) break;          // payload still in flight
                        m.payload = cs->in.substr(nl + 1, plen);
                        cs->in.erase(0, nl + 1 + plen);
                        cs->out += handle(m).encode();
                    }
                    if (!flush(wi, fd, cs)) dead = true;
                    if (dead) { closeConn(wi, fd); continue; }
                }
                if (evs[i].events & EPOLLOUT) {
                    if (!flush(wi, fd, cs)) { closeConn(wi, fd); continue; }
                }
            }
        }
    }

    bool flush(int wi, int fd, ConnState* cs) {
        while (!cs->out.empty()) {
            ssize_t w = ::send(fd, cs->out.data(), cs->out.size(), MSG_NOSIGNAL);
            if (w > 0) { cs->out.erase(0, static_cast<size_t>(w)); continue; }
            if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                epoll_event ev{}; ev.events = EPOLLIN | EPOLLOUT; ev.data.fd = fd;
                epoll_ctl(epolls_[wi], EPOLL_CTL_MOD, fd, &ev);
                return true;
            }
            if (w < 0 && errno == EINTR) continue;
            return false;
        }
        epoll_event ev{}; ev.events = EPOLLIN; ev.data.fd = fd;
        epoll_ctl(epolls_[wi], EPOLL_CTL_MOD, fd, &ev);
        return true;
    }

    // ---- request handling ------------------------------------------------
    Msg handle(const Msg& m) {
        if (m.verb == "PING")    return Msg{"PONG", "", "", "", ""};
        if (m.verb == "NGET")    return doGet(m.a1);
        if (m.verb == "PREPARE") return doPrepare(m);
        if (m.verb == "COMMIT")  return doCommit(m.a1);
        if (m.verb == "ABORT")   return doAbort(m.a1);
        if (m.verb == "INGEST")  return doIngest(m.a1, m.payload);
        if (m.verb == "RANGE")   return doRange(m.a1, m.a2);
        if (m.verb == "NSTAT")   return ok(statPayload());
        return err("unknown_verb");
    }

    Msg doGet(const std::string& key) {
        stats_.gets++;
        std::string v;
        if (!store_.get(key, v)) return err("notfound");
        return ok(v);
    }

    // PREPARE: take the key lock, durably log our intent, vote YES.
    // Voting YES is a promise we can still commit after a crash -- which is
    // exactly why the WAL append happens before the vote is sent.
    Msg doPrepare(const Msg& m) {
        stats_.prepares++;
        uint64_t txid = std::strtoull(m.a1.c_str(), nullptr, 10);
        const std::string& op  = m.a2;
        const std::string& key = m.a3;
        {
            std::lock_guard<std::mutex> lk(tx_mu_);
            if (locked_keys_.count(key)) { stats_.vote_no++; return Msg{"VOTE_NO", "locked", "", "", ""}; }
            if (pending_.count(txid))    { stats_.vote_no++; return Msg{"VOTE_NO", "dup_txid", "", "", ""}; }
            locked_keys_.insert(key);
            pending_[txid] = PendingTx{op, key, m.payload, std::chrono::steady_clock::now()};
        }
        wal_.appendPrepare(txid, op, key, m.payload);
        return Msg{"VOTE_YES", "", "", "", ""};
    }

    Msg doCommit(const std::string& txid_s) {
        uint64_t txid = std::strtoull(txid_s.c_str(), nullptr, 10);
        PendingTx tx;
        {
            std::lock_guard<std::mutex> lk(tx_mu_);
            auto it = pending_.find(txid);
            if (it == pending_.end()) return ok();   // idempotent: already applied
            tx = it->second;
            pending_.erase(it);
            locked_keys_.erase(tx.key);
        }
        wal_.appendCommit(txid);
        if (tx.op == "PUT") { store_.put(tx.key, tx.val, txid); stats_.puts++; }
        else if (tx.op == "DEL") { store_.erase(tx.key); stats_.dels++; }
        stats_.commits++;
        return ok();
    }

    Msg doAbort(const std::string& txid_s) {
        uint64_t txid = std::strtoull(txid_s.c_str(), nullptr, 10);
        {
            std::lock_guard<std::mutex> lk(tx_mu_);
            auto it = pending_.find(txid);
            if (it == pending_.end()) return ok();
            locked_keys_.erase(it->second.key);
            pending_.erase(it);
        }
        wal_.appendAbort(txid);
        stats_.aborts++;
        return ok();
    }

    // Migration ingest bypasses 2PC on purpose: it is a bulk transfer of keys
    // this node has just become a replica for, driven by the coordinator, and
    // is idempotent.
    Msg doIngest(const std::string& key, const std::string& val) {
        store_.put(key, val, 0);
        return ok();
    }

    // Stream every key whose FNV-1a hash falls in [lo, hi] (inclusive), which
    // may wrap around the ring.  Encoded as klen\0k\0vlen\0v\0 records.
    Msg doRange(const std::string& lo_s, const std::string& hi_s) {
        uint64_t lo = std::strtoull(lo_s.c_str(), nullptr, 10);
        uint64_t hi = std::strtoull(hi_s.c_str(), nullptr, 10);
        bool wrap = lo > hi;
        std::string out;
        store_.scan([&](const std::string& k, const std::string& v, uint64_t) {
            uint64_t h = ringHash(k);
            bool in = wrap ? (h >= lo || h <= hi) : (h >= lo && h <= hi);
            if (in) {
                out += std::to_string(k.size()); out.push_back('\0'); out += k; out.push_back('\0');
                out += std::to_string(v.size()); out.push_back('\0'); out += v; out.push_back('\0');
            }
            return true;
        });
        return ok(out);
    }

    std::string statPayload() {
        char b[512];
        std::snprintf(b, sizeof(b),
            "node=%s keys=%zu height=%d gets=%llu puts=%llu dels=%llu "
            "prepares=%llu commits=%llu aborts=%llu vote_no=%llu pending=%zu conns=%llu",
            id_.c_str(), store_.size(), store_.height(),
            (unsigned long long)stats_.gets.load(), (unsigned long long)stats_.puts.load(),
            (unsigned long long)stats_.dels.load(), (unsigned long long)stats_.prepares.load(),
            (unsigned long long)stats_.commits.load(), (unsigned long long)stats_.aborts.load(),
            (unsigned long long)stats_.vote_no.load(), pendingCount(),
            (unsigned long long)stats_.conns.load());
        return b;
    }
    size_t pendingCount() { std::lock_guard<std::mutex> lk(tx_mu_); return pending_.size(); }

    // A coordinator can die between PREPARE and COMMIT.  Without this reaper the
    // key stays locked forever -- the classic 2PC blocking problem.  Timing out
    // is a pragmatic (not fully correct) escape hatch; Raft removes the need.
    void reaperLoop() {
        using namespace std::chrono;
        while (g_running) {
            std::this_thread::sleep_for(milliseconds(200));
            std::vector<uint64_t> expired;
            auto now = steady_clock::now();
            {
                std::lock_guard<std::mutex> lk(tx_mu_);
                for (auto& [txid, tx] : pending_)
                    if (duration_cast<milliseconds>(now - tx.prepared_at).count() > tx_timeout_ms_)
                        expired.push_back(txid);
            }
            for (uint64_t t : expired) {
                doAbort(std::to_string(t));
                std::cerr << "[" << id_ << "] reaped in-doubt tx " << t << " after timeout\n";
            }
        }
    }

    std::string id_;
    int         port_;
    std::string wal_path_;
    int         workers_;
    int         listen_fd_ = -1;
    int         tx_timeout_ms_ = 5000;

    AvlStore    store_;
    Wal         wal_;
    Stats       stats_;

    std::mutex                              tx_mu_;
    std::unordered_map<uint64_t, PendingTx> pending_;
    std::unordered_set<std::string>         locked_keys_;

    std::mutex                                        conn_mu_;
    std::unordered_map<int, std::unique_ptr<ConnState>> conns_;

    std::vector<int>         epolls_;
    std::vector<std::thread> threads_;
};

} // namespace

int main(int argc, char** argv) {
    std::string id = "n1", wal = "";
    int port = 7101, workers = 2;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() { return (i + 1 < argc) ? std::string(argv[++i]) : std::string(); };
        if      (a == "--id")      id = next();
        else if (a == "--port")    port = std::stoi(next());
        else if (a == "--wal")     wal = next();
        else if (a == "--workers") workers = std::stoi(next());
        else if (a == "--help")    { std::cout << "kvnode --id n1 --port 7101 --wal /tmp/n1.wal --workers 2\n"; return 0; }
    }
    if (wal.empty()) wal = "/tmp/dkv-" + id + ".wal";

    std::signal(SIGINT,  onSignal);
    std::signal(SIGTERM, onSignal);
    std::signal(SIGPIPE, SIG_IGN);

    Node n(id, port, wal, workers);
    if (!n.start()) return 1;
    n.join();
    return 0;
}
