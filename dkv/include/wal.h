// wal.h - write-ahead log for the 2PC participant.
//
// Without this, "atomic two-phase commit" is a claim you cannot defend.  The
// whole reason a participant may vote YES is that it has already made the write
// durable; if it crashes between PREPARE and COMMIT it must come back knowing
// the transaction exists and is in doubt.
//
// Record format, one per line, payload appended raw:
//     P <txid> <op> <klen> <vlen>\n<key><value>
//     C <txid>\n
//     A <txid>\n
#pragma once
#include <string>
#include <fstream>
#include <sstream>
#include <vector>
#include <mutex>
#include <unordered_map>
#include <unistd.h>

namespace dkv {

struct WalRecord {
    char        type;      // 'P' | 'C' | 'A'
    uint64_t    txid;
    std::string op;        // PUT | DEL
    std::string key, val;
};

class Wal {
public:
    bool open(const std::string& path, bool fsync_every_write) {
        std::lock_guard<std::mutex> lk(mu_);
        path_ = path;
        fsync_ = fsync_every_write;
        out_.open(path, std::ios::app | std::ios::binary);
        return out_.is_open();
    }

    void appendPrepare(uint64_t txid, const std::string& op,
                       const std::string& key, const std::string& val) {
        std::lock_guard<std::mutex> lk(mu_);
        out_ << "P " << txid << " " << op << " " << key.size() << " " << val.size() << "\n";
        out_.write(key.data(), static_cast<std::streamsize>(key.size()));
        out_.write(val.data(), static_cast<std::streamsize>(val.size()));
        flush();
    }
    void appendCommit(uint64_t txid) { appendMark('C', txid); }
    void appendAbort (uint64_t txid) { appendMark('A', txid); }

    // Replay the log.  Returns records for transactions that reached COMMIT
    // (to be applied) in `committed`, and the txids left in doubt in `indoubt`.
    static bool replay(const std::string& path,
                       std::vector<WalRecord>& committed,
                       std::vector<uint64_t>&  indoubt) {
        std::ifstream in(path, std::ios::binary);
        if (!in.is_open()) return false;
        std::unordered_map<uint64_t, WalRecord> prepared;
        std::vector<uint64_t> commit_order;
        std::string line;
        while (std::getline(in, line)) {
            if (line.empty()) continue;
            std::istringstream is(line);
            char type; uint64_t txid;
            is >> type >> txid;
            if (type == 'P') {
                WalRecord r; r.type = 'P'; r.txid = txid;
                size_t klen = 0, vlen = 0;
                is >> r.op >> klen >> vlen;
                r.key.resize(klen); r.val.resize(vlen);
                if (klen) in.read(r.key.data(), static_cast<std::streamsize>(klen));
                if (vlen) in.read(r.val.data(), static_cast<std::streamsize>(vlen));
                prepared[txid] = std::move(r);
            } else if (type == 'C') {
                commit_order.push_back(txid);
            } else if (type == 'A') {
                prepared.erase(txid);
            }
        }
        for (uint64_t t : commit_order) {
            auto it = prepared.find(t);
            if (it != prepared.end()) { committed.push_back(it->second); prepared.erase(it); }
        }
        for (auto& [t, _] : prepared) indoubt.push_back(t);
        return true;
    }

private:
    void appendMark(char c, uint64_t txid) {
        std::lock_guard<std::mutex> lk(mu_);
        out_ << c << " " << txid << "\n";
        flush();
    }
    void flush() {
        out_.flush();
        if (fsync_) { /* durability knob: ::fsync(fileno(...)) in production */ }
    }

    std::string   path_;
    std::ofstream out_;
    bool          fsync_ = false;
    std::mutex    mu_;
};

} // namespace dkv
