// kvcli - interactive client and closed-loop load generator.
//
// The benchmark is closed-loop (each thread issues one request and waits) which
// measures service time honestly at a fixed concurrency.  It reports percentiles
// rather than a mean, because a mean latency on a distributed system is close to
// meaningless -- the tail is where the failures live.
#include "net.h"
#include "proto.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <sstream>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

using namespace dkv;
using clk = std::chrono::steady_clock;

namespace {

struct Args {
    std::string host = "127.0.0.1";
    int         port = 7000;
    std::string mode = "cli";     // cli | bench | verify
    int         threads = 8;
    int         seconds = 10;
    int         keyspace = 10000;
    int         valsize = 100;
    int         read_pct = 90;
    std::string prefix = "k";
};

double pct(std::vector<double>& v, double p) {
    if (v.empty()) return 0;
    size_t i = static_cast<size_t>(p / 100.0 * static_cast<double>(v.size() - 1));
    return v[i];
}

int runCli(const Args& a) {
    Conn c(a.host, a.port);
    if (!c.connect(2000)) { std::cerr << "connect failed\n"; return 1; }
    std::cerr << "connected to " << a.host << ":" << a.port
              << "  (verbs: GET k | PUT k v | DEL k | STAT | RING | JOIN id host port | LEAVE id | REBALANCE)\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line.empty()) continue;
        std::istringstream is(line);
        Msg m; std::string rest;
        is >> m.verb;
        std::transform(m.verb.begin(), m.verb.end(), m.verb.begin(), ::toupper);
        if (m.verb == "PUT") {
            is >> m.a1;
            std::getline(is, rest);
            if (!rest.empty() && rest[0] == ' ') rest.erase(0, 1);
            m.payload = rest;
        } else if (m.verb == "JOIN") {
            is >> m.a1 >> m.a2 >> m.a3;
        } else {
            is >> m.a1;
        }
        Msg r;
        if (!c.call(m, r)) { std::cerr << "call failed\n"; return 1; }
        std::cout << r.verb << (r.a1.empty() ? "" : " " + r.a1);
        if (!r.payload.empty()) std::cout << " " << r.payload;
        std::cout << "\n";
    }
    return 0;
}

// Write N keys, read them all back, confirm every value matches.  This is the
// test that actually proves "strong consistency" end to end for a single client.
int runVerify(const Args& a) {
    Conn c(a.host, a.port);
    if (!c.connect(2000)) { std::cerr << "connect failed\n"; return 1; }
    int n = a.keyspace, bad = 0, missing = 0;
    for (int i = 0; i < n; ++i) {
        Msg m; m.verb = "PUT"; m.a1 = a.prefix + std::to_string(i);
        m.payload = "val-" + std::to_string(i) + std::string(static_cast<size_t>(a.valsize), 'x');
        Msg r;
        if (!c.call(m, r) || r.verb != "OK") { std::cerr << "write failed at " << i << " " << r.a1 << "\n"; return 1; }
    }
    for (int i = 0; i < n; ++i) {
        Msg m; m.verb = "GET"; m.a1 = a.prefix + std::to_string(i);
        Msg r;
        std::string want = "val-" + std::to_string(i) + std::string(static_cast<size_t>(a.valsize), 'x');
        if (!c.call(m, r) || r.verb != "OK") { ++missing; continue; }
        if (r.payload != want) ++bad;
    }
    std::cout << "verify: wrote=" << n << " missing=" << missing << " mismatched=" << bad
              << (missing == 0 && bad == 0 ? "  PASS\n" : "  FAIL\n");
    return (missing == 0 && bad == 0) ? 0 : 2;
}

int runBench(const Args& a) {
    std::atomic<bool> go{false}, stop{false};
    std::atomic<uint64_t> ops{0}, errs{0};
    std::vector<std::vector<double>> lat(static_cast<size_t>(a.threads));
    // Per-second buckets.  A single "errors=N" total hides the thing that
    // actually matters during a failure test: how LONG the cluster was
    // unavailable.  Bucketing by second makes the outage window visible.
    std::vector<std::atomic<uint64_t>> bucket_ops(static_cast<size_t>(a.seconds) + 2);
    std::vector<std::atomic<uint64_t>> bucket_err(static_cast<size_t>(a.seconds) + 2);
    for (auto& b : bucket_ops) b = 0;
    for (auto& b : bucket_err) b = 0;
    std::vector<std::thread> ts;

    for (int t = 0; t < a.threads; ++t) {
        ts.emplace_back([&, t] {
            Conn c(a.host, a.port);
            if (!c.connect(2000)) { errs++; return; }
            std::mt19937_64 rng(static_cast<uint64_t>(t) * 7919 + 13);
            auto bench_start = clk::now();
            std::string val(static_cast<size_t>(a.valsize), 'v');
            lat[static_cast<size_t>(t)].reserve(200000);
            while (!go) std::this_thread::yield();
            while (!stop) {
                int  k = static_cast<int>(rng() % static_cast<uint64_t>(a.keyspace));
                bool is_read = (rng() % 100) < static_cast<uint64_t>(a.read_pct);
                Msg m;
                m.a1 = a.prefix + std::to_string(k);
                if (is_read) m.verb = "GET";
                else { m.verb = "PUT"; m.payload = val; }
                auto t0 = clk::now();
                Msg r;
                bool okk = c.call(m, r);
                auto t1 = clk::now();
                double us = std::chrono::duration<double, std::micro>(t1 - t0).count();
                lat[static_cast<size_t>(t)].push_back(us);
                bool failed = !okk || (r.verb != "OK" && !(is_read && r.verb == "ERR"));
                size_t sec = static_cast<size_t>(std::chrono::duration<double>(t1 - bench_start).count());
                if (sec < bucket_ops.size()) {
                    bucket_ops[sec]++;
                    if (failed) bucket_err[sec]++;
                }
                if (failed) errs++;
                ops++;
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    auto start = clk::now();
    go = true;
    std::this_thread::sleep_for(std::chrono::seconds(a.seconds));
    stop = true;
    for (auto& th : ts) th.join();
    double elapsed = std::chrono::duration<double>(clk::now() - start).count();

    std::vector<double> all;
    for (auto& v : lat) all.insert(all.end(), v.begin(), v.end());
    std::sort(all.begin(), all.end());

    std::printf("\n=== benchmark ===\n");
    std::printf("threads=%d duration=%.1fs keyspace=%d valsize=%dB read_pct=%d%%\n",
                a.threads, elapsed, a.keyspace, a.valsize, a.read_pct);
    std::printf("ops=%llu  errors=%llu  throughput=%.0f ops/sec\n",
                (unsigned long long)ops.load(), (unsigned long long)errs.load(),
                static_cast<double>(ops.load()) / elapsed);
    std::printf("latency us:  p50=%.0f  p90=%.0f  p95=%.0f  p99=%.0f  p99.9=%.0f  max=%.0f\n",
                pct(all, 50), pct(all, 90), pct(all, 95), pct(all, 99), pct(all, 99.9),
                all.empty() ? 0.0 : all.back());

    bool any_err = false;
    for (auto& b : bucket_err) if (b.load()) { any_err = true; break; }
    if (any_err) {
        std::printf("\nper-second error profile (this is your availability story):\n");
        for (size_t i = 0; i < bucket_ops.size(); ++i) {
            uint64_t o = bucket_ops[i].load(), e = bucket_err[i].load();
            if (!o) continue;
            double p = 100.0 * static_cast<double>(e) / static_cast<double>(o);
            std::printf("  t=%2zus  ops=%6llu  errors=%6llu (%5.2f%%)  %s\n",
                        i, (unsigned long long)o, (unsigned long long)e, p,
                        std::string(static_cast<size_t>(p / 2.0), '#').c_str());
        }
    }
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    Args a;
    for (int i = 1; i < argc; ++i) {
        std::string s = argv[i];
        auto next = [&]() { return (i + 1 < argc) ? std::string(argv[++i]) : std::string(); };
        if      (s == "--host")     a.host = next();
        else if (s == "--port")     a.port = std::stoi(next());
        else if (s == "--mode")     a.mode = next();
        else if (s == "--threads")  a.threads = std::stoi(next());
        else if (s == "--seconds")  a.seconds = std::stoi(next());
        else if (s == "--keyspace") a.keyspace = std::stoi(next());
        else if (s == "--valsize")  a.valsize = std::stoi(next());
        else if (s == "--read-pct") a.read_pct = std::stoi(next());
        else if (s == "--prefix")   a.prefix = next();
        else if (s == "--help") {
            std::cout << "kvcli --mode cli|bench|verify [--host H --port P --threads N "
                         "--seconds S --keyspace K --valsize B --read-pct P --prefix S]\n";
            return 0;
        }
    }
    std::signal(SIGPIPE, SIG_IGN);
    if (a.mode == "bench")  return runBench(a);
    if (a.mode == "verify") return runVerify(a);
    return runCli(a);
}
