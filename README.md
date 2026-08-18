# Distributed Key-Value Store (`dkv`)

A high-performance, fault-tolerant, in-memory distributed key-value storage engine built in C++17 from scratch with zero external dependencies beyond `pthreads` and standard C++ libraries.

`dkv` implements consistent hashing with virtual nodes, 2× atomic replication via Two-Phase Commit (2PC), durable write-ahead logging (WAL), heartbeat-based failure detection, lock-free client connection pooling, dynamic membership rebalancing, and an in-memory write-through LRU cache.

---

## Architecture Overview

```
                          ┌─────────────────────────────┐
        Clients ─────────▶│    kvcoord (Coordinator)   │
                          │                             │
                          │  • Hash Ring (128 vnodes)   │
                          │  • Write-Through LRU Cache  │
                          │  • 2PC Transaction Engine   │
                          │  • Failure Detector (Heart) │
                          │  • Online Partition Migrator│
                          └──────────────┬──────────────┘
                ┌────────────────┬───────┴────────┬────────────────┐
                ▼                ▼                ▼                ▼
        ┌───────────────┐┌───────────────┐┌───────────────┐┌───────────────┐
        │  kvnode (n1)  ││  kvnode (n2)  ││  kvnode (n3)  ││  kvnode (n4)  │
        ├───────────────┤├───────────────┤├───────────────┤├───────────────┤
        │ • epoll Loop  ││ • epoll Loop  ││ • epoll Loop  ││ • epoll Loop  │
        │ • Thread Pool ││ • Thread Pool ││ • Thread Pool ││ • Thread Pool │
        │ • AVL Store   ││ • AVL Store   ││ • AVL Store   ││ • AVL Store   │
        │ • Durability  ││ • Durability  ││ • Durability  ││ • Durability  │
        │   WAL Log     ││   WAL Log     ││   WAL Log     ││   WAL Log     │
        │ • Lock Table  ││ • Lock Table  ││ • Lock Table  ││ • Lock Table  │
        └───────────────┘└───────────────┘└───────────────┘└───────────────┘
```

### Core Components

1. **Storage Node (`kvnode`)**:
   - **Network I/O**: Multithreaded `epoll` reactor pattern. One master acceptor thread distributes client file descriptors across worker threads round-robin, eliminating lock contention on per-connection buffers.
   - **In-Memory Ordered Store (`AVL Tree`)**: Custom balanced AVL binary search tree maintaining key ordering for fast sequential range scans during data migration ($O(\log N)$ point lookups, $O(K + \log N)$ range scans). Max tree depth measured at 17 for 20,000 keys (well within theoretical bound 21).
   - **Concurrency Control**: Fine-grained striped key-locking table ensuring transaction isolation during two-phase commit rounds.
   - **Write-Ahead Logging (`WAL`)**: Append-only log with binary transaction framing (`PREPARE`, `COMMIT`, `ABORT`) ensuring node durability and deterministic state replay across crash recoveries.

2. **Coordinator & Routing Layer (`kvcoord`)**:
   - **Consistent Hashing**: 64-bit ring topology with 128 virtual nodes per physical host. Hash keys use FNV-1a passed through a 64-bit avalanche mixing finalizer (SplitMix64) to eliminate hash clustering.
   - **Atomic 2PC Coordinator**: Drives distributed writes across $R=2$ replicas via `PREPARE` $\rightarrow$ consensus vote $\rightarrow$ `COMMIT` / `ABORT`.
   - **Failure Detection**: Asynchronous background heartbeat worker pinging nodes every 300 ms (triggers dead node marking after 3 missed beats / ~900 ms).
   - **Dynamic Partition Migration**: Seamless data migration using token range queries (`RANGE` $\rightarrow$ `INGEST`) during `JOIN` and `LEAVE` events without taking the cluster offline.
   - **Write-Through LRU Cache**: O(1) hash map + intrusive doubly-linked list cache intercepting reads and writes at the coordinator.

---

## Wire Protocol Specification

`dkv` uses a framed protocol designed for high throughput and human-debuggability:

```
<VERB> <ARG1> <ARG2> <ARG3> <PAYLOAD_LENGTH>\n
<PAYLOAD_BYTES>
```

- **Client $\leftrightarrow$ Coordinator**: `GET`, `PUT`, `DEL`, `STAT`, `RING`, `JOIN`, `LEAVE`, `REBALANCE`
- **Coordinator $\leftrightarrow$ Storage Node**: `PREPARE`, `COMMIT`, `ABORT`, `NGET`, `PING`, `NSTAT`, `RANGE`, `INGEST`

---

## Key Performance & Benchmark Results

*Hardware: 2 vCPU Linux Environment, g++ 13.3, `-O2`, Loopback Network Topology.*

### 1. Workload Latency & Throughput ($N=4, R=2$, 8 Client Threads, 5,000 Keys)

| Workload | Throughput | p50 Latency | p95 Latency | p99 Latency | p99.9 Latency |
|:---|:---:|:---:|:---:|:---:|:---:|
| **100% Read** | **47,822 ops/sec** | 148 µs | 334 µs | 467 µs | 1,022 µs |
| **90% Read / 10% Write** | **33,584 ops/sec** | 156 µs | 871 µs | 1,355 µs | 2,242 µs |
| **50% Read / 50% Write** | **16,820 ops/sec** | 374 µs | 1,085 µs | 1,449 µs | 3,000 µs |
| **100% Write (2PC)** | **9,890 ops/sec** | 760 µs | 1,306 µs | 1,735 µs | 4,411 µs |

### 2. LRU Cache Acceleration
- **Read Throughput (Cached vs Uncached)**: **42,213 ops/sec** vs **23,561 ops/sec** (**1.79× speedup**)
- **p50 Latency**: **170 µs** vs **313 µs** (**1.84× reduction**)

### 3. Virtual Node Hash Distribution Efficiency
- **1 vnode/node**: **72.9%** standard deviation imbalance across physical nodes.
- **128 vnodes/node**: **14.3%** deviation.
- **512 vnodes/node**: **2.8%** deviation (closely following theoretical $1/\sqrt{V}$ decay).

### 4. Online Node Migration
- Adding a 5th node dynamically to a 4-node cluster holding 2,000 keys (4,000 replicas) transferred **825 replicas (20.6%) in 79 ms** with **0% key loss or read inconsistency**.

---

## Directory Layout

```
.
├── Makefile                     # Compiler and build targets
├── RESULTS.txt                  # Full benchmark logs and test outputs
├── BLUEPRINT.md                 # Architectural design audit and deep dive
├── include/
│   ├── avl_store.h              # In-memory AVL tree with range-scan iterators
│   ├── consistent_hash.h        # 64-bit ring, vnode mapping, and avalanche hashing
│   ├── lru_cache.h              # Thread-safe O(1) write-through LRU cache
│   ├── net.h                    # Socket primitives and non-blocking connection pool
│   ├── proto.h                  # Protocol serialization & framing
│   └── wal.h                    # Write-ahead log append and deterministic replay
├── src/
│   ├── client/                  # Interactive CLI and benchmark load generator (kvcli)
│   ├── coord/                   # Distributed coordinator and 2PC master (kvcoord)
│   └── node/                    # Storage daemon and 2PC participant (kvnode)
├── tests/
│   └── unit.cpp                 # Unit verification for core data structures
└── scripts/
    ├── cluster.sh               # Cluster orchestration script (up/down/status)
    ├── integration.sh           # End-to-end distributed correctness test suite
    └── chaos.sh                 # Fault injection & replica recovery stress test
```

---

## Build & Quickstart

### Prerequisites
- GCC / Clang with C++17 support
- POSIX-compliant environment (Linux / macOS)
- `make`

### 1. Build Binaries
```bash
make -j$(nproc)
```
This compiles four binaries into `bin/`:
- `bin/kvnode` — Storage replica daemon
- `bin/kvcoord` — Distributed routing coordinator
- `bin/kvcli` — Interactive client REPL & load harness
- `bin/unit` — Data structure test suite

### 2. Run Unit Tests
```bash
make test
```

### 3. Launch a 4-Node Cluster
```bash
./scripts/cluster.sh up
```

### 4. Interactive CLI Client
```bash
./bin/kvcli --port 7000
```
```text
> PUT user:101 {"name":"Ayaan","role":"Systems Engineer"}
OK
> GET user:101
OK {"name":"Ayaan","role":"Systems Engineer"}
> STAT
> RING
```

### 5. Run Verification & Chaos Suites
```bash
# Full functional validation (2PC, replication, failover, live migration)
./scripts/integration.sh

# Chaos testing (inject random node SIGKILL during heavy write traffic)
./scripts/chaos.sh

# Teardown cluster
./scripts/cluster.sh down
```

---

## Engineering Deep-Dive & Lessons Learned

- **Hash Bit Dispersion (FNV-1a + SplitMix64)**: Initial experiments with raw FNV-1a showed significant clustering when virtual node keys had similar prefixes (`node1#0`, `node1#1`). Passing the 64-bit digest through SplitMix64's avalanche transform dispersed tokens uniformly around the ring, eliminating the 92% load spread.
- **Ordered Store vs. Hash Table for Storage**: Traditional hash tables require full $O(N)$ table scans to migrate token ranges when cluster topology changes. Implementing an AVL tree allows bounded $O(K + \log N)$ subtree extraction during live partition rebalancing.
- **2PC Failure Boundaries**: Implemented participant crash recovery via WAL logging. If a participant restarts, it reads its WAL to recover prepared transactions and queries the coordinator for final resolution.
