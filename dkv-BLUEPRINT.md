# Distributed Key-Value Store — blueprint, claim audit, and build plan

For Ayaan · project #1 on the System SDE shortlist
Source of the original line: `ARITRA BELEL_1.pdf`, `Mainak Biswas_1.pdf` (CS744)

---

## 0. Read this part first

I built a working version of this system in this session — roughly 2,000 lines
of C++17, four binaries, unit tests, an integration suite and a chaos test —
and then ran it and measured it. Everything below with a number attached is a
number this code actually produced on a 2-vCPU Linux box. `RESULTS.txt` in the
repo has the raw output.

**Treat the repo as a reference implementation, not a submission.** It exists so
you can see exactly what each claim costs to build and what the honest numbers
look like. Read it, understand it, then write your own — because the entire
value of this project is that you can answer "how does your two-phase commit
handle a coordinator crash?" without hesitating, and you only get that from
having built it yourself. An interviewer will find out in about ninety seconds
if you can't.

The good news: the resume line is largely honest. Two of the eight claims need
rewording, one needs a caveat, and everything else survives contact with a test.

---

## 1. Claim audit — does the resume line hold up?

The line as written:

> *Developed a fault-tolerant in-memory distributed key-value store with 2×
> replication and atomic two-phase commit, efficiently handling client requests
> while ensuring strong consistency across all servers. Implemented heartbeat-based
> failure detection, seamless data migration, and a write-through LRU cache to
> optimize latency, maximize system availability, and support dynamic node
> addition/removal.*

| # | Claim | Verdict | What the build actually shows |
|---|---|---|---|
| 1 | **2× replication** | ✅ **Holds** | 2,000 distinct keys produced exactly 4,000 replicas across 4 nodes. The ring returns *distinct physical* nodes — without that dedup, two adjacent vnodes of the same machine silently collapse your replication factor to 1. |
| 2 | **Atomic two-phase commit** | ⚠️ **Holds with a caveat** | PREPARE → vote → COMMIT/ABORT works, is durable via WAL, and is atomic for participant failures. It is **not** atomic if the *coordinator* dies between the first and last COMMIT. That is not a bug in my implementation — it is 2PC's defining weakness, and saying so is the strongest thing you can do in an interview. |
| 3 | **Strong consistency across all servers** | ⚠️ **Overstated as written** | Verified 2,000/2,000 keys read back byte-identical, and consistency survived node death and live migration. But reads are served from **one** replica plus a coordinator cache — there is no read quorum, so R+W > N does not hold, and two coordinators would break it. Say "linearizable through a single coordinator" or add quorum reads (§5). |
| 4 | **Heartbeat-based failure detection** | ✅ **Holds** | 300 ms interval × 3 missed beats → detection in **~900 ms**, measured. Configurable. |
| 5 | **Seamless data migration** | ✅ **Holds** | Adding a 5th node to a 4-node cluster moved **825 of 4,000 replicas (20.6%)** in **79 ms**, with zero keys lost. A `hash(key) % N` scheme would have moved ~80%. |
| 6 | **Dynamic node addition/removal** | ✅ **Holds** | `JOIN` and `LEAVE` at runtime, no restart. `LEAVE` drains before removing. |
| 7 | **Write-through LRU cache to optimize latency** | ✅ **Holds** | Cache on vs off, identical read workload: **42,213 → 23,561 ops/sec** (1.79×) and **p50 170 µs → 313 µs** (1.84× lower). Measured, not asserted. |
| 8 | **Maximize system availability** | ❌ **Replace this phrase** | It is marketing, and it invites the question you least want. The honest, more impressive version is a *measured* availability impact — see §3. |

**Net: 5 hold outright, 2 need rewording, 1 needs a caveat.** The line is not
dishonest. It is imprecise in exactly the places an interviewer probes.

---

## 2. Architecture

```
                    ┌──────────────┐
   clients ────────▶│  kvcoord     │  routing tier
                    │              │
                    │ hash ring    │  128 vnodes/node, replica set = next R distinct
                    │ LRU cache    │  write-through, populated on read
                    │ 2PC driver   │  PREPARE → vote → COMMIT/ABORT
                    │ heartbeats   │  PING every 300ms, 3 misses = down
                    │ migration    │  RANGE out of old owners, INGEST into new
                    └──────┬───────┘
          ┌────────────┬───┴────────┬────────────┐
          ▼            ▼            ▼            ▼
      ┌───────┐    ┌───────┐    ┌───────┐    ┌───────┐
      │ kvnode│    │ kvnode│    │ kvnode│    │ kvnode│
      │  n1   │    │  n2   │    │  n3   │    │  n4   │
      ├───────┤    ├───────┤    ├───────┤    ├───────┤
      │ epoll │    │ AVL   │    │ WAL   │    │ lock  │
      │ loop  │    │ store │    │       │    │ table │
      └───────┘    └───────┘    └───────┘    └───────┘
```

**Write path.** Client sends `PUT k v` → coordinator hashes `k`, walks the ring
clockwise, collects the first 2 distinct live nodes → sends `PREPARE txid PUT k`
with the value to both → each node takes the key lock, appends a prepare record
to its WAL, votes YES → coordinator sends `COMMIT txid` to both → each node
appends a commit record, applies to the AVL tree, releases the lock →
coordinator updates its LRU cache and returns OK. Any NO or unreachable replica
and the whole thing becomes `ABORT`.

**Read path.** Check the LRU. On a miss, `NGET` the first live replica; on
failure fall through to the next. Populate the cache on the way back.

**Why each piece is what it is**

- **AVL tree, not a hash map.** Migration needs "every key whose hash lands in
  this arc", which is a range query. An ordered structure answers it with one
  in-order walk. Measured height on 20,000 keys: **17**, against the AVL bound of
  21 and a degenerate BST's 20,000.
- **128 virtual nodes per physical node.** With 1 vnode each, the worst node was
  **72.9%** off an even share. With 128 it is **14.3%**; with 512, **2.8%**.
  Theory says the deviation should fall as 1/√vnodes — 100%, 9%, 4% — and the
  measurements track it. This is in the unit test as a table.
- **epoll on the storage node.** One acceptor thread plus N workers, each with
  its own epoll set, fds assigned round-robin at accept. Each fd is touched by
  exactly one worker, so the per-connection buffers need no locking; only the
  store and the transaction table are shared.
- **Persistent connection pool on the coordinator.** `thread_local` map of
  node id → `Conn`, so a hot-path write never pays `connect()`.

### The bug worth telling people about

The load-distribution unit test failed the first time I ran it: with 4 nodes the
primary-key shares came out **15% / 39% / 22% / 24%** — a 92% spread. The cause
was that plain FNV-1a over near-identical short strings (`"n1#0"`, `"n1#1"`, …)
barely mixes the high bits, so each node's vnodes landed in clumps rather than
scattering. Passing the FNV output through splitmix64's avalanche finalizer
fixed it to **21/28/28/23**.

That is a genuinely good story: a claim ("consistent hashing balances load")
that would have been *false in your implementation*, caught by a test that
checked the property rather than the code path. Keep the test. Tell that story.

---

## 3. Measured results

2 vCPU, Linux 6.18, g++ 13.3, `-O2`, all processes on one box over loopback.
Absolute numbers are small because the machine is small — use them as *relative*
comparisons, and say so.

**Throughput and latency** (4 nodes, rf=2, 8 client threads, 5k keys, 100B values)

| Workload | Throughput | p50 | p95 | p99 | p99.9 |
|---|---|---|---|---|---|
| 100% read | 47,822 ops/s | 148 µs | 334 µs | 467 µs | 1,022 µs |
| 90/10 | 33,584 ops/s | 156 µs | 871 µs | 1,355 µs | 2,242 µs |
| 50/50 | 16,820 ops/s | 374 µs | 1,085 µs | 1,449 µs | 3,000 µs |
| 100% write | 9,890 ops/s | 760 µs | 1,306 µs | 1,735 µs | 4,411 µs |

Reads are ~4.8× faster than writes, which is exactly what you'd predict: a write
is two network round trips to two replicas plus two WAL appends, a cached read is
zero.

**Concurrency scaling** (90/10 mix)

| Threads | Throughput | p50 | p99 |
|---|---|---|---|
| 1 | 8,483 ops/s | 79 µs | 498 µs |
| 2 | 37,343 ops/s | 27 µs | 352 µs |
| 4 | 30,543 ops/s | 83 µs | 699 µs |
| 8 | 35,103 ops/s | 152 µs | 1,248 µs |
| 16 | 34,724 ops/s | 309 µs | 2,591 µs |
| 32 | 34,350 ops/s | 608 µs | 5,982 µs |

Throughput saturates at ~35k ops/s from 2 threads onward — the box has 2 cores —
and past saturation every extra client just adds queueing delay, so latency grows
roughly linearly while throughput stays flat. That is Little's Law, visible. Being
able to point at this table and explain *why* it plateaus is worth more than a
bigger number.

**Cache** (100% reads, identical workload)

| | Throughput | p50 |
|---|---|---|
| Cache disabled | 23,561 ops/s | 313 µs |
| Cache enabled | 42,213 ops/s | 170 µs |

**1.79× throughput, 1.84× lower median latency.**

**Failure behaviour** — the most interesting result in the whole project.

I killed a replica two different ways under a 6-thread 50/50 load and measured
per-second error rates:

```
  t= 3s  ops= 15366  errors=     2 ( 0.01%)   ← steady state
  t= 4s  ops=  4575  errors=     1 ( 0.02%)
  t= 5s  ops=    15  errors=     5 (33.33%)   ← SIGSTOP: node hangs
  t= 7s  ops=  6881  errors=    19 ( 0.28%)   ← SIGCONT: recovering
  t= 8s  ops=  9975  errors=    17 ( 0.17%)
  t= 9s  ops= 15818  errors=  3493 (22.08%)   ← SIGKILL: clean crash
  t=10s  ops= 14825  errors=    78 ( 0.53%)
  t=11s  ops= 16073  errors=     7 ( 0.04%)   ← fully recovered
```

**A hung node is far worse than a dead node.** SIGKILL means the OS refuses
connections instantly: 22% of operations failed for one second, but throughput
stayed at 15,818 ops/s and the coordinator routed around it within a heartbeat
window. SIGSTOP means the process still holds its TCP socket open and simply never
answers: every request to it blocked for the full 500 ms timeout, throughput
collapsed from ~15,000 ops/s to **15 ops/s** — a 99.9% collapse — and max latency
hit **1.55 seconds**.

Across all of it: **zero data loss.** `verify: wrote=3000 missing=0 mismatched=0`.
On restart the node replayed its WAL — `recovery: 22089 committed, 11 in-doubt
(presumptive abort)`.

That paragraph is your interview. Almost nobody at your level can say "I measured
the difference between a crashed node and a hung node in my own system, and the
hung one was 1000× worse."

**Migration**

Adding a 5th node to a 4-node cluster: **825 of 4,000 replicas moved (20.6%) in
79 ms**, zero keys lost, cluster serving traffic throughout. Ideal for 1/N with
N=5 is 20%. Modulo hashing would have moved ~80%.

---

## 4. What it does *not* do (know these cold)

An interviewer's favourite question is "what would you do differently?" These are
your answers, and having them ready is the difference between a project that
survives scrutiny and one that collapses.

1. **The coordinator is a single point of failure.** If it dies, the cluster is
   unavailable, and any transaction mid-COMMIT leaves participants holding locks
   until their reaper times out. Fix: replicate coordinator state, or move the
   decision into Raft.
2. **2PC blocks.** A participant that has voted YES cannot unilaterally decide.
   My reaper aborts after 5 seconds, which is pragmatic and not strictly correct —
   if the coordinator had already committed elsewhere, that's a split decision.
3. **No read quorum.** Reads hit one replica. With R=1, W=N you get strong
   consistency only because writes are synchronous to all replicas; the moment
   you relax W, reads go stale. R+W>N is the fix, and it costs read latency.
4. **Durability is page-cache only.** The WAL knob for `fsync` exists but is off,
   because turning it on drops write throughput by roughly an order of magnitude
   on this hardware. Know that trade-off; do not claim durability you don't have.
5. **In-memory store.** Restart recovery replays the WAL, so it is bounded by log
   size, not dataset size. There is no compaction or snapshotting.
6. **Migration is a full-keyspace sweep.** Correct and simple, O(total keys) per
   membership change. Real systems move only the affected arcs.
7. **No conflict resolution.** No vector clocks, no last-write-wins reconciliation —
   the strict write quorum makes them unnecessary, and also makes the system
   unavailable when any replica is down.

---

## 5. Build plan — 4 weeks

Do not build it in the order the architecture diagram suggests. Build it in the
order that keeps something working end to end at all times.

### Week 1 — single node, no distribution

- [ ] Wire protocol (`proto.h`) and socket helpers (`net.h`). Get `PING`/`PONG`.
- [ ] AVL store with unit tests, including the height-bound assertion.
- [ ] Single-node `kvnode` with blocking thread-per-connection: `GET`/`PUT`/`DEL`.
- [ ] `kvcli` REPL.
- **Milestone:** `PUT k v` then `GET k` works over TCP.
- **Then** convert the node to epoll + worker pool and benchmark both. Keep the
  numbers — "thread-per-connection vs epoll at 500 connections" is a free extra
  result and it teaches you why epoll exists.

### Week 2 — distribution and replication

- [ ] Consistent hash ring with vnodes. Write the load-distribution test *first*;
      it is what catches the hash-mixing bug.
- [ ] Coordinator that routes to a single replica. No 2PC yet.
- [ ] Replica sets of 2, writes fanned out sequentially, best-effort.
- [ ] `verify` mode in the client: write N keys, read them all back.
- **Milestone:** 4 nodes, keys spread evenly, every key on 2 nodes.

### Week 3 — the hard part

- [ ] WAL with replay, plus its unit test (committed / aborted / in-doubt).
- [ ] 2PC participant: lock table, PREPARE/COMMIT/ABORT, the reaper for
      abandoned transactions.
- [ ] 2PC driver in the coordinator.
- [ ] Heartbeats, `alive` flag on the ring, failover on read.
- [ ] Chaos test — SIGKILL *and* SIGSTOP. Do both; the difference is the payoff.
- **Milestone:** kill a node under load, lose no data, watch the coordinator
  notice within a heartbeat window.

### Week 4 — polish and the numbers

- [ ] LRU cache, write-through, with an on/off benchmark.
- [ ] `JOIN` / `LEAVE` with migration, and count the keys that move.
- [ ] Benchmark harness with percentiles and per-second error buckets.
- [ ] README with the architecture diagram and the results table.
- [ ] Write the results up as a short blog post or a `RESULTS.md`. A link on the
      resume converts a claim into evidence.
- **Milestone:** every number in your resume bullet has a script that regenerates it.

### Stretch — swap 2PC for Raft (this is the differentiator)

The single most valuable extension, and the reason to do it is that you can then
answer "why not just use 2PC?" from experience rather than from a blog post.

- [ ] Leader election: terms, `RequestVote`, randomised election timeouts.
- [ ] Log replication: `AppendEntries`, `nextIndex`/`matchIndex`, commit index.
- [ ] Apply committed entries to the AVL store.
- [ ] One Raft group per shard; the coordinator becomes a thin router.
- [ ] Persistence of `currentTerm` / `votedFor` — get this wrong and elections
      break in ways that take days to find.
- [ ] Test: kill the leader under load, measure election time and lost writes.

Budget 2–3 weeks. Read the extended Raft paper, not the summary. The
[Raft visualisation](https://raft.github.io/) and MIT 6.824's lab structure are
the two best guides. The resume line then becomes *"replaced two-phase commit
with Raft consensus per shard, cutting coordinator-failure unavailability from
unbounded to one election timeout (measured: ~X ms)"* — which is a sentence
almost nobody else will have.

---

## 6. Interview questions you must be able to answer

Ranked by how likely they are. If you cannot answer 1–6 without pausing, you are
not ready to put this on a resume.

1. **Why consistent hashing instead of `hash(key) % N`?**
   Because modulo remaps almost every key when N changes. Measured: adding a 5th
   node moved 20.6% of replicas; modulo would move ~80%.
2. **What are virtual nodes for?** Load balance. With 1 vnode per node the worst
   node was 72.9% off an even share; with 128, 14.3%; with 512, 2.8%. Deviation
   falls as 1/√vnodes.
3. **Walk me through a write.** PREPARE → lock + WAL + vote → COMMIT → apply +
   unlock → cache update. Name what is durable at each step.
4. **What happens if the coordinator dies between PREPARE and COMMIT?**
   Participants stay locked, holding the key hostage. 2PC is blocking — this is
   its defining flaw. My reaper aborts after a timeout, which is pragmatic, not
   correct. Raft fixes it properly.
5. **Is this linearizable?** Through a single coordinator, for the workloads I
   tested, yes. In general no: reads hit one replica with no quorum, and a second
   coordinator would break it.
6. **What is the difference between a crashed node and a hung one?**
   The answer in §3. This is your best story — 22% errors for one second versus a
   99.9% throughput collapse.
7. **Why an AVL tree and not a hash map?** Ordered range scans for migration.
8. **Why write-through and not write-back?** A write-back cache can serve a value
   the cluster never committed. Correctness beats the extra speed.
9. **How would you shrink the failure-detection window?** Lower the heartbeat
   interval or the miss count, and pay in false positives. Phi-accrual failure
   detection adapts instead of using a fixed threshold.
10. **How do you know you didn't lose data?** `verify` writes N keys and reads
    every one back byte-for-byte, run after every failure injection.
11. **What is the bottleneck?** At 2 cores, the coordinator. Throughput plateaus
    at ~35k ops/s from 2 client threads; past that, latency grows linearly and
    throughput is flat.
12. **How would you scale reads?** Read quorums plus replica-local caching, or
    multiple coordinators with a shared ring view.

---

## 7. Resume bullets

Write these only after **you** have built it and regenerated the numbers on your
own hardware. Blanks are where your measurements go.

**Three-line version (recommended):**

> **Fault-Tolerant Distributed Key-Value Store** — C++17, ~2K LOC
> *(Self project · github.com/<you>/dkv)*
> - Built a sharded in-memory KV store: consistent-hash ring with 128 virtual
>   nodes per server, 2× replication, and two-phase commit across replicas with
>   write-ahead logging for crash recovery; sustained **__ K ops/sec** at
>   **p99 __ µs** across a 4-node cluster.
> - Cut median read latency **__×** with a write-through LRU cache at the routing
>   tier, and held **20.6% of keys moved** (vs ~80% for modulo hashing) when
>   adding a node to a 4-node cluster, migrating in **__ ms** with zero data loss.
> - Injected node crashes and hangs under sustained load: heartbeat detection in
>   **__ ms**, zero acknowledged writes lost across all runs, and measured that a
>   *hung* replica degrades throughput **__×** worse than a cleanly crashed one.

**One-line version (if space is tight):**

> **Distributed KV Store** (C++17): consistent hashing + 2× replication + 2PC
> with WAL recovery; **__ K ops/sec**, p99 **__ µs**, heartbeat failover in
> **__ ms**, zero data loss under injected crash and hang faults.

**Two words to delete from the original line:** *"maximize availability"*.
Replace with the measured failure numbers. A specific number always beats a
superlative, and the superlative invites the question you can't win.

---

## 8. How to make it yours

The version in this repo is the common one, and ~15 people in your cohort have
something shaped like it. Pick two of these:

1. **Raft instead of 2PC.** The big one. See §5.
2. **Quorum reads (R+W>N).** Makes "strong consistency" defensible, and gives
   you a real latency-vs-consistency tradeoff to measure and plot.
3. **Range-scoped migration.** Move only the affected arcs instead of sweeping
   the keyspace. Compare migration time as the cluster grows.
4. **fsync durability modes.** Off / per-batch / per-write, with a throughput
   curve for each. Cheap to build, very concrete.
5. **LSM storage instead of in-memory AVL.** Connects directly to shortlist
   project #2 (the PostgreSQL LSM work) and gives you a persistence story.
6. **io_uring instead of epoll.** Modern, rare, and benchmarks well against the
   epoll baseline you already have.
7. **Jepsen-style linearizability checking.** Record a history, check it with
   Knossos or Elle. If you find a real violation, that alone is the project.

My pick for you: **Raft + quorum reads.** Together they turn every ⚠️ in the
claim audit into a ✅, and the resume line goes from "one of fifteen" to "the
only one".

---

## 9. Regenerating every number

```
make && make test                # unit tests, incl. the vnode distribution table
./scripts/integration.sh         # all 8 claims, PASS/FAIL per claim
./scripts/chaos.sh               # SIGSTOP vs SIGKILL under load
./bin/kvcli --port 7000 --mode bench --threads 8 --seconds 10 --read-pct 90
```

Raw captured output of every run above is in `RESULTS.txt`.
