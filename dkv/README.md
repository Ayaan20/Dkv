# dkv — a fault-tolerant distributed key-value store

A working reference implementation of the project on the shortlist:
consistent hashing with virtual nodes, 2× replication, two-phase commit,
write-ahead logging, heartbeat failure detection, live membership changes with
data migration, and a write-through LRU cache in front of it all.

**~2,000 lines of C++17. No dependencies beyond libstdc++ and pthreads.**

```
make            # builds bin/kvnode, bin/kvcoord, bin/kvcli, bin/unit
make test       # data-structure unit tests
./scripts/cluster.sh up        # 4 storage nodes + 1 coordinator on localhost
./scripts/integration.sh       # every resume claim, tested
./scripts/chaos.sh             # kill/hang a node under load, measure the damage
./scripts/cluster.sh down
```

## Layout

| Path | What it is |
|---|---|
| `include/avl_store.h` | Hand-written AVL tree. Ordered so migration can range-scan instead of full-scan. |
| `include/lru_cache.h` | O(1) LRU (hash map + intrusive list), write-through. |
| `include/consistent_hash.h` | Hash ring, virtual nodes, replica-set lookup, `ringHash`. |
| `include/wal.h` | Write-ahead log + replay. This is what lets a participant vote YES. |
| `include/proto.h` | Wire format: one ASCII header line + length-prefixed payload. |
| `include/net.h` | Socket helpers and a reconnecting `Conn`. |
| `src/node/main.cpp` | `kvnode` — storage replica. epoll event loop, 2PC participant. |
| `src/coord/main.cpp` | `kvcoord` — routing, 2PC driver, heartbeats, migration. |
| `src/client/main.cpp` | `kvcli` — REPL, load generator, consistency verifier. |
| `tests/unit.cpp` | Unit tests for the four data structures. |
| `scripts/` | Cluster control, integration suite, chaos test. |
| `RESULTS.txt` | Full captured output of every test and benchmark run. |
| `BLUEPRINT.md` | **Read this one.** Claim-by-claim audit, build plan, interview prep. |

## Try it by hand

```
./scripts/cluster.sh up
./bin/kvcli --port 7000
> PUT user:42 {"name":"ayaan"}
OK
> GET user:42
OK {"name":"ayaan"}
> RING
> STAT
> JOIN n5 127.0.0.1 7105     # after starting a 5th kvnode
> LEAVE n1
```

## Protocol

```
<VERB> <a1> <a2> <a3> <payload_len>\n<payload bytes>
```

Client→coordinator: `GET PUT DEL STAT RING JOIN LEAVE REBALANCE`
Coordinator→node: `PREPARE COMMIT ABORT NGET PING NSTAT RANGE INGEST`

Text header so you can debug with `nc`; explicit length so values can be binary.
