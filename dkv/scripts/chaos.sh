#!/usr/bin/env bash
# chaos.sh -- kill a replica in the middle of a sustained write load and measure
# what the client actually saw: how many operations failed, for how long, and
# whether any acknowledged write was lost.
#
# This is the test that turns "fault tolerant" from an adjective into a number.
set -uo pipefail
cd "$(dirname "$0")/.."
BIN=./bin
RUN=/tmp/dkv-run
PORT=7000

./scripts/cluster.sh down >/dev/null 2>&1
./scripts/cluster.sh up
sleep 0.5

echo
echo "seeding 3000 keys ..."
$BIN/kvcli --port $PORT --mode verify --keyspace 3000 --valsize 80 --prefix x >/dev/null

# Two different failure modes, because they look completely different to a client:
#
#   SIGSTOP (t=4s)  - a "gray" failure.  The process still holds its TCP socket
#                     open but never replies.  Requests block until the 500ms
#                     connect/read timeout, so latency explodes and writes fail
#                     until heartbeats mark the node down.  This is the realistic
#                     and painful case.
#   SIGKILL (t=8s)  - a clean crash.  The OS refuses connections instantly, so
#                     failures are cheap and the coordinator routes around it
#                     almost immediately.
echo "starting 6-thread 50/50 load for 14s"
echo "  t=4s  SIGSTOP n3 (hang)   t=7s SIGCONT   t=9s SIGKILL n3   t=12s restart"
$BIN/kvcli --port $PORT --mode bench --threads 6 --seconds 14 --keyspace 3000 \
           --valsize 80 --read-pct 50 --prefix x > /tmp/dkv-chaos-bench.txt 2>&1 &
BENCH=$!
N3=$(cat $RUN/n3.pid)

sleep 4.3;  echo "  SIGSTOP n3";  kill -STOP "$N3" 2>/dev/null
sleep 3;    echo "  SIGCONT n3";  kill -CONT "$N3" 2>/dev/null
sleep 2;    echo "  SIGKILL n3";  kill -9    "$N3" 2>/dev/null
sleep 3;    echo "  restart n3 (replays its write-ahead log)"
$BIN/kvnode --id n3 --port 7103 --wal /tmp/dkv-n3.wal --workers 2 >>"$RUN/n3.log" 2>&1 &
echo $! > "$RUN/n3.pid"

wait $BENCH
echo
cat /tmp/dkv-chaos-bench.txt

echo
echo "--- what the coordinator did ---"
grep -E "marked DOWN|RECOVERED" "$RUN/coord.log" | sed 's/^/  /'
DETECT=$(grep -n "marked DOWN" "$RUN/coord.log" | head -1)
echo
echo "--- node n3 recovery log ---"
grep -E "recovery:|listening" "$RUN/n3.log" | tail -2 | sed 's/^/  /'

echo
echo "--- data integrity after the whole episode ---"
$BIN/kvcli --port $PORT --mode verify --keyspace 3000 --valsize 80 --prefix x

echo
echo "--- final stats ---"
printf 'STAT\n' | $BIN/kvcli --port $PORT 2>/dev/null
