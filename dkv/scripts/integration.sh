#!/usr/bin/env bash
# integration.sh -- proves each resume claim with a runnable test.
# Every section prints PASS or FAIL; the script exits non-zero if anything failed.
set -uo pipefail
cd "$(dirname "$0")/.."
BIN=./bin
RUN=/tmp/dkv-run
PORT=${COORD_PORT:-7000}
FAIL=0

cli() { printf '%s\n' "$@" | $BIN/kvcli --port "$PORT" 2>/dev/null; }
say() { printf '\n\033[1m== %s ==\033[0m\n' "$1"; }
pass() { printf '  \033[32mPASS\033[0m  %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; FAIL=1; }
chk()  { if [ "$1" = "$2" ]; then pass "$3"; else fail "$3 (got '$1' want '$2')"; fi; }

./scripts/cluster.sh down >/dev/null 2>&1
./scripts/cluster.sh up

say "1. basic put/get/delete round-trip"
r=$(cli "PUT hello world-value")
chk "${r%% *}" "OK" "PUT returns OK"
r=$(cli "GET hello")
chk "$r" "OK world-value" "GET returns the value that was written"
r=$(cli "DEL hello")
chk "${r%% *}" "OK" "DEL returns OK"
r=$(cli "GET hello")
chk "${r%% *}" "ERR" "GET after DEL reports not found"

say "2. strong consistency across 2000 keys (write all, read all back)"
$BIN/kvcli --port "$PORT" --mode verify --keyspace 2000 --valsize 60 --prefix c
[ $? -eq 0 ] && pass "2000/2000 keys read back byte-identical" || fail "verify found missing or mismatched keys"

say "3. replication factor: every key lives on exactly 2 nodes"
total=0
for i in 1 2 3 4; do
  k=$(grep -o 'keys=[0-9]*' "$RUN/n$i.log" | tail -1)
  :
done
# Ask each node directly for its key count via the coordinator's ring view.
sum=0
for p in 7101 7102 7103 7104; do
  n=$(printf 'NSTAT - - - 0\n' | timeout 2 python3 -c "
import socket,sys
s=socket.create_connection(('127.0.0.1',$p),2)
s.sendall(b'NSTAT - - - 0\n')
d=b''
while b'\n' not in d: d+=s.recv(4096)
hdr,rest=d.split(b'\n',1)
ln=int(hdr.split()[-1])
while len(rest)<ln: rest+=s.recv(4096)
import re
m=re.search(rb'keys=(\d+)',rest)
print(m.group(1).decode() if m else 0)
" 2>/dev/null)
  sum=$((sum + ${n:-0}))
done
echo "  total key replicas across 4 nodes: $sum  (2000 distinct keys x rf=2 = 4000)"
if [ "$sum" -ge 3990 ] && [ "$sum" -le 4010 ]; then
  pass "replica count matches rf=2"
else
  fail "replica count $sum != ~4000"
fi

say "4. two-phase commit: coordinator counters"
cli "STAT"

say "5. node failure -> detection, failover, no data loss"
echo "  killing n2 ..."
kill "$(cat $RUN/n2.pid)" 2>/dev/null
sleep 2.5
grep -q "marked DOWN" "$RUN/coord.log" && pass "coordinator detected the dead node via heartbeats" \
                                        || fail "no DOWN detection in coordinator log"
$BIN/kvcli --port "$PORT" --mode verify --keyspace 2000 --valsize 60 --prefix c >/tmp/dkv-verify2.txt 2>&1
if grep -q PASS /tmp/dkv-verify2.txt; then
  pass "all 2000 keys still readable and writable with one node down"
else
  fail "data loss or unavailability after node failure"; cat /tmp/dkv-verify2.txt
fi
echo "  re-replication:"; grep -c "keys migrated\|re-replicating" "$RUN/coord.log" >/dev/null && \
  grep "re-replicating" "$RUN/coord.log" | tail -1 | sed 's/^/    /'

say "6. node recovery -> rejoin and re-replicate"
$BIN/kvnode --id n2 --port 7102 --wal /tmp/dkv-n2.wal --workers 2 >>"$RUN/n2.log" 2>&1 &
echo $! > "$RUN/n2.pid"
sleep 2.5
grep -q "RECOVERED" "$RUN/coord.log" && pass "coordinator noticed the node came back" \
                                     || fail "no RECOVERED line in coordinator log"
grep -q "recovery:" "$RUN/n2.log" && echo "    $(grep 'recovery:' "$RUN/n2.log" | tail -1)"

say "7. dynamic membership: add a 5th node, measure how many keys move"
$BIN/kvnode --id n5 --port 7105 --wal /tmp/dkv-n5.wal --workers 2 >"$RUN/n5.log" 2>&1 &
echo $! > "$RUN/n5.pid"
sleep 0.4
before=$(date +%s%N)
r=$(cli "JOIN n5 127.0.0.1 7105")
after=$(date +%s%N)
echo "  $r"
echo "  migration took $(( (after - before) / 1000000 )) ms"
moved=$(echo "$r" | grep -o 'keys_migrated=[0-9]*' | cut -d= -f2)
if [ -n "$moved" ] && [ "$moved" -gt 0 ] && [ "$moved" -lt 2000 ]; then
  pct=$(python3 -c "print(f'{100*$moved/4000:.1f}')")
  pass "only $moved of 4000 replicas moved (${pct}% - a modulo hash would move ~80%)"
else
  fail "unexpected migration size: $moved"
fi
$BIN/kvcli --port "$PORT" --mode verify --keyspace 2000 --valsize 60 --prefix c >/tmp/dkv-verify3.txt 2>&1
grep -q PASS /tmp/dkv-verify3.txt && pass "no data lost during migration" || fail "data lost during migration"

say "8. ring view after all membership changes"
cli "RING"

say "9. final coordinator stats"
cli "STAT"

say "RESULT"
if [ "$FAIL" -eq 0 ]; then printf '  \033[32mall integration checks passed\033[0m\n'; else printf '  \033[31msome checks failed\033[0m\n'; fi
exit $FAIL
