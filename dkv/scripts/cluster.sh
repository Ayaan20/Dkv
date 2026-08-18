#!/usr/bin/env bash
# cluster.sh up|down|status  -- start/stop a local 4-node cluster + coordinator.
set -uo pipefail
cd "$(dirname "$0")/.."
BIN=./bin
RUN=/tmp/dkv-run
NODES=${NODES:-4}
RF=${RF:-2}
VNODES=${VNODES:-128}
COORD_PORT=${COORD_PORT:-7000}
NODE_PORT0=${NODE_PORT0:-7101}

up() {
  mkdir -p "$RUN"
  rm -f /tmp/dkv-n*.wal
  local nodeargs=()
  for i in $(seq 1 "$NODES"); do
    local port=$((NODE_PORT0 + i - 1))
    $BIN/kvnode --id "n$i" --port "$port" --wal "/tmp/dkv-n$i.wal" --workers 2 \
      >"$RUN/n$i.log" 2>&1 &
    echo $! > "$RUN/n$i.pid"
    nodeargs+=(--node "n$i:127.0.0.1:$port")
  done
  sleep 0.4
  $BIN/kvcoord --port "$COORD_PORT" --rf "$RF" --vnodes "$VNODES" --cache 20000 \
    --hb-ms 300 --hb-misses 3 "${nodeargs[@]}" >"$RUN/coord.log" 2>&1 &
  echo $! > "$RUN/coord.pid"
  for _ in $(seq 1 50); do
    if ! port_free "$COORD_PORT"; then break; fi
    sleep 0.1
  done
  if port_free "$COORD_PORT"; then
    echo "ERROR: coordinator failed to bind :$COORD_PORT"; tail -3 "$RUN/coord.log"; exit 1
  fi
  echo "cluster up: $NODES nodes (rf=$RF, vnodes=$VNODES), coordinator on :$COORD_PORT"
}

port_free() {  # $1 = port; 0 if nothing is listening
  ! (exec 3<>/dev/tcp/127.0.0.1/"$1") 2>/dev/null
}

down() {
  for f in "$RUN"/*.pid; do
    [ -e "$f" ] || continue
    kill "$(cat "$f")" 2>/dev/null
    rm -f "$f"
  done
  # -x matches the process NAME exactly.  `pkill -f bin/kvnode` would also
  # match any shell whose command line mentions the path -- including the one
  # running this script, which is a memorable way to kill your own test run.
  pkill -x kvnode  2>/dev/null
  pkill -x kvcoord 2>/dev/null
  # Wait for the listening sockets to actually go away.  Without this, a fast
  # down/up cycle races the old process and the new coordinator fails to bind.
  for _ in $(seq 1 50); do
    if port_free "$COORD_PORT" && port_free "$NODE_PORT0"; then break; fi
    sleep 0.1
  done
  echo "cluster down"
}

status() {
  echo "--- processes ---"
  pgrep -a -x 'kvnode|kvcoord' || echo "  none"
  echo "--- ring ---"
  echo "RING" | $BIN/kvcli --port "$COORD_PORT" 2>/dev/null
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  status) status ;;
  *) echo "usage: $0 up|down|status"; exit 1 ;;
esac
