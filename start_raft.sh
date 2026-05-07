#!/usr/bin/env bash
# start_raft.sh — launch the server + 8 raft clients in a 3x3 tmux grid.
#
# Usage:
#   ./start_raft.sh                 # run from the project directory
#   ./start_raft.sh /path/to/lab2   # or pass the project directory
#
# Tear down with:
#   tmux kill-session -t raft
#
set -euo pipefail

SESSION="raft"
PROJECT_DIR="${1:-$(pwd)}"
NUM_CLIENTS=8

if ! command -v tmux >/dev/null 2>&1; then
    echo "tmux is not installed. On macOS: brew install tmux"
    exit 1
fi

if [[ ! -f "$PROJECT_DIR/server.go" ]]; then
    echo "Error: server.go not found in $PROJECT_DIR"
    echo "Usage: $0 [project_dir]"
    exit 1
fi

if [[ ! -f "$PROJECT_DIR/raft_client.go" ]]; then
    echo "Error: raft_client.go not found in $PROJECT_DIR"
    exit 1
fi

# Wipe any previous session so reruns are clean.
tmux kill-session -t "$SESSION" 2>/dev/null || true

# Pane 0: the RPC server.
tmux new-session -d -s "$SESSION" -n raft -c "$PROJECT_DIR"
tmux send-keys  -t "$SESSION:0.0" 'echo "[server]"; go run server.go' C-m

# Give the server a moment to bind :9005 before clients try to dial.
sleep 2

# Panes 1..8: the raft clients. split-window leaves the new pane focused,
# so subsequent send-keys target it; select-layout tiled rebalances after
# each split so the grid stays even.
for i in $(seq 1 $NUM_CLIENTS); do
    tmux split-window    -t "$SESSION:0" -c "$PROJECT_DIR"
    tmux select-layout   -t "$SESSION:0" tiled
    tmux send-keys       -t "$SESSION:0" "echo \"[node $i]\"; go run raft_client.go $i" C-m
done

# One last tile pass to even everything out, then jump in.
tmux select-layout -t "$SESSION:0" tiled
tmux select-pane   -t "$SESSION:0.0"   # focus the server pane on attach
tmux attach        -t "$SESSION"