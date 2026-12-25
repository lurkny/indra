#!/usr/bin/env bash

# Exercise Indra's automatic tree construction locally:
#
#                    host (capacity 2)
#                      /           \
#       watcher 1 (capacity 1)   watcher 2 (capacity 1)
#                  |                       |
#       watcher 3 (capacity 1)   watcher 4 (capacity 1)
#
# Every watcher receives only the host ticket. Watchers 3 and 4 initially
# hit the host's capacity limit and must discover another parent through
# gossip. Using --parent-ticket here would disable the behavior under test.

set -Eeuo pipefail
# Assertions below use the tree and distributor event logs.
export RUST_LOG=indra=info

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd -- "$script_dir/.." && pwd)"

fps="${INDRA_TEST_FPS:-30}"
base_port="${INDRA_TEST_BASE_PORT:-8801}"
startup_gap="${INDRA_TEST_STARTUP_GAP:-2}"
settle_seconds="${INDRA_TEST_SETTLE_SECONDS:-10}"
log_dir="$(mktemp -d "${TMPDIR:-/tmp}/indra-tree-test.XXXXXX")"

pids=()

cleanup() {
    local status=$?
    trap - EXIT
    if ((${#pids[@]} > 0)); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
    rm -f -- "$log_dir/host.key" "$log_dir/clip.h264"
    printf 'Logs: %s\n' "$log_dir"
    exit "$status"
}
trap cleanup EXIT

fail() {
    printf 'FAIL: %s\n' "$1" >&2
    return 1
}

if [[ ! "$base_port" =~ ^[0-9]+$ ]] || ((base_port < 1 || base_port > 65532)); then
    fail "INDRA_TEST_BASE_PORT must be between 1 and 65532"
fi

if [[ ! "$fps" =~ ^[1-9][0-9]{0,2}$ ]] || ((fps > 240)); then
    fail "INDRA_TEST_FPS must be between 1 and 240"
fi

if (($#)); then
    clip_path="$1"
    [[ -f "$clip_path" ]] || fail "H.264 clip not found: $clip_path"
else
    command -v ffmpeg >/dev/null || fail "Install FFmpeg or pass an H.264 file as the first argument"
    clip_path="$log_dir/clip.h264"
    ffmpeg -nostdin -loglevel error -f lavfi -i "testsrc2=size=640x360:rate=$fps" \
        -t 4 -c:v h264 -pix_fmt yuv420p -g "$fps" -bf 0 -f h264 "$clip_path"
fi

printf 'Building indra...\n'
cargo build --locked --manifest-path "$repo_dir/Cargo.toml" -p indra
indra_bin="$repo_dir/target/debug/indra"

printf 'Starting host (capacity 2)...\n'
"$indra_bin" host \
    --key-file "$log_dir/host.key" \
    --capacity 2 \
    --relay-mode disabled \
    --source "$clip_path" \
    --fps "$fps" \
    >"$log_dir/host.log" 2>&1 &
host_pid=$!
pids+=("$host_pid")

host_ticket=""
for _ in {1..60}; do
    host_ticket="$(sed -n 's/^host ticket: //p' "$log_dir/host.log" | head -n 1)"
    if [[ -n "$host_ticket" ]]; then
        break
    fi
    if ! kill -0 "$host_pid" 2>/dev/null; then
        tail -n 40 "$log_dir/host.log" >&2
        fail "host exited before producing a ticket"
    fi
    sleep 0.5
done

if [[ -z "$host_ticket" ]]; then
    tail -n 40 "$log_dir/host.log" >&2
    fail "timed out waiting for the host ticket"
fi

printf 'Host ticket acquired. Starting four watchers (capacity 1 each)...\n'

start_watcher() {
    local number=$1
    local port=$((base_port + number - 1))
    local playback=(--forward-only)
    if ((number > 2)); then
        playback=(--low-latency --port "$port" --no-open)
    fi
    "$indra_bin" watch \
        --ticket "$host_ticket" \
        --relay-mode disabled \
        --capacity 1 \
        "${playback[@]}" \
        >"$log_dir/watcher-$number.log" 2>&1 &
    local watcher_pid=$!
    pids+=("$watcher_pid")
    printf '  watcher %d: pid=%d %s\n' "$number" "$watcher_pid" "${playback[*]}"
}

# Stagger the joins, but exercise discovery before the next periodic heartbeat.
start_watcher 1
sleep "$startup_gap"
start_watcher 2
sleep "$startup_gap"
start_watcher 3
sleep "$startup_gap"
start_watcher 4

printf 'Waiting %ss for capacity announcements and re-parenting...\n' "$settle_seconds"
sleep "$settle_seconds"

for index in 1 2 3 4; do
    watcher_pid="${pids[$index]}"
    if ! kill -0 "$watcher_pid" 2>/dev/null; then
        tail -n 50 "$log_dir/watcher-$index.log" >&2
        fail "watcher $index exited unexpectedly"
    fi
done

if ! kill -0 "$host_pid" 2>/dev/null; then
    tail -n 50 "$log_dir/host.log" >&2
    fail "host exited unexpectedly"
fi

for index in 3 4; do
    if ! grep -q 're-parented' "$log_dir/watcher-$index.log"; then
        tail -n 80 "$log_dir/watcher-$index.log" >&2
        fail "watcher $index did not re-parent away from the full host"
    fi
    if ! grep -q 'frame baseline set' "$log_dir/watcher-$index.log"; then
        fail "watcher $index did not receive media"
    fi
done

for index in 1 2; do
    if grep -q '^playback:' "$log_dir/watcher-$index.log"; then
        fail "forward-only watcher $index started a player"
    fi
done

for index in 1 2 3 4; do
    if grep -q 'candidate expired' "$log_dir/watcher-$index.log"; then
        tail -n 80 "$log_dir/watcher-$index.log" >&2
        fail "watcher $index expired a candidate while every node was still alive"
    fi
done

if ! grep -q 'rejecting child: at capacity' "$log_dir/host.log"; then
    tail -n 80 "$log_dir/host.log" >&2
    fail "the host never exercised its two-child capacity limit"
fi

forwarding_parents=0
for index in 1 2 3 4; do
    if grep -q 'child registered' "$log_dir/watcher-$index.log"; then
        forwarding_parents=$((forwarding_parents + 1))
    fi
done
if ((forwarding_parents == 0)); then
    fail "no watcher registered a downstream child"
fi

printf '\nObserved tree events:\n'
for name in host watcher-1 watcher-2 watcher-3 watcher-4; do
    printf '\n[%s]\n' "$name"
    grep -E 'child registered|rejecting child: at capacity|connected to initial parent|re-parented|parent lost' \
        "$log_dir/$name.log" || true
done

printf '\nPASS: the host reached capacity and both overflow watchers re-parented.\n'
