#!/usr/bin/env bash
# Swap for the test jobs of .github/workflows/test.yml.
#
# The two largest test programs of the workspace are compiled at the same
# time and want more memory together than the runner has: the compiler was
# killed, or the whole runner was lost (#1488, #2590). Swap carries the
# minutes in which they overlap: 3 GB of the runner's own and this file.
# With 8 GB here a browser job used all of it and its compiler was killed.
#
#   swap.sh start    add the swap file as soon as the disk has room for it,
#                    in the background, and keep the highest use
#   swap.sh report   print what became of it, and the highest use
#
# It never fails the job: without room in time, the job goes on without swap.
set -uo pipefail

file="${SWAP_FILE:-/swapfile-tests}"
size="${SWAP_MB:-12288}"
# What is left free beside the file.
spare="${SWAP_SPARE_MB:-4096}"
# How long to wait for room, in seconds. The disk is still being cleaned in
# the background when the job starts.
patience="${SWAP_PATIENCE:-600}"
log="${SWAP_LOG:-${RUNNER_TEMP:-/tmp}/swap.log}"

meminfo() {
  awk -v key="$1:" '$1 == key { print int($2 / 1024) }' /proc/meminfo
}

room() {
  df --output=avail -m "$(dirname "$file")" | tail -n 1 | tr -d ' '
}

add() {
  local since=$SECONDS
  until [ "$(room)" -ge $((size + spare)) ]; do
    if [ $((SECONDS - since)) -ge "$patience" ]; then
      echo "No room for $size MB of swap after $patience s ($(room) MB free): going on without."
      return
    fi
    sleep 5
  done
  echo "Room after $((SECONDS - since)) s: $(room) MB free."
  if sudo fallocate -l "${size}M" "$file" && sudo chmod 600 "$file" &&
    sudo mkswap "$file" && sudo swapon "$file"; then
    echo "Added $size MB of swap."
  else
    echo "The swap file could not be added: going on without."
    sudo rm -f "$file"
  fi
}

watch() {
  local swap=0 memory=0 now
  while true; do
    now=$(($(meminfo SwapTotal) - $(meminfo SwapFree)))
    if [ "$now" -gt "$swap" ]; then swap=$now; fi
    now=$(($(meminfo MemTotal) - $(meminfo MemAvailable)))
    if [ "$now" -gt "$memory" ]; then memory=$now; fi
    echo "Highest use: $swap MB of swap, $memory MB of memory." > "$log.peak"
    sleep 5
  done
}

case "${1:-}" in
  start)
    echo "Swap before:"
    swapon --show
    df -h /
    # Detached from the step, which would wait for its output otherwise.
    nohup setsid "$0" run > "$log" 2>&1 < /dev/null &
    ;;
  run)
    add
    watch
    ;;
  report)
    cat "$log" "$log.peak"
    swapon --show
    df -h /
    echo "Memory: $(meminfo MemTotal) MB."
    ;;
  *)
    echo "usage: $0 start|report" >&2
    exit 2
    ;;
esac
exit 0
