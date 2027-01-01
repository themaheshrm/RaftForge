#!/usr/bin/env bash
# run.sh [duration, default 5m]
# Runs fsyncloop on the benchmark's ext4 path and saves the results beside this
# script (smoke/ for any duration other than 5m). Refuses to start on battery.
set -u
export PATH=$HOME/go-sdk/go/bin:$PATH
HERE=$(cd "$(dirname "$0")" && pwd)
FOR=${1:-5m}
PS=/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe

on_ac() {
  $PS -NoProfile -NonInteractive -Command '(Get-CimInstance -Namespace root\wmi -Class BatteryStatus).PowerOnline' | tr -d '\r'
}

before=$(on_ac)
if [ "$before" != True ]; then
  echo "REFUSING TO START: not on AC power (PowerOnline: ${before:-unknown})."
  exit 2
fi
work=$(mktemp -d "$HOME/raftkv-followup/fsync-XXXXXX") || exit 1
go build -o "$work/fsyncloop" "$HERE/main.go" || exit 1
out=$HERE/result
[ "$FOR" = 5m ] || out=$work
mkdir -p "$out"
sync
{
  echo "started: $(date -u +%FT%TZ), length $FOR"
  echo "directory: $work ($(grep ' / ' /proc/mounts))"
  "$work/fsyncloop" -file "$work/testfile" -out "$out" -for "$FOR"
  echo "finished: $(date -u +%FT%TZ)"
  echo "on AC before: $before, after: $(on_ac)"
} | tee "$out/summary.txt"
