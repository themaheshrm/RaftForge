#!/usr/bin/env bash
# run.sh liveness|sweep <directory of the checkout>
# Same AC, power mode and memory guards as ../run.sh. Binaries: liveness uses
# the benchmarked ones (~/raftkv-bench/bin, c021c4b); sweep builds the checkout
# plus fsync-timing.patch. Each invocation works in a new directory.
set -u
export PATH=$HOME/go-sdk/go/bin:$PATH
MODE=$1 REPO=$2
B=$HOME/raftkv-followup/$MODE-$(date +%Y%m%d-%H%M%S)
PS=/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe
# ---- guards ----
MIN_FREE_MB=700
LOW_LIMIT=3
HIGH_PERF_PLAN=8c5e7fda-e8bf-4a96-9a85-a6e23a8c635c
BEST_PERF_MODE=ded574b5-45a0-4f42-8737-46345c09c238

# Runs a PowerShell script passed as text, without quoting problems.
ps_script() {
  $PS -NoProfile -NonInteractive -EncodedCommand "$(printf '%s' "$1" | iconv -t UTF-16LE | base64 -w0)" 2>/dev/null | tr -d '\r'
}

# Prints "<on AC: True|False|unknown> <power plan GUID> <power mode GUID>".
POWER_QUERY=$(cat <<'EOF'
$ProgressPreference = 'SilentlyContinue'
function Retry($what, $block) {
  foreach ($try in 1..3) {
    try { return & $block } catch { [Console]::Error.WriteLine("${what}: $_"); Start-Sleep 2 }
  }
  'unknown'
}
$ac = Retry 'battery' {
  $b = @(Get-CimInstance -Namespace root\wmi -Class BatteryStatus -ErrorAction Stop)
  if (-not $b) { throw 'no battery status' }
  [string][bool]($b | Where-Object PowerOnline)
}
$plan = Retry 'power plan' {
  if ("$(powercfg /getactivescheme)" -notmatch '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}') { throw 'no active plan' }
  $Matches[0]
}
$mode = Retry 'power mode' {
  Add-Type -Namespace Bench -Name Power -MemberDefinition '[DllImport("powrprof.dll")] public static extern uint PowerGetEffectiveOverlayScheme(out System.Guid g);'
  $g = [guid]::Empty
  if ([Bench.Power]::PowerGetEffectiveOverlayScheme([ref]$g) -ne 0) { throw 'query failed' }
  "$g"
}
"$ac $plan $mode"
EOF
)

# power_ok <on AC> <plan> <mode>: explains and fails if the run must not start.
power_ok() {
  local ok=0
  case $1 in
    True) ;;
    False) echo "REFUSING TO START: the laptop is on battery. Plug in the charger."; ok=1 ;;
    *) echo "REFUSING TO START: could not tell whether the laptop is on AC power. Try again."; ok=1 ;;
  esac
  if [ "$2" != "$HIGH_PERF_PLAN" ] && [ "$3" != "$BEST_PERF_MODE" ]; then
    echo "REFUSING TO START: power is not set for performance (plan ${2:-unknown}, mode ${3:-unknown})."
    echo "  Settings > System > Power & battery > Power mode: Best performance,"
    echo "  or select the High performance power plan."
    ok=1
  fi
  return $ok
}

# One line per sample: "<free MB|unknown> <on AC|unknown> [why unknown]".
SAMPLER=$(cat <<'EOF'
$ProgressPreference = 'SilentlyContinue'
foreach ($i in 1..5760) {
  $free = 'unknown'; $ac = 'unknown'; $why = ''
  try {
    $kb = (Get-CimInstance Win32_OperatingSystem -ErrorAction Stop).FreePhysicalMemory
    if ($null -eq $kb) { throw 'empty result' }
    $free = [int]($kb / 1024)
  } catch { $why = "$_" -replace '\s+', ' ' }
  try {
    $b = @(Get-CimInstance -Namespace root\wmi -Class BatteryStatus -ErrorAction Stop)
    if ($b) { $ac = [string][bool]($b | Where-Object PowerOnline) }
  } catch {}
  "$free $ac $why"
  Start-Sleep 15
}
EOF
)

low=0
# check_memory <free MB|unknown> [why]: fails once LOW_LIMIT real readings in a
# row are below MIN_FREE_MB. Unknown readings neither count nor reset the run.
check_memory() {
  case $1 in
    ''|*[!0-9]*) echo "memory guard: query failed, free memory unknown, will retry: ${2:-no detail}"; return 0 ;;
  esac
  if [ "$1" -lt "$MIN_FREE_MB" ]; then
    low=$((low + 1))
    echo "memory guard: $1 MB free, below $MIN_FREE_MB ($low of $LOW_LIMIT)"
  else
    low=0
  fi
  [ "$low" -lt "$LOW_LIMIT" ]
}
# ---- end guards ----

read -r ac plan mode <<< "$(ps_script "$POWER_QUERY")"
power_ok "$ac" "$plan" "$mode" || exit 2
mkdir -p "$B/bin" "$B/data" "$B/out" || exit 1
echo "working directory: $B"
if [ "$MODE" = sweep ]; then
  mkdir -p "$B/src"
  git -C "$REPO" archive HEAD | tar -x -C "$B/src"
  (cd "$B/src" && patch -p1 < "$REPO/bench/results/followup/fsync-timing.patch" &&
    go build -o "$B/bin/raftkv-timed" ./cmd/raftkv) || exit 1
  raftkv=$B/bin/raftkv-timed
else
  cp "$HOME/raftkv-bench/bin/raftkv" "$B/bin/raftkv" || exit 1
  raftkv=$B/bin/raftkv
fi
cp "$HOME/raftkv-bench/bin/bench" "$B/bin/bench" || exit 1
cp "$REPO/bench/results/followup/drive.py" "$B/drive.py"

ps_script "$SAMPLER" > "$B/out/monitor.txt" &
mon=$!
setsid python3 "$B/drive.py" "$MODE" "$B/out" "$raftkv" "$B/bin/bench" "$B/data" > "$B/out/drive.log" 2>&1 &
job=$!
stopped=
seen=0
while kill -0 $job 2>/dev/null; do
  sleep 10
  total=$(wc -l < "$B/out/monitor.txt")
  while [ -z "$stopped" ] && [ "$seen" -lt "$total" ]; do
    seen=$((seen + 1))
    read -r free _ why <<< "$(sed -n "${seen}p" "$B/out/monitor.txt" | tr -d '\r')"
    if ! check_memory "$free" "$why"; then
      stopped="Windows free memory below $MIN_FREE_MB MB, last $free MB"
      kill -- -$job; pkill -f "$B/bin/"
    fi
  done
done
wait $job; status=$?
kill $mon 2>/dev/null
cat "$B/out/drive.log"
echo "AC samples: $(awk '$2 ~ /^True/' "$B/out/monitor.txt" | wc -l) of $(grep -c . "$B/out/monitor.txt"); lowest free MB: $(awk '$1 ~ /^[0-9]+$/ {print $1}' "$B/out/monitor.txt" | sort -n | head -1)" | tee "$B/out/guard.txt"
mkdir -p "$REPO/bench/results/followup/$MODE" && cp -r "$B/out/." "$REPO/bench/results/followup/$MODE/"
if [ -n "$stopped" ]; then echo "STOPPED: $stopped"; exit 3; fi
echo "$MODE exit $status"
exit $status
