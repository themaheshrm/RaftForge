#!/usr/bin/env bash
# The benchmark in WSL2, with data directories on ext4. Run from a clean
# checkout: run.sh <directory holding run.sh and open70.py>
# It refuses to start on battery, or unless the power mode is Best performance
# or the power plan is High performance.
# It stops itself after 3 consecutive readings of Windows free memory below
# 700 MB. A failed memory query is "unknown", not a reading.
set -u
export PATH=$HOME/go-sdk/go/bin:$PATH
SCRIPTS=$1
B=$HOME/raftkv-bench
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

[ -z "$(git status --porcelain)" ] || { echo "dirty checkout"; exit 1; }
# Checked before anything is deleted or built.
read -r ac plan mode <<< "$(ps_script "$POWER_QUERY")"
power_ok "$ac" "$plan" "$mode" || exit 2
rm -rf "$B" && mkdir -p "$B/bin" "$B/data" "$B/results"
go build -o "$B/bin/raftkv" ./cmd/raftkv && go build -o "$B/bin/bench" ./cmd/bench || exit 1
cp "$SCRIPTS/run.sh" "$SCRIPTS/open70.py" "$B/results/"

win() { $PS -NoProfile -Command "$1" | tr -d '\r'; }
{
  echo "# Benchmark environment"
  echo
  echo "- commit: $(git rev-parse --short HEAD)"
  echo "- started: $(date -u +%FT%TZ)"
  echo "- CPU: $(win '(Get-CimInstance Win32_Processor).Name'), $(win 'Get-CimInstance Win32_Processor | % {"$($_.NumberOfCores) cores, $($_.NumberOfLogicalProcessors) threads"}')"
  echo "- RAM: $(win '"{0:N1} GB" -f ((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB)'); WSL2 VM: $(free -h | awk '/Mem:/{print $2}')"
  echo "- disk: $(win 'Get-PhysicalDisk | % {"$($_.FriendlyName), $($_.MediaType), $($_.BusType)"}')"
  echo "- OS: $(win 'Get-CimInstance Win32_OperatingSystem | % {"$($_.Caption) $($_.Version)"}')"
  echo "- WSL: $(/mnt/c/Windows/System32/wsl.exe --version | tr -d '\0\r' | head -1 | awk '{print $NF}'), $(. /etc/os-release; echo "$PRETTY_NAME"), kernel $(uname -r)"
  echo "- Go: $(go version | cut -d' ' -f3-)"
  echo "- data directory: $B/data ($(df -T "$B/data" | awk 'NR==2{print $2}'))"
  echo "- fsync: on (the WAL always fsyncs; raftkv has no option to turn it off). --group-sync only sets how many writes share one fsync."
  echo "- power plan: $(win 'powercfg /getactivescheme' | sed 's/.*(\(.*\)).*/\1/')"
  echo "- power mode at start: $([ "$mode" = "$BEST_PERF_MODE" ] && echo "Best performance" || echo "$mode"), on AC"
  echo "- all nodes and the load generator share this one machine; the network is loopback"
} > "$B/results/environment.md"

# One long-lived PowerShell samples free memory (MB) and AC power.
ps_script "$SAMPLER" > "$B/monitor.txt" &
mon=$!

setsid bash -c '
  set -e
  B=$HOME/raftkv-bench
  $B/bin/bench suite -reps 5 -raftkv $B/bin/raftkv -data $B/data -out $B/results
  python3 $B/results/open70.py $B/results $B/bin/raftkv $B/bin/bench $B/data
  $B/bin/bench profile -raftkv $B/bin/raftkv -data $B/data -out $B/results
' > "$B/results/run.log" 2>&1 &
job=$!
stopped=
seen=0
while kill -0 $job 2>/dev/null; do
  sleep 10
  # Each sample is judged once, however often this loop wakes.
  total=$(wc -l < "$B/monitor.txt")
  while [ -z "$stopped" ] && [ "$seen" -lt "$total" ]; do
    seen=$((seen + 1))
    read -r free _ why <<< "$(sed -n "${seen}p" "$B/monitor.txt" | tr -d '\r')"
    if ! check_memory "$free" "$why"; then
      stopped="Windows free memory below $MIN_FREE_MB MB for $LOW_LIMIT readings in a row, last $free MB"
      kill -- -$job; pkill -f "$B/bin/"
    fi
  done
done
wait $job; status=$?
kill $mon 2>/dev/null
samples=$(grep -c . "$B/monitor.txt")
{
  echo "- finished: $(date -u +%FT%TZ)"
  echo "- AC power: $(awk '$2 ~ /^True/' "$B/monitor.txt" | wc -l) of $samples samples (one per 15 s) on AC, $(awk '$2 ~ /^unknown/' "$B/monitor.txt" | wc -l) unknown"
  echo "- lowest Windows free memory seen: $(awk '$1 ~ /^[0-9]+$/ {print $1}' "$B/monitor.txt" | sort -n | head -1) MB ($(awk '$1 == "unknown"' "$B/monitor.txt" | wc -l) failed queries)"
} >> "$B/results/environment.md"
tail -5 "$B/results/run.log"
cat "$B/results/environment.md"
if [ -n "$stopped" ]; then echo "STOPPED: $stopped"; exit 3; fi
echo "benchmark exit $status"
exit $status
