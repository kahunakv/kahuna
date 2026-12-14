#!/usr/bin/env bash
#
# Determinism boundary check for Kahuna.Core.
#
# A simulated node reads time only through its node clock (Kahuna.Core/Time/NodeClock.cs): elapsed time from
# the Kommander tick source, wall time, and a TimeProvider for delays and timeouts. A direct read of the process
# clock in the core library makes a simulated run depend on real time, and nothing fails when that happens: the
# run passes and stops being reproducible.
#
# This script fails when a file of Kahuna.Core reads the process clock directly more often than the baseline
# accepts. It is a text check, so it runs in CI with no toolchain of its own.
#
# Approved classes (the only files that may read the process clock):
#   Kahuna.Core/Time/NodeClock.cs               the node clock; its system instance reads the process clocks
#   Kahuna.Core/Time/ProcessClock.cs            process-wide time for work that belongs to no node
#   Kahuna.Core/Time/TickSourceTimeProvider.cs  the TimeProvider of a simulated node clock
# Latency that only feeds metrics and logs goes through Kommander.Diagnostics.ValueStopwatch, which this check
# does not count.
#
# Usage:
#   scripts/check-determinism-boundary.sh          check the repository
#   scripts/check-determinism-boundary.sh --list   print every match that is not in an approved class

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

SCAN_PATHS=(
  "Kahuna.Core"
)

ALLOWED_FILES=(
  "Kahuna.Core/Time/NodeClock.cs"
  "Kahuna.Core/Time/ProcessClock.cs"
  "Kahuna.Core/Time/TickSourceTimeProvider.cs"
)

# Each entry is "label|extended-regex". wall-clock-ticks matches the bare Stopwatch name only, so
# ValueStopwatch.GetTimestamp, the approved measurement class, does not count.
PATTERNS=(
  "wall-clock-ticks|(^|[^[:alnum:]_])Stopwatch[[:space:]]*\.[[:space:]]*(GetTimestamp|StartNew)[[:space:]]*\("
  "tick-count|Environment[[:space:]]*\.[[:space:]]*TickCount(64)?([^[:alnum:]_]|$)"
  "wall-clock-date|(DateTime|DateTimeOffset)[[:space:]]*\.[[:space:]]*(UtcNow|Now)([^[:alnum:]_]|$)"
  "wall-clock-sleep|(Task[[:space:]]*\.[[:space:]]*Delay|Thread[[:space:]]*\.[[:space:]]*Sleep)[[:space:]]*\("
  "system-time-provider|TimeProvider[[:space:]]*\.[[:space:]]*System([^[:alnum:]_]|$)"
)

LIST_ONLY=0
if [[ "${1:-}" == "--list" ]]; then
  LIST_ONLY=1
fi

is_allowed_file() {
  local candidate="$1"
  local allowed
  for allowed in "${ALLOWED_FILES[@]}"; do
    [[ "$candidate" == "$allowed" ]] && return 0
  done
  return 1
}

BASELINE_FILE="scripts/determinism-boundary-baseline.txt"

collect() {
  local label regex path
  for entry in "${PATTERNS[@]}"; do
    label="${entry%%|*}"
    regex="${entry#*|}"
    for path in "${SCAN_PATHS[@]}"; do
      [[ -e "$path" ]] || continue
      # -H keeps the file name on every line; GNU grep omits it when it searches one file.
      grep -rHEIn --include='*.cs' --exclude-dir=obj --exclude-dir=bin "$regex" "$path" 2>/dev/null | while IFS= read -r hit; do
        local file="${hit%%:*}"
        local rest="${hit#*:}"
        local text="${rest#*:}"
        is_allowed_file "$file" && continue
        # A comment line names the call; it does not make it.
        [[ "$text" =~ ^[[:space:]]*// ]] && continue
        printf '%s\t%s\n' "$label" "$hit"
      done
    done
  done
}

MATCHES="$(collect | sort -u || true)"

if [[ "$LIST_ONLY" -eq 1 ]]; then
  printf '%s\n' "$MATCHES"
  exit 0
fi

CURRENT="$(printf '%s\n' "$MATCHES" \
  | awk -F'\t' 'NF>=2 { split($2, parts, ":"); print parts[1] "|" $1 }' \
  | sort | uniq -c | awk '{ print $2 " " $1 }' | sort)"

if [[ ! -f "$BASELINE_FILE" ]]; then
  echo "Determinism boundary: no baseline at $BASELINE_FILE."
  echo "Write the current counts there to accept them:"
  printf '%s\n' "$CURRENT"
  exit 1
fi

BASELINE="$(grep -vE '^[[:space:]]*(#|$)' "$BASELINE_FILE" | sort)"

FAILED=0
while read -r key count; do
  [[ -z "${key:-}" ]] && continue
  allowed_count="$(awk -v k="$key" '$1 == k { print $2 }' <<<"$BASELINE")"
  allowed_count="${allowed_count:-0}"
  if (( count > allowed_count )); then
    echo "FAIL  $key: $count occurrences, the baseline allows $allowed_count."
    FAILED=1
  fi
done <<<"$CURRENT"

if (( FAILED )); then
  cat <<'EOF'

A file of Kahuna.Core gained a direct read of the process clock.
Read the node clock instead (KahunaConfiguration.Clock, a NodeClock), or ProcessClock for work that belongs to
no node. A read that only measures latency for a metric or a log goes through ValueStopwatch. If the read cannot
change a decision and none of these fits, raise its count in scripts/determinism-boundary-baseline.txt in the
same change and say why.

Run 'scripts/check-determinism-boundary.sh --list' to see every match.
EOF
  exit 1
fi

echo "Determinism boundary: OK (no file of Kahuna.Core exceeds its baseline)."
