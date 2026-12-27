#!/usr/bin/env bash
# Run one fixed ten-million-key comparison from the repository history.
# Usage: bash scripts/compare-ten-million.sh cycle|mixed|mixed-final|burst
# Raw logs and samples stay in a fresh directory. No checkout or live DB.
set -euo pipefail
baseline=bd192a05041537d53b8deb32723003a2a8f512a6
candidate=04a7771c48196d6079ef3bc460f9fd1f0b29c977
final=f70f57fd6f6b3142a90e30557b13e29f21b48251
order=(base-1 current-1 current-2 base-2)
memory=6GiB
mode=${1:-}
case "$mode" in
  cycle) package=semantic; fixture=semantic/index_cycle_test.go
         bench=BenchmarkSemanticCycleTenMillion; iterations=1; timeout=180 ;;
  mixed|mixed-final)
         if [[ $mode == mixed-final ]]; then candidate=$final; mode=mixed; fi
         package=skills/selection; fixture=skills/selection/mixed_bench_test.go
         bench=BenchmarkMixedTenMillion; iterations=200; timeout=140 ;;
  burst) package=skills/selection; fixture=skills/selection/burst_bench_test.go
         bench=BenchmarkBurstTenMillion; iterations=1; timeout=135
         baseline=22feb8c9a770585f1b453c8d9d4d87d9a483640f
         candidate=$final; memory=2GiB
         order=(current-1 base-1 base-2 current-2) ;;
  *) echo "usage: $0 cycle|mixed|mixed-final|burst" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
case "$(uname -s)" in
  Darwin) time_flag=-l ;;
  Linux) time_flag=-v ;;
  *) echo "requires macOS or Linux with /usr/bin/time" >&2; exit 2 ;;
esac
export LC_ALL=C GOWORK=off
dir=$(mktemp -d "${TMPDIR:-/tmp}/kf-$1.XXXXXXXX")
dir=$(cd "$dir" && pwd)
echo "Results in $dir"
work=$(mktemp -d "$dir/build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
export TMPDIR="$work"
{
  echo "$mode $baseline $candidate"
  go version
  uname -sm
  echo "GOMAXPROCS=${GOMAXPROCS:-default} GOMEMLIMIT=$memory"
} | tee "$dir/environment.txt"

for name in base current; do
  ref=$baseline
  if [[ $name == current ]]; then ref=$candidate; fi
  src="$work/$name"
  mkdir -p "$src/internal/benchdata"
  git archive --output="$work/src.tar" "$ref"
  tar -xf "$work/src.tar" -C "$src"
  if [[ $name == base && $mode != burst ]]; then
    git show "$candidate:internal/benchdata/profiles.go" > "$src/internal/benchdata/profiles.go"
    # The baseline lacks this option. The mixed run passes its zero value.
    git show "$candidate:$fixture" | sed 's/, MemTableMaxInflightBytes: budget//' > "$src/$fixture"
  fi
  (cd "$src" && go test -c -o "$work/$name.test" "./$package")
done

for label in "${order[@]}"; do
  name=${label%-*}
  log=$dir/$label.log
  if (( $(df -Pk "$work" | awk 'END{print $4}') < 6*1024*1024 )); then
    echo "Less than 6 GiB free on test volume" >&2; exit 1
  fi
  echo "$(date -u '+%FT%TZ') $label"
  GOMEMLIMIT=$memory /usr/bin/time "$time_flag" "$work/$name.test" \
    -test.run '^$' -test.bench "^$bench$" -test.benchtime="${iterations}x" \
    -test.timeout="${timeout}s" -test.v -test.benchmem >"$log" 2>&1 &
  runner=$!
  while kill -0 "$runner" 2>/dev/null; do
    date -u '+%FT%TZ'
    ps -Ao pid,ppid,rss,comm | awk -v p="$runner" '$2==p {print "pid=" $1, "rssKiB=" $3}'
    df -Pk "$work" | awk 'END{print "availableKiB=" $4}'
    sleep 3
  done >"$dir/$label.metrics"
  if ! wait "$runner"; then tail -20 "$log" >&2; exit 1; fi
  grep -x 'PASS' "$log"
  if [[ $mode == burst ]]; then
    grep "checked=672 versions=1600 " "$log"
  elif [[ $mode == cycle ]]; then
    grep 'reopened=101$' "$log"
  else
    grep 'verified 201 source versions and archived snapshots after reopen' "$log"
  fi
done
