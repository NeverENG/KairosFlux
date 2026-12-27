#!/usr/bin/env bash
# Run one fixed ten-million-key comparison from the repository history.
# Usage: bash scripts/compare-ten-million.sh cycle|mixed
# Raw logs and samples stay in a fresh directory. No checkout or live DB.
set -euo pipefail
case "${1:-}" in
  cycle) package=semantic; fixture=semantic/index_cycle_test.go
         bench=BenchmarkSemanticCycleTenMillion; iterations=1; timeout=180 ;;
  mixed) package=skills/selection; fixture=skills/selection/mixed_bench_test.go
         bench=BenchmarkMixedTenMillion; iterations=200; timeout=140 ;;
  *) echo "usage: $0 cycle|mixed" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
baseline=bd192a05041537d53b8deb32723003a2a8f512a6
candidate=04a7771c48196d6079ef3bc460f9fd1f0b29c977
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
  echo "$1 $baseline $candidate"
  go version
  uname -sm
  echo "GOMAXPROCS=${GOMAXPROCS:-default} GOMEMLIMIT=6GiB"
} | tee "$dir/environment.txt"

for name in base current; do
  ref=$baseline
  if [[ $name == current ]]; then ref=$candidate; fi
  src="$work/$name"
  mkdir -p "$src/internal/benchdata"
  git archive --output="$work/src.tar" "$ref"
  tar -xf "$work/src.tar" -C "$src"
  if [[ $name == base ]]; then
    git show "$candidate:internal/benchdata/profiles.go" > "$src/internal/benchdata/profiles.go"
    # The baseline lacks this option. The mixed run passes its zero value.
    git show "$candidate:$fixture" | sed 's/, MemTableMaxInflightBytes: budget//' > "$src/$fixture"
  fi
  (cd "$src" && go test -c -o "$work/$name.test" "./$package")
done

for label in base-1 current-1 current-2 base-2; do
  name=${label%-*}
  log=$dir/$label.log
  if (( $(df -Pk "$work" | awk 'END{print $4}') < 6*1024*1024 )); then
    echo "Less than 6 GiB free on test volume" >&2; exit 1
  fi
  echo "$(date -u '+%FT%TZ') $label"
  GOMEMLIMIT=6GiB /usr/bin/time "$time_flag" "$work/$name.test" \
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
  if [[ $1 == cycle ]]; then
    grep 'reopened=101$' "$log"
  else
    grep 'verified 201 source versions and archived snapshots after reopen' "$log"
  fi
done
