#!/usr/bin/env bash
# Compare the committed tree to the flat histogram archive, outside the checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
export KF_SCALE_TERMS="${KF_SCALE_TERMS:-10000000}" GOWORK=off
[[ "$KF_SCALE_TERMS" =~ ^[1-9][0-9]{3,}$ ]] || { echo "KF_SCALE_TERMS must be >= 1000" >&2; exit 2; }
base=7d374c4c7395094b68d7aa40f0c9e6df008f723d
candidate=$(git rev-parse HEAD)
results=$(mktemp -d "${TMPDIR:-/tmp}/kf-semantic.XXXXXXXX")
results=$(cd "$results" && pwd)
work=$(mktemp -d "$results/build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
echo "Logs in $results"
printf 'baseline=%s\ncandidate=%s\nterms=%s\n' "$base" "$candidate" "$KF_SCALE_TERMS" >"$results/run.txt"
go version >>"$results/run.txt"
for side in base candidate; do
  mkdir "$work/$side"
  git archive -o "$work/source.tar" "${!side}"
  tar -xf "$work/source.tar" -C "$work/$side"
done
# Use the same timed writer on both revisions. The radix recovery and
# reachability checks following the timed section only exist on the new tree.
awk '/"runtime"|internal\/maintenance/ {next}
     /if err := db.Close\(\)/ {print "_ = last }"; exit}
     {print}' "$work/candidate/semantic/incremental_bench_test.go" >"$work/base/semantic/incremental_bench_test.go"
cat >"$work/base/semantic/scale_adapter_test.go" <<'GO'
package semantic

import (
 "context"
 "github.com/ChronoBrew/KairosFlux/evidence"
)

func(c *column)setCount(k string,n int){c.counts[k]=n}
func(c *column)persist(ctx context.Context,a evidence.Archive)(savedColumn,error){return sealColumn(ctx,a,c)}
GO
for side in base candidate; do
  echo "$side"
  (cd "$work/$side" && go test ./semantic -count=1 -timeout=30m -run '^TestIncrementalScale$' -v) >"$results/$side.log" 2>&1 || {
    tail -40 "$results/$side.log" >&2
    exit 1
  }
  grep -E 'incremental_bench_test.go:|^--- PASS' "$results/$side.log"
done
