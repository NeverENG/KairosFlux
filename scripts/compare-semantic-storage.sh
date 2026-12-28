#!/usr/bin/env bash
# Compare the committed tree to flat pages or eager recovery, outside the checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
export KF_SCALE_TERMS="${KF_SCALE_TERMS:-10000000}" GOWORK=off
[[ "$KF_SCALE_TERMS" =~ ^[1-9][0-9]{3,}$ ]] || { echo "KF_SCALE_TERMS must be >= 1000" >&2; exit 2; }
mode=${1:-flat}
case "$mode" in
 flat) base=7d374c4c7395094b68d7aa40f0c9e6df008f723d ;;
 recovery) base=d4962b497892706c93e131604c8aa225047cf39a ;;
 *) echo "usage: $0 [flat|recovery]" >&2; exit 2 ;;
esac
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
if [[ "$mode" == recovery ]]; then
  # Instrument the previous implementation at the same archive boundary.
  fixture="$work/base/semantic/incremental_bench_test.go"
  awk '
    /var col savedColumn/ {
      print "a=&meteredArchive{Engine:db}"
      print "t.Logf(\"engine open %v\", time.Since(start));readStart:=time.Now()"
    }
    {sub(/readSurvey[(]db, last/, "readSurvey(a, last");sub(/col.restore[(]t.Context[(][)], db/, "col.restore(t.Context(), a")}
    /resumed.setCount/ {print "editStart:=time.Now()"}
    /if a.reads.Load/ {print "t.Logf(\"edit elapsed=%v\",time.Since(editStart))"}
    /walk[(]prev, 1[)]/ {print "coldStart:=time.Now()"}
    {print}
    /tree, err := col.restore/ {print "t.Logf(\"first count=%d reads=%d elapsed=%v\",col.Tokens[\"303\"],a.reads.Load(),time.Since(readStart))"}
    /walk[(]prev, 1[)]/ {print "t.Logf(\"cold graph=%v reads=%d\",time.Since(coldStart),a.reads.Load())"}
  ' "$fixture" >"$fixture.tmp"
  mv "$fixture.tmp" "$fixture"
else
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
fi
for side in base candidate; do
  echo "$side"
  (cd "$work/$side" && go test ./semantic -count=1 -timeout=30m -run '^TestIncrementalScale$' -v) >"$results/$side.log" 2>&1 || {
    tail -40 "$results/$side.log" >&2
    exit 1
  }
  grep -E 'incremental_bench_test.go:|^--- PASS' "$results/$side.log"
done
if [[ "$mode" == recovery ]]; then
  cp "$work/candidate/workplace/publication_bench_test.go" "$work/base/workplace/"
  for side in base candidate; do
    echo "publication $side"
    (cd "$work/$side" && KF_PUBLICATION_PROBE=1 go test ./workplace -count=1 -run '^TestPublicationDuringInventory$' -v) >"$results/$side-publication.log" 2>&1 || {
      tail -40 "$results/$side-publication.log" >&2
      exit 1
    }
    grep -E 'publication_bench_test.go:|^--- PASS' "$results/$side-publication.log"
  done
fi
