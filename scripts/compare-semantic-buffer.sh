#!/usr/bin/env bash
# Compare the committed tree to lazy storage, outside the checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
export KF_SCALE_TERMS="${KF_SCALE_TERMS:-10000000}" GOWORK=off
[[ "$KF_SCALE_TERMS" =~ ^[1-9][0-9]{3,}$ ]] || { echo "KF_SCALE_TERMS must be >= 1000" >&2; exit 2; }
base=4c3645bfd0f4a195828e093d095b82e7fef2343a
candidate=$(git rev-parse HEAD)
results=$(mktemp -d "${TMPDIR:-/tmp}/kf-buffer.XXXXXXXX")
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
export KF_INVESTIGATION=0
cp "$work/candidate/semantic/"{agents_bench,investigation_scale}_test.go "$work/base/semantic/"
cat >"$work/base/semantic/probe_test.go" <<'GO'
package semantic
import("fmt";kf "github.com/ChronoBrew/KairosFlux")
func agentProbe(db *kf.Engine,id string,e Endpoint,_ string)(probeFunc,func()string){
 a:=&meteredArchive{Engine:db}
 return serialAgent(a,id,e),func()string{return fmt.Sprintf("reads=%d",a.reads.Load())}
}
GO
for side in base candidate; do
  export KF_SERIAL_CONTROL=0
  if [[ "$side" == candidate ]]; then export KF_SERIAL_CONTROL=1; fi
  (cd "$work/$side" && go test ./semantic -run '^TestAgentPoolScale$' -count=1 -timeout=30m -v) >"$results/$side.log" 2>&1 || { tail "$results/$side.log"; exit 1; }
  echo "$side" >>"$results/run.txt"
  grep -E 'terms=.*root=|agents=|^--- PASS' "$results/$side.log" | tee -a "$results/run.txt"
done
[[ $(grep 'terms=.*root=' "$results/run.txt" | sort -u | wc -l) -eq 1 ]]
