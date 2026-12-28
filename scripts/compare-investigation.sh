#!/usr/bin/env bash
# Identical archive fixtures in isolated checkouts, sequential runs.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off KF_INVESTIGATION=1 KF_SCALE_TERMS="${KF_SCALE_TERMS:-10000000}"
[[ "$KF_SCALE_TERMS" =~ ^[1-9][0-9]{3,}$ ]] || exit 2
base=562e5ebe957dabee4d2bbee5a6db176889fd6da8
candidate=$(git rev-parse HEAD)
out=$(mktemp -d "${TMPDIR:-/tmp}/kf-investigation.XXXXXXXX")
out=$(cd "$out" && pwd)
work=$(mktemp -d "$out/src.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
echo "Logs in $out"
printf 'base=%s\ncandidate=%s\n' "$base" "$candidate" > "$out/results.txt"
go version >> "$out/results.txt"
for side in base candidate; do
  mkdir "$work/$side"
  git archive -o "$work/src.tar" "${!side}"
  tar -xf "$work/src.tar" -C "$work/$side"
done
cp "$work/candidate/semantic/"{agents_bench,investigation_scale}_test.go "$work/base/semantic/"
for side in base candidate; do
  (cd "$work/$side" && go test ./semantic -run '^TestAgentPoolScale$' -count=1 -timeout=30m -v) > "$out/$side.log" 2>&1 || { tail "$out/$side.log"; exit 1; }
  echo "$side" >> "$out/results.txt"
  grep -E 'terms=.*root=|agents=.*shared=|^--- PASS' "$out/$side.log" | tee -a "$out/results.txt"
done
[[ $(grep 'terms=.*root=' "$out/results.txt" | sort -u | wc -l) -eq 1 ]]
(cd "$work/candidate" && go test ./semantic -run '^TestSharedInvestigation$' -count=3 -v) > "$out/http.log" 2>&1 || { tail "$out/http.log"; exit 1; }
grep 'A2A agents=' "$out/http.log" | tee -a "$out/results.txt"
