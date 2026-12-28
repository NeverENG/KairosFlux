#!/usr/bin/env bash
# One real SSTable tree, two isolated binaries, paired seeds, alternating order.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off KF_SCALE_TERMS="${KF_SCALE_TERMS:-10000000}"
[[ "$KF_SCALE_TERMS" =~ ^[1-9][0-9]{3,}$ ]] || exit 2
base=822753937530e3cd234cee795e8a4f9f1c2488f2
candidate=$(git rev-parse HEAD)
out=$(mktemp -d "${TMPDIR:-/tmp}/kf-execution.XXXXXXXX")
out=$(cd "$out" && pwd)
work=$(mktemp -d "$out/work.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
export KF_EXECUTION_DIR="$work"
echo "Logs in $out"
printf 'base=%s\ncandidate=%s\n' "$base" "$candidate" >"$out/results.txt"
go version >>"$out/results.txt"
for side in base candidate; do
  mkdir "$work/$side"
  git archive -o "$work/src.tar" "${!side}"
  tar -xf "$work/src.tar" -C "$work/$side"
done
cp "$work/candidate/semantic/"{agents_bench,investigation_scale,execution_scale}_test.go "$work/base/semantic/"
for side in base candidate; do
  (cd "$work/$side" && go test -c -o "$work/$side.test" ./semantic)
done
run_test() {
  local side=$1 test=$2 log=$3
  (cd "$work/$side/semantic" && "$work/$side.test" -test.run "^$test$" -test.v -test.timeout=15m) >"$out/$log.log" 2>&1 || { tail "$out/$log.log"; exit 1; }
}
run_test base TestBuildExecutionFixture build
grep 'terms=.*root=' "$out/build.log" >>"$out/results.txt"
for test in TestExecutionRound TestExecutionReopen; do
  for round in {1..6}; do
    export KF_EXECUTION_ROUND=$round
    order=(base candidate)
    if (( round % 2 == 0 )); then order=(candidate base); fi
    for side in "${order[@]}"; do
      log="$test-$round-$side"
      run_test "$side" "$test" "$log"
      echo "round=$round side=$side" | tee -a "$out/results.txt"
      grep 'agents=.*shared=' "$out/$log.log" >>"$out/results.txt"
      expected=12
      if [[ "$test" == TestExecutionReopen ]]; then expected=3; fi
      [[ $(grep -c 'agents=.*shared=' "$out/$log.log") -eq $expected ]]
    done
  done
done
