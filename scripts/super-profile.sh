#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export KF_CHANGE_IDS
KF_CHANGE_IDS=$(git log -48 --format=%H)
if ! log=$(go test ./examples/superprofile -run '^TestChangeProfile$' -count=1 -v 2>&1); then
  echo "$log" >&2
  exit 1
fi
echo '本地演示 · Git 提交来自当前仓库，检查结果为模拟数据'
while read -r revision run; do
  printf '\n待补验  %s\n' "$(git show -s --format=%s "$revision")"
  printf '        %s 的检查未通过。请重新验证提交 %.10s。\n' "$run" "$revision"
done < <(printf '%s\n' "$log" | sed -n 's/^.*: TODO //p')
