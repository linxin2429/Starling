#!/usr/bin/env bash
# 由 test/load/pipeline/environment.sh exec 调用，复用压测项目的互斥锁与环境校验。
set -euo pipefail
umask 077

if [[ ${IOT_TEST_SUITE:-} != load || ${IOT_LOAD_ROOT:-} != "$PWD" || $# != 1 ||
      ( ${1-} != quick && ${1-} != full ) ]]; then
  echo '请在仓库根目录执行 test/load/pipeline/environment.sh exec test/load/command/run.sh quick 或 full' >&2
  exit 2
fi

work=$(mktemp -d "$PWD/tmp/load/command-driver.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
export TMPDIR="$work" GOTMPDIR="$work"
CGO_ENABLED=0 "${GO:-go}" build -trimpath -o "$work/driver" ./test/load/command
chmod 0755 "$work/driver"
"$work/driver" "$1"
