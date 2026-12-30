#!/usr/bin/env bash
# 用两个 Git 工作树、真实 Go 编译器和精简 lint 驱动检查编译与回收。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
python3 -B scripts/go_cache_test.py
work=$(mktemp -d "$PWD/tmp/build-cache.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
unset MAKEFLAGS MAKEOVERRIDES MFLAGS GNUMAKEFLAGS GOCACHEPROG GITHUB_ACTIONS GOFLAGS GODEBUG
export GOTOOLCHAIN GOMODCACHE
GOTOOLCHAIN=$(go env GOVERSION)
GOMODCACHE=$(go env GOMODCACHE)
export GOCACHE="$work/cache" TMPDIR="$work" GOWORK=off GOENV=off
repo=$work/repo
mkdir -p "$repo"/{scripts,tools/{actionlint,lefthook},lib,caller,other}
cp Makefile "$repo/"
cp scripts/install-{go-tools,cache}.sh "$repo/scripts/"
cp scripts/go_cache.py "$repo/scripts/"
cd "$repo"
git init -q -b main
printf 'module example.org/cache\n\ngo %s\n' "$(go env GOVERSION | sed 's/^go//')" >go.mod
touch tools/{,actionlint/,lefthook/}go.{mod,sum}
echo 'package lib; const Value = 1' >lib/lib.go
echo 'package other; const Value = 1' >other/other.go
echo 'package caller; import "example.org/cache/lib"; const Result = lib.Value' >caller/caller.go
git add -f .
git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
git worktree add -q --detach "$work/linked"
prepare() {
  mkdir -p .cache/tools/bin
  cat >.cache/tools/bin/golangci-lint <<'DRIVER'
#!/usr/bin/env bash
set -eu
[[ $PWD == */tools ]] || exec go build -x ./...
DRIVER
  chmod +x .cache/tools/bin/golangci-lint
  touch .cache/tools/bin/.stamp
}
build() {
  make lint-go MODULE_PKGS=./... >"$work/log" 2>&1 || { cat "$work/log" >&2; exit 1; }
}
compile_list() {
  sed -n 's|.*/compile .* -p example.org/cache/\([^ ]*\) .*|\1|p' "$work/log" | LC_ALL=C sort
}
snapshot() {
  python3 -B - "$GOCACHE" <<'PY'
import sqlite3
import sys
from pathlib import Path

directory, = (Path(sys.argv[1]) / "starling-v1").iterdir()
db = sqlite3.connect(directory / "index.sqlite")
for key, digest in db.execute("SELECT key,digest FROM actions ORDER BY key"):
    print(key.hex(), digest.hex())
for path in sorted((directory / "objects").iterdir()):
    print(path.name)
PY
}
prepare
build
diff -u <(printf '%s\n' caller lib other) <(compile_list)
snapshot >"$work/initial"
[[ -s $work/initial ]]
(
  cd "$work/linked"
  prepare
  build
  if [[ -n $(compile_list) ]]; then echo '✗ 相同输入在新工作树重复编译'; compile_list; exit 1; fi
  snapshot >"$work/shared"
  cmp "$work/initial" "$work/shared"
  echo 'package lib; const Value = 2' >lib/lib.go
  build
  diff -u <(printf '%s\n' caller lib) <(compile_list)
  snapshot >"$work/changed"
  if cmp -s "$work/changed" "$work/shared"; then echo '✗ 修改后没有缓存新结果'; exit 1; fi
)
git worktree remove --force "$work/linked"
build
[[ -z $(compile_list) ]] || { echo '✗ 清理时移除了共享缓存'; exit 1; }
snapshot >"$work/clean"
cmp "$work/initial" "$work/clean"
echo '✓ 关联工作树复用 Go 编译产物，变更仅重编受影响包，删除后回收独占缓存'
