#!/usr/bin/env bash
# 用真实 go build 检查关联工作树的工具版本，所有候选和故障均在临时仓库内。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/worktree-cache.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
mkdir -p "$work"/{tools/cmd/probe,scripts,bin,tmp}
cp Makefile "$work/"
cp scripts/install-*.sh "$work/scripts/"
cp .cache/tools/bin/squawk "$work/bin/"
export TMPDIR="$work/tmp" PATH="$work/bin:$PATH"
cd "$work"
git init -q -b main
printf 'module example.org/tools\n\ngo %s\n' "$(go env GOVERSION | sed 's/^go//')" >tools/go.mod
touch tools/go.sum
source_version() {
  printf 'package main\nfunc main() { println("%s") }\n' "$1" >tools/cmd/probe/main.go
}
source_version first
git add -f -- Makefile scripts tools
git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
git worktree add -q --detach linked
cache=$work/.git/starling-cache
bin=.cache/tools/bin
build() {
  GOFLAGS=-x make -B "$PWD/$bin/.stamp" TOOL_PKGS=./cmd/probe ISOLATED_TOOL_DIRS= >build.log 2>&1 ||
    { cat build.log >&2; return 1; }
}
verify() {
  [[ $("$bin/probe" 2>&1) == "$1" ]] || { echo "✗ 工具版本应为 $1"; exit 1; }
}
build
verify first
grep -q '/link ' build.log
(
  cd linked
  build
  verify first
  if grep -q '/link ' build.log; then echo '✗ 相同工具重复链接'; exit 1; fi
  [[ ! "$bin/probe" -ef "../$bin/probe" && ! "$bin/probe" -ef "$cache/go/probe" ]]
  source_version second
  build
  verify second
)
verify first
build
verify first
# 文件头的构建标识仍在，损坏的候选不能安装。
echo damage >>"$cache/go/probe"
build
cmp "$bin/probe" "$cache/go/probe"
grep -q '/link ' build.log
cp "$bin/probe" saved
echo invalid >tools/cmd/probe/main.go
if build 2>error; then echo '✗ 构建失败不能命中'; exit 1; fi
grep -q main.go error
cmp saved "$bin/probe"
cmp saved "$cache/go/probe"
source_version retry
build
verify retry

# 旧进程已取本地快照，较新的发布不能改变它将要安装的工具。
mkfifo ready resume
cat >bin/hold-go <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $3 == build ]]; then
  timeout 15 sh -c 'echo ready >ready'
  timeout 30 cat resume >/dev/null
fi
exec go "$@"
EOF
chmod +x bin/hold-go
GO="$work/bin/hold-go" build &
pid=$!
timeout 15 cat ready >/dev/null
(cd linked; build; verify second)
timeout 15 sh -c 'echo resume >resume'
wait "$pid"
verify retry
(cd linked; verify second)

# 写入临时文件和提交时分别失败，旧候选及安装副本都应完好。
cp "$cache/go/probe" saved
export REAL_CP REAL_MV
REAL_CP=$(command -v cp)
REAL_MV=$(command -v mv)
cat >bin/cp <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ ${FAIL_AT:-} == write && $2 == */.publish.*/probe ]]; then
  echo partial >"$2"
  echo '模拟写入失败' >&2
  exit 1
fi
exec "$REAL_CP" "$@"
EOF
cat >bin/mv <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ ${FAIL_AT:-} == rename && $1 == */.publish.*/probe ]]; then
  echo '模拟提交失败' >&2
  exit 1
fi
exec "$REAL_MV" "$@"
EOF
chmod +x bin/cp bin/mv
source_version recovered
for stage in write rename; do
  if FAIL_AT=$stage build 2>error || ! grep -Eq '模拟(写入|提交)失败' error; then
    echo "✗ 发布 $stage 失败没有阻断工具安装"; exit 1
  fi
  cmp saved "$cache/go/probe"
  verify retry
  [[ -z $(find "$cache" -name '.publish.*' -print -quit) ]]
done
build
verify recovered

mv "$bin/probe" previous
mkdir "$bin/probe"
rm "$bin/.stamp"
if build 2>error || [[ -e $bin/.stamp || -e $bin/probe/probe ]]; then
  echo '✗ 工具目标是目录时不能报告安装成功'; exit 1
fi
rmdir "$bin/probe"
build
verify recovered

# 使用已校验的本地副本填充下载缓存，第二个工作树不访问网络。
printf '%s\n' '#!/usr/bin/env bash' 'echo 意外下载 >&2; exit 1' >bin/curl
chmod +x bin/curl
cp bin/squawk "$bin/"
scripts/install-deploy-lint.sh squawk "$bin"
(
  cd linked
  scripts/install-deploy-lint.sh squawk "$bin"
  cmp "$bin/squawk" ../bin/squawk
  [[ ! "$bin/squawk" -ef "../$bin/squawk" ]]
)
echo '✓ 关联工作树复用工具，版本、完整性、失败与重试隔离'
