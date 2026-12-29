#!/usr/bin/env bash
# 用可控的检查器验证快照、失败和发布顺序，不依赖 npm 或 Docker。
set -euo pipefail
unset CACHE_TEST_HOLD CACHE_TEST_IMPORT
cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/docs-cache.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
mkdir -p "$work/scripts" "$work/node_modules/"{globby,markdownlint-cli2}
cp scripts/docs-cache.mjs "$work/scripts/"
cd "$work"
tool=node_modules/markdownlint-cli2
echo '{"type":"module","name":"markdownlint-cli2","exports":{".":"./cli.mjs","./parsers/yaml":"./yaml.mjs"}}' >"$tool/package.json"
echo 'export default JSON.parse' >"$tool/yaml.mjs"
echo 'export const globby = async patterns => patterns.includes("!**/*.md") ? [] : ["a.md", "sub/b.md"]' >node_modules/globby/index.mjs
echo '{"main":"index.mjs"}' >node_modules/globby/package.json
echo 1 >node_modules/.package-lock.json
echo '{"globs":["**/*.md"],"ignores":[],"config":{}}' >.markdownlint-cli2.yaml
cat >"$tool/cli.mjs" <<'EOF'
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { basename } from "node:path";
if (process.env.CACHE_TEST_IMPORT) {
  writeFileSync("ready", "ready");
  readFileSync("resume");
}
export function main({ nonFileContents }) {
  if (!nonFileContents) { appendFileSync("calls", "full\n"); return 0; }
  for (const [file, text] of Object.entries(nonFileContents)) {
    appendFileSync("calls", basename(file) + " " + text.trim() + "\n");
    if (text.trim() === "bad") return 1;
  }
  if (process.env.CACHE_TEST_HOLD) {
    writeFileSync("ready", "ready");
    readFileSync("resume");
  }
  return 0;
}
EOF
check() {
  node scripts/docs-cache.mjs markdown "$tool/cli.mjs"
}
expect() {
  : >calls
  check
  diff -u <(printf '%s' "$1") calls
}
echo first >a.md
mkdir sub
echo second >sub/b.md
expect $'a.md first\nb.md second\n'
expect ''
echo bad >a.md
for _ in 1 2; do
  if check; then echo '✗ 失败结果不能命中'; exit 1; fi
done
echo fixed >a.md
expect $'a.md fixed\n'
echo 2 >node_modules/.package-lock.json
expect $'a.md fixed\nb.md second\n'
echo '{"globs":["**/*.md"],"ignores":[],"config":{"MD013":false}}' >.markdownlint-cli2.yaml
expect $'a.md fixed\nb.md second\n'
echo '{"globs":["**/*.md"],"customRules":["plugin"]}' >.markdownlint-cli2.yaml
expect $'full\n'
echo '{"globs":["**/*.md"],"ignores":[],"config":{}}' >.markdownlint-cli2.yaml
mkfifo ready resume
echo older >a.md
CACHE_TEST_HOLD=1 timeout 25 node scripts/docs-cache.mjs markdown "$tool/cli.mjs" &
pid=$!
timeout 15 cat ready >/dev/null
echo newer >a.md
expect $'a.md newer\nb.md second\n'
echo bad >a.md
timeout 15 sh -c 'echo resume >resume'
wait "$pid"
if check; then echo '✗ 后结束的旧检查误用了当前内容'; exit 1; fi
echo older >a.md
expect ''
echo changed >a.md
CACHE_TEST_IMPORT=1 timeout 25 node scripts/docs-cache.mjs markdown "$tool/cli.mjs" >tool.log 2>&1 &
pid=$!
timeout 15 cat ready >/dev/null
echo 3 >node_modules/.package-lock.json
timeout 15 sh -c 'echo resume >resume'
if wait "$pid" || ! grep -q '工具发生变化' tool.log; then
  echo '✗ 检查中替换依赖后不能发布成功结果'
  exit 1
fi
expect $'a.md changed\nb.md second\n'
# 在写入中途和替换清单时分别注入失败，上一份成功记录仍可用。
cat >fault.mjs <<'EOF'
import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
const stage = process.env.FAULT;
const write = fs.writeFileSync;
fs[stage] = (path) => {
  if (stage === "writeFileSync") write(path, "partial");
  throw new Error("模拟发布失败 " + stage);
};
syncBuiltinESMExports();
EOF
cp .cache/docs/Markdown saved
echo retry >a.md
for stage in writeFileSync renameSync; do
  if FAULT=$stage node --import ./fault.mjs scripts/docs-cache.mjs markdown "$tool/cli.mjs" >fault.log 2>&1 ||
      ! grep -q "模拟发布失败 $stage" fault.log; then
    echo "✗ $stage 失败必须报错"
    exit 1
  fi
  cmp saved .cache/docs/Markdown
  [[ -z $(find .cache/docs -name 'Markdown.*' -print -quit) ]]
done
expect $'a.md retry\n'
# 独立仓库不能看到已有记录。关联工作树只检查改过的文件。
git init -q -b main
git add -f -- scripts node_modules .markdownlint-cli2.yaml a.md sub/b.md
git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
git worktree add -q --detach linked
expect $'a.md retry\nb.md second\n'
(
  cd linked
  expect ''
  echo other >sub/b.md
  expect $'b.md other\n'
  echo bad >a.md
  if check; then echo '✗ 不能复用其他工作树中不同内容的结果'; exit 1; fi
)
expect $'b.md second\n'
echo '{"globs":["**/*.md"],"ignores":["**/.markdownlint*"],"config":{}}' >.markdownlint-cli2.yaml
echo '{}' >sub/.markdownlint.json
expect $'full\n'
rm sub/.markdownlint.json
echo '{"globs":["**/*.md"],"ignores":["**/*.md"],"config":{}}' >.markdownlint-cli2.yaml
echo '{"globs":["**/*.md"]}' >.markdownlint-cli2.jsonc
expect $'full\n'
echo '✓ Markdown 校验按内容复用，失败可重试，环境变化失效，旧任务不误标新输入'
