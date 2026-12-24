#!/usr/bin/env bash
# 验证 Markdown 提取、Docker 批量渲染和逐图回退，避免自测启动浏览器。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-mermaid-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir -p "$work"/{scripts,bin}
cp scripts/check-mermaid.sh "$work/scripts/"
cd "$work"
export PATH="$work/bin:$PATH" TRACE="$work/trace"

cat >bin/docker <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 = info ]]; then [[ $MODE != npx ]]; exit; fi
while [[ $1 != -v ]]; do shift; done
cd "${2%:/data}"
exec sh -c "${!#}"
EOF
cat >bin/mmdc <<'EOF'
#!/usr/bin/env bash
set -eu
while [[ $1 != -i ]]; do shift; done
echo "${2##*/}" >>"$TRACE"
if [[ $2 = batch.md ]]; then
  [[ $(grep -c '^```mermaid$' "$2") = 3 ]]
  [[ $(grep '^graph' "$2") = $'graph A\ngraph B\ngraph C' ]]
  case "$MODE" in
    error) exit 1 ;;
    incomplete) echo svg >batch-1.svg; echo svg >batch-3.svg; exit ;;
    empty) : >batch-2.svg; echo svg >batch-1.svg; echo svg >batch-3.svg; exit ;;
  esac
  for n in 1 2 3; do echo svg >"batch-$n.svg"; done
  exit
fi
if [[ $MODE = error ]] && grep -qx 'graph C' "$2"; then echo 'syntax error'; exit 1; fi
echo svg >"$4"
EOF
chmod +x bin/{docker,mmdc}
ln -s mmdc bin/npx

cat >a.md <<'EOF'
```mermaid
graph A
```

  ```mermaid
graph B
  ```
EOF
printf '%s\n' '# C' '' '```mermaid' 'graph C' '```' >b.md
single=$'00001.mmd\n00002.mmd\n00003.mmd'

check_rendering() {
  local mode=$1 commands=$2 expected=$3 output
  : >"$TRACE"
  if output=$(MODE="$mode" scripts/check-mermaid.sh 2>&1); then
    [[ $mode != error && $mode != invalid ]]
  else
    [[ $mode = error || $mode = invalid ]]
  fi
  [[ $(cat "$TRACE") = "$commands" && $output = *"$expected"* ]]
  [[ -z $(find tmp -mindepth 1 -print -quit) ]]
  echo "  ✓ Mermaid $mode $expected"
}

check_rendering batch batch.md '通过（3 个图）'
check_rendering incomplete $'batch.md\n'"$single" '通过（3 个图）'
check_rendering empty $'batch.md\n'"$single" '通过（3 个图）'
check_rendering error $'batch.md\n'"$single" 'b.md:3'
check_rendering npx "$single" '通过（3 个图）'
printf '%s\n' '```mermaid' 'graph C' '%% :::' '```' >b.md
check_rendering ambiguous "$single" '通过（3 个图）'
printf '%s\n' '```mermaid' '```' >b.md
check_rendering invalid '' 'b.md:1 Mermaid 图为空'
printf '%s\n' '```mermaid' 'graph C' >b.md
check_rendering invalid '' 'b.md:1 Mermaid 围栏未闭合'
