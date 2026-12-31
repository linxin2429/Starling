#!/usr/bin/env bash
# 按目录加载的代理规则（.claude/rules/*.md）的查询与检查。
#   scripts/agent-rules.sh <路径>...  列出适用于这些路径的规则文件。Claude Code 会自动加载，其他工具用它查找
#   scripts/agent-rules.sh --hook     Codex 的 PreToolUse hook（.codex/hooks.json），提示补丁涉及的文件适用哪些规则
#   scripts/agent-rules.sh --check    检查 paths 能匹配到文件，且规则、AGENTS.md 与 docs/open-issues.md 引用的内容仍然存在（make docs-lint）
set -euo pipefail
shopt -s nullglob

caller=$PWD
cd "$(dirname "$0")/.."

readonly RULES_DIR=.claude/rules
# 正文提到但不指向仓库内容的词：明确不建立的目录、Mermaid 图类型
readonly ALLOWED=" docs/plans/ sequenceDiagram erDiagram "

fail() {
  echo "✗ $*" >&2
  failed=1
}

# 服务处理器可能以业务动作命名。按批次核对导入路径，保留改名前、删除前和暂存的版本。
uses_messaging() {
  local tree=$1 targets=$2 fork=$3 path rev code start
  local -a paths=() batch=() versions=(--untracked --cached HEAD)
  local imports='^[[:space:]]*(import[[:space:]]+)?([[:alnum:]_.]+[[:space:]]+)?["`](github\.com/linxin2429/Starling/pkg/mq|github\.com/nats-io/nats\.go)(/|["`])'
  [[ -z "$fork" ]] || versions+=("$fork")
  while IFS= read -r path; do
    [[ "$path" == services/*.go ]] && paths+=("$path")
  done <<<"$targets"
  for ((start=0; start<${#paths[@]}; start+=256)); do
    for rev in "${versions[@]}"; do
      batch=("${paths[@]:start:256}")
      if [[ "$rev" == --untracked ]]; then
        # 旧目录在工作区已经不存在，交给索引与提交快照核对。
        batch=()
        for path in "${paths[@]:start:256}"; do
          [[ -f "$tree/$path" ]] && batch+=("$path")
        done
        [[ ${#batch[@]} -gt 0 ]] || continue
      fi
      if git -C "$tree" --literal-pathspecs grep -qE -e "$imports" "$rev" -- "${batch[@]}"; then
        return 0
      else
        code=$?
        [[ $code == 1 ]] || return 2
      fi
    done
  done
  return 1
}

matches_rule() {
  local rule=$1 tree=$2 targets=$3 fork=${4:-} pattern list
  list=$(patterns "$rule") || return 2
  if [[ -z "$list" ]]; then
    echo "✗ $rule 缺少 paths，无法判断适用范围" >&2
    return 2
  fi
  while IFS= read -r pattern; do
    if grep -qE "$(to_regex "$pattern")" <<<"$targets"; then return 0; fi
  done <<<"$list"
  [[ "$rule" == */messaging.md ]] || return 1
  # 保留原清单对目录名和新增 subscriber 文件的识别，覆盖还没有直接导入的处理逻辑。
  if grep -qE '^services/.*((consum|inbox|outbox|messag|event|ingest)[^/]*/|subscriber).*\.go$' <<<"$targets"; then return 0; fi
  uses_messaging "$tree" "$targets" "$fork"
}

# patterns <规则文件>：输出 frontmatter 中 paths 列表的各项
patterns() {
  awk '
    NR == 1 { if ($0 != "---") exit; next }
    $0 == "---" { exit }
    $0 == "paths:" { on = 1; next }
    on && match($0, /^  - ".+"$/) { print substr($0, 6, length($0) - 6); next }
    { on = 0 }
  ' "$1"
}

# to_regex <通配>：** 匹配任意层目录，* 不跨目录
to_regex() {
  local rest=$1 out=""
  while [[ -n "$rest" ]]; do
    case "$rest" in
      '**/'*) out+='(.*/)?' rest=${rest:3} ;;
      '**'*) out+='.*' rest=${rest:2} ;;
      '*'*) out+='[^/]*' rest=${rest:1} ;;
      [.+\(\)\|^\$]*) out+="\\${rest:0:1}" rest=${rest:1} ;;
      *) out+=${rest:0:1} rest=${rest:1} ;;
    esac
  done
  echo "^$out\$"
}

# 补丁可能新建尚不存在的目录，按路径分量消去 . 和 ..，不要求目标已存在。
normalize() {
  local part result=""
  local -a parts
  IFS=/ read -ra parts <<<"$1"
  for part in "${parts[@]}"; do
    case "$part" in
      ''|.) ;;
      ..) result=${result%/*} ;;
      *) result+="/$part" ;;
    esac
  done
  printf '%s\n' "${result:-/}"
}

lookup() {
  local base=$1 rule path tree files roots root
  shift
  local -A targets=()
  local -a trees=()
  roots=$(git -c core.quotePath=false worktree list --porcelain | sed -n 's/^worktree //p') || return 1
  for path in "$@"; do
    [[ "$path" == /* ]] || path="$base/$path"
    path=$(normalize "$path")
    # 嵌套工作树按最长目录前缀归属，允许从任一分支查询同仓库的其他树。
    tree=""
    while IFS= read -r root; do
      [[ "$path/" == "$root/"* && ${#root} -gt ${#tree} ]] && tree=$root
    done <<<"$roots"
    [[ -n "$tree" ]] || continue
    path=${path#"$tree"}
    path=${path#/}
    path=${path:-.}
    [[ ${targets[$tree]+set} ]] || trees+=("$tree")
    if [[ -d "$tree/$path" ]]; then
      files=$(git -C "$tree" -c core.quotePath=false --literal-pathspecs ls-files --cached --others --exclude-standard -- "$path") || return 1
      targets[$tree]+="$files"$'\n'
    else
      targets[$tree]+=$path$'\n'
    fi
    # 整个目录移出后原路径已不存在，仍须按 HEAD 中的文件和导入匹配。
    if [[ -d "$tree/$path" || ! -e "$tree/$path" ]]; then
      files=$(git -C "$tree" -c core.quotePath=false --literal-pathspecs diff --cached --name-only --no-renames --diff-filter=D -- "$path") || return 1
      targets[$tree]+="$files"$'\n'
    fi
  done
  for tree in "${trees[@]}"; do
    for rule in "$tree/$RULES_DIR"/*.md; do
      if matches_rule "$rule" "$tree" "${targets[$tree]}"; then
        printf '%s\n' "${rule#"$base"/}"
      elif [[ $? != 1 ]]; then
        return 1
      fi
    done
  done
}

# hook：从标准输入读取 Codex 的 hook 输入，只提示，不拦截。无法解析时以非零状态退出，Codex 会显示原因并继续
hook() {
  local input cwd list rules
  local paths=()
  input=$(cat)
  cwd=$(jq -er '.cwd | select(type == "string" and startswith("/"))' <<<"$input")
  list=$(jq -er '.tool_input.command' <<<"$input" |
    sed -nE 's/^\*\*\* ((Add|Update|Delete) File|Move to): (.+)$/\3/p')
  [[ -n "$list" ]] || return 0
  mapfile -t paths <<<"$list"
  rules=$(lookup "$cwd" "${paths[@]}")
  [[ -n "$rules" ]] || return 0
  jq -n --arg rules "$rules" '{hookSpecificOutput: {
    hookEventName: "PreToolUse",
    additionalContext: "本次修改的文件适用以下目录规则。本会话还没有读过的，先读完，再核对刚才的修改：\n\($rules)"
  }}'
}

check_paths() {
  local rule=$1 list pattern
  list=$(patterns "$rule")
  if [[ -z "$list" ]]; then
    fail "$rule：缺少 paths。每次会话都需要的内容写在 AGENTS.md 中"
    return
  fi
  while IFS= read -r pattern; do
    if [[ "$pattern" == *[{}[\]?]* ]]; then
      fail "$rule：$pattern 只能使用 * 和 **，多个目录分行列出"
    elif ! grep -qE "$(to_regex "$pattern")" <<<"$files"; then
      fail "$rule：$pattern 没有匹配到任何文件"
    fi
  done <<<"$list"
}

# check_refs <文件>：核对反引号中的仓库路径、make 目标和代码标识符，以及规范、ADR 与改动记录的编号
check_refs() {
  local doc=$1 body token id found
  body=$(sed '/^```/,/^```/d' "$doc")
  while IFS= read -r token; do
    [[ "$ALLOWED" != *" $token "* ]] || continue
    case "$token" in
      *[\<\>\*]* | *NNNN*) continue ;;
      "make "*)
        id=$(awk '{print $2}' <<<"$token")
        grep -qE "^([a-z0-9-]+ )*$id( [a-z0-9-]+)*:" Makefile || fail "$doc：Makefile 中没有目标 $id"
        ;;
      */*)
        # 只核对以仓库顶层目录开头的路径，忽略其后的命令参数
        token=${token%% *}
        [[ -e "${token%%/*}" && "$token" =~ ^[A-Za-z0-9._/-]+$ ]] || continue
        # 被 git 忽略的路径是运行时产物，可能尚未生成
        [[ -e "$token" ]] || git check-ignore -q "$token" || fail "$doc：$token 不存在"
        ;;
      *)
        # 含大小写混合字母的标识符，例如 InTx、idgen.Derive
        id=${token##*.}
        if [[ "$token" =~ ^[A-Za-z][A-Za-z0-9_.]*$ && "$id" =~ [a-z] && "$id" =~ [A-Z] ]]; then
          git grep -qwF --untracked -e "$id" -- '*.go' '*.proto' '*.tla' '*.sh' '*.yaml' ||
            fail "$doc：代码中找不到 $token"
        fi
        ;;
    esac
  done < <(grep -oE '`[^`]+`' <<<"$body" | tr -d '`' | sort -u)

  while IFS= read -r id; do
    grep -rqw -- "$id" docs/standards || fail "$doc：docs/standards 中没有 $id"
  done < <(grep -oE '\b(GO|LAY|API|ERR|LOG|OBS|PG|TD|MQ|CFG|SEC|TEST|DEP)-[0-9]+\b' <<<"$body" | sort -u)

  while IFS= read -r id; do
    found=(docs/adr/"${id#ADR-}"-*.md)
    [[ ${#found[@]} -gt 0 ]] || fail "$doc：$id 不存在"
  done < <(grep -oE '\bADR-[0-9]{4}\b' <<<"$body" | sort -u)

  while IFS= read -r id; do
    found=(docs/"$id"-*.md)
    [[ ${#found[@]} -gt 0 ]] || fail "$doc：改动记录 $id 不存在"
  done < <(sed -E 's/`[^`]*`//g; s/ADR-[0-9]{4}//g' <<<"$body" | grep -oE '\b0[0-9]{3}\b' | sort -u)
}

case "${1:-}" in
  "")
    echo "用法：$0 <路径>... | --hook | --check" >&2
    exit 1
    ;;
  --check)
    failed=0
    files=$(git ls-files --cached --others --exclude-standard)
    rules=("$RULES_DIR"/*.md)
    for rule in "${rules[@]}"; do
      check_paths "$rule"
      check_refs "$rule"
    done
    check_refs AGENTS.md
    check_refs docs/open-issues.md
    [[ $failed == 0 ]] || exit 1
    echo "✓ 代理规则检查通过（${#rules[@]} 份规则、AGENTS.md 与未解决的问题）"
    ;;
  --hook) hook ;;
  --messaging)
    # 供 agent-checks 复用当前脚本的消息规则，在清单调用方的 Git 快照中检查。
    targets=""
    while IFS= read -r -d '' path; do targets+=${path//$'\n'/ }$'\n'; done
    if matches_rule "$RULES_DIR/messaging.md" "$caller" "$targets" "$2"; then
      echo messaging
    elif [[ $? != 1 ]]; then
      exit 1
    fi
    ;;
  *)
    rules=$(lookup "$caller" "$@")
    if [[ -n "$rules" ]]; then printf '%s\n' "$rules"; else echo "没有适用的目录规则" >&2; fi
    ;;
esac
