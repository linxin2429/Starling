#!/usr/bin/env bash
# 预填 go build 的输出目录。摘要只检验完整性，能否跳过链接由 Go 的构建标识决定。
set -euo pipefail
source scripts/install-cache.sh
bin=${1:?缺少安装目录}
[[ $bin == /* ]] || bin=$PWD/$bin
shift
cache=$(ci_cache_root)/go
mkdir -p "$bin"
work=$(mktemp -d "$bin/.go-tools.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
export GOWORK=off
read -r -a go <<<"${GO:-go}"

build_tools() {
  local module=$1 pkg path name actual candidate
  local -a packages=()
  shift
  # 用相同的包清单预填和构建。枚举后移除的包必须报错，不能把未经构建的候选装进 PATH。
  "${go[@]}" -C "$module" list -find -buildvcs=false -f '{{if eq .Name "main"}}{{.ImportPath}} {{.Target}}{{end}}' "$@" >"$work/targets"
  while read -r pkg path; do
    [[ -n $pkg ]] || continue
    packages+=("$pkg")
    name=${path##*/}
    [[ -n $name ]] || continue
    candidate=$cache/$name
    if [[ -f $candidate && -x $candidate && -f $candidate.sha256 ]]; then
      cp "$candidate" "$work/bin/$name"
      actual=$(tool_digest "$work/bin/$name")
      if [[ $actual == "$(<"$candidate.sha256")" ]]; then
        echo "$actual" >"$work/$name.sha256"
      else
        rm "$work/bin/$name"
      fi
    fi
  done <"$work/targets"
  ((${#packages[@]})) || { echo "$module 未找到可构建的工具" >&2; exit 1; }
  "${go[@]}" -C "$module" build -trimpath -buildvcs=false -o "$work/bin/" "${packages[@]}"
}

mkdir "$work/bin"
build_tools tools "$@"
for dir in ${ISOLATED_TOOL_DIRS:-}; do build_tools "tools/$dir" tool; done
for path in "$work"/bin/*; do
  name=${path##*/}
  actual=$(tool_digest "$path")
  if [[ ! -f $work/$name.sha256 || $actual != "$(<"$work/$name.sha256")" ]]; then
    publish_tool "$path" "$cache/$name" "$actual"
  fi
  mv "$path" "$bin/"
done
