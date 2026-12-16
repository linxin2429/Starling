#!/usr/bin/env bash
# 按入口生成第三方 Go 许可证 TSV，输出到标准输出。用法见 docs/security/third-party-licenses.md。
set -euo pipefail
cd "$(dirname "$0")/.."

export LC_ALL=C CGO_ENABLED=0 GOOS=linux GOARCH="${GOARCH:-amd64}" GOFLAGS=-mod=readonly
export GOWORK="${GOWORK:-$PWD/go.work}"
# GOWORK=off 时仓库根目录没有 go.mod，在实际模块中解析自动选择的工具链。
GOROOT=$(cd pkg && go env GOROOT)
export GOROOT
export PATH="$GOROOT/bin:$PATH"
readonly scanner="$PWD/.cache/tools/bin/go-licenses"
[[ -x "$scanner" && -n "$GOROOT" ]] || { echo '请检查 Go 工具链并运行 make tools' >&2; exit 1; }
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/third-party-licenses.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
export TMPDIR="$work" GOTMPDIR="$work"

# 仅使用缓存中实际匹配的许可证文件。网络探测的 URL 可能缺失或随网络环境变化。
cat >"$work/report.tmpl" <<'TMPL'
{{range .}}{{printf "%s\t%s\t%s\t%s\n" .Name .Version .LicenseName .LicensePath}}{{end -}}
TMPL

for dir in apps/*/cmd/* services/*/cmd/* test/cmd/*; do
  [[ -d "$dir" ]] || continue
  (
    cd "$dir"
    go list -deps -f '{{if .Module}}{{printf "%s\t%s\t%s" .Module.Path .Module.Version .Module.Dir}}{{end}}' . \
      | awk -F '\t' 'NF && $1 !~ /^github[.]com\/linxin2429\/Starling\//' | sort -u >"$work/modules"
    "$scanner" report . --ignore github.com/linxin2429/Starling --template "$work/report.tmpl" >"$work/rows"
    # 一个模块可能包含多个分别授权的子包。按最长模块路径匹配并核对实际文件归属。
    awk -F '\t' -v OFS='\t' -v entry="${dir##*/}" '
      NR == FNR { root[$1] = $3 "/"; version[$1] = $2; next }
      {
        mod = $1
        while (!(mod in root) && sub(/\/[^/]+$/, "", mod)) {}
        if (!(mod in root) || $2 != version[mod] || $3 == "" || $3 == "Unknown" || index($4, root[mod]) != 1) {
          print entry " 许可证或版本待核对：" $0 >"/dev/stderr"
          failed = 1
          next
        }
        seen[mod] = 1
        print mod, $2, $1, $3, substr($4, length(root[mod]) + 1), $4, entry
      }
      END {
        for (m in root) if (!(m in seen)) {
          print entry " 缺少许可证记录：" m >"/dev/stderr"
          failed = 1
        }
        if (failed || !FNR) exit 1
      }' "$work/modules" "$work/rows" >>"$work/all"
  )
done

# 先排序再合并入口，避免输出依赖遍历顺序；绝对路径只用于本机核对文件摘要。
sort -u "$work/all" | awk -F '\t' -v OFS='\t' '
  { key = $1 FS $2 FS $3 FS $4 FS $5 FS $6; entries[key] = entries[key] (entries[key] ? "," : "") $7 }
  END { for (key in entries) print key, entries[key] }' | sort |
while IFS=$'\t' read -r mod version lib spdx file path entries; do
  digest=$(sha256sum <"$path")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$mod" "$version" "$lib" "$spdx" "$file" "${digest%% *}" "$entries"
done >"$work/result"
[[ -s "$work/result" ]] || { echo '许可证扫描结果为空' >&2; exit 1; }
printf 'module\tversion\tlibrary\tdetected_spdx\tlicense_file\tlicense_sha256\tentrypoints\n'
cat "$work/result"
