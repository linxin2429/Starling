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
readonly mochi="$PWD/third_party/mochi-mqtt"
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
    go list -deps -f '{{with .Module}}{{printf "%s\t%s\t%s" .Path .Version .Dir}}{{with .Replace}}{{printf "\t%s" .Dir}}{{end}}{{end}}' . \
      | awk -F '\t' 'NF && $1 !~ /^github[.]com\/linxin2429\/Starling\//' | sort -u >"$work/modules"
    "$scanner" report . --ignore github.com/linxin2429/Starling --template "$work/report.tmpl" >"$work/rows"
    # 一个模块可能包含多个分别授权的子包。按最长模块路径匹配并核对实际文件归属。
    awk -F '\t' -v OFS='\t' -v entry="${dir##*/}" -v mochi="$mochi" '
      FILENAME == ARGV[1] { root[$1] = $3 "/"; version[$1] = $2; replacement[$1] = $4; next }
      # go-licenses 省略 +incompatible。只允许剥掉锁定版本的末尾后缀，输出仍保留原版本。
      # 本地替换会显示 Unknown；只接受已登记的 mochi 基线及其仓库内的 MIT 原文。
      function matches(m, detected, expected) {
        if (m == "github.com/mochi-mqtt/server/v2") {
          return (root[m] == mochi "/" && replacement[m] == mochi && version[m] == "v2.7.9" &&
                  (detected == "Unknown" || detected == version[m]) &&
                  $3 == "MIT" && $4 == mochi "/LICENSE.md")
        }
        if (replacement[m] != "" || version[m] == "") return 0
        expected = version[m]
        sub(/[+]incompatible$/, "", expected)
        return detected == version[m] || detected == expected
      }
      {
        mod = $1
        while (!(mod in root) && sub(/\/[^/]+$/, "", mod)) {}
        if (NF != 4 || !(mod in root) || !matches(mod, $2) || $3 == "" || $3 == "Unknown" ||
            index($4, root[mod]) != 1 || $4 ~ /\/\.\.\//) {
          print entry " 许可证或版本待核对：" $0 >"/dev/stderr"
          failed = 1
          next
        }
        seen[mod] = 1
        print mod, version[mod], $1, $3, substr($4, length(root[mod]) + 1), $4, entry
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
