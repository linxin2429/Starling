#!/usr/bin/env bash
# 固定 go list 和 go-licenses 的输出，验证版本差异、fork 例外及损坏输入，不依赖网络。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
fixture=$(mktemp -d "$PWD/tmp/third-party-licenses-test.XXXXXXXX")
trap 'rm -rf "$fixture"' EXIT
export fixture
export PATH="$fixture/bin:$PATH"

mkdir -p "$fixture"/{scripts,pkg,bin,.cache/tools/bin,apps/a/cmd/a,services/b/cmd/b,third_party/mochi-mqtt,cache/js/ftoa,cache/map}
cp scripts/third-party-licenses.sh "$fixture/scripts/"
for file in cache/map/LICENSE cache/js/LICENSE cache/js/ftoa/LICENSE_LUCENE third_party/mochi-mqtt/LICENSE.md; do
  printf 'fixture %s\n' "$file" >"$fixture/$file"
done

cat >"$fixture/bin/go" <<'GO'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$*" == "env GOROOT" ]]; then
  echo "$fixture"
  exit 0
fi
[[ "$1" == list && "$2" == -deps && "$4" == *'.Replace'* ]]
printf 'github.com/linxin2429/Starling/pkg\t\t%s/pkg\n' "$fixture"
printf 'github.com/go-sourcemap/sourcemap\tv2.1.3+incompatible\t%s/cache/map\n' "$fixture"
[[ "${PWD##*/}" == b ]] || exit 0
fork="$fixture/third_party/mochi-mqtt"
version=v2.7.9
replace=""
case "$fault" in
  other_replace) replace=$'\t'"$fixture/cache/js" ;;
  fork_version) version=v2.7.8 ;;
  fork_location) fork="$fixture/cache/js" ;;
esac
printf 'github.com/dop251/goja\tv0.1.0\t%s/cache/js%s\n' "$fixture" "$replace"
printf 'github.com/mochi-mqtt/server/v2\t%s\t%s\t%s\n' "$version" "$fork" "$fork"
GO

cat >"$fixture/.cache/tools/bin/go-licenses" <<'SCANNER'
#!/usr/bin/env bash
set -euo pipefail
[[ "$1" == report && "$2" == . ]]
version=v2.1.3
[[ "${PWD##*/}" == a ]] || version=v2.1.3+incompatible
printf 'github.com/go-sourcemap/sourcemap\t%s\tBSD-2-Clause\t%s/cache/map/LICENSE\n' "$version" "$fixture"
[[ "${PWD##*/}" == b ]] || exit 0
version=v0.1.0
license=MIT
file="$fixture/cache/js/LICENSE"
fork_license=MIT
fork_file="$fixture/third_party/mochi-mqtt/LICENSE.md"
case "$fault" in
  wrong_version) version=v0.1.1 ;;
  unknown_version) version=Unknown ;;
  unknown_license) license=Unknown ;;
  wrong_folder) file="$fixture/cache/map/LICENSE" ;;
  traversal) file="$fixture/cache/js/../map/LICENSE" ;;
  absent_file) file="$fixture/cache/js/missing" ;;
  fork_license) fork_license=BSD-3-Clause ;;
  fork_file) fork_file="$fixture/cache/js/LICENSE" ;;
  missing_module) exit 0 ;;
esac
printf 'github.com/dop251/goja\t%s\t%s\t%s\n' "$version" "$license" "$file"
printf 'github.com/dop251/goja/ftoa\tv0.1.0\tLicenseRef-MIT-Lucent\t%s/cache/js/ftoa/LICENSE_LUCENE\n' "$fixture"
printf 'github.com/mochi-mqtt/server/v2\tUnknown\t%s\t%s\n' "$fork_license" "$fork_file"
SCANNER
chmod +x "$fixture/bin/go" "$fixture/.cache/tools/bin/go-licenses"

license_hash() { sha256sum <"$fixture/$1" | cut -d' ' -f1; }
{
  printf 'module\tversion\tlibrary\tdetected_spdx\tlicense_file\tlicense_sha256\tentrypoints\n'
  printf 'github.com/dop251/goja\tv0.1.0\tgithub.com/dop251/goja\tMIT\tLICENSE\t%s\tb\n' "$(license_hash cache/js/LICENSE)"
  printf 'github.com/dop251/goja\tv0.1.0\tgithub.com/dop251/goja/ftoa\tLicenseRef-MIT-Lucent\tftoa/LICENSE_LUCENE\t%s\tb\n' "$(license_hash cache/js/ftoa/LICENSE_LUCENE)"
  printf 'github.com/go-sourcemap/sourcemap\tv2.1.3+incompatible\tgithub.com/go-sourcemap/sourcemap\tBSD-2-Clause\tLICENSE\t%s\ta,b\n' "$(license_hash cache/map/LICENSE)"
  printf 'github.com/mochi-mqtt/server/v2\tv2.7.9\tgithub.com/mochi-mqtt/server/v2\tMIT\tLICENSE.md\t%s\tb\n' "$(license_hash third_party/mochi-mqtt/LICENSE.md)"
} >"$fixture/expected"

fault=none "$fixture/scripts/third-party-licenses.sh" >"$fixture/actual"
diff -u "$fixture/expected" "$fixture/actual"
for scenario in wrong_version unknown_version unknown_license wrong_folder traversal absent_file \
                other_replace fork_version fork_location fork_license fork_file missing_module; do
  if fault="$scenario" "$fixture/scripts/third-party-licenses.sh" >"$fixture/actual" 2>"$fixture/errors"; then
    echo "未拒绝错误的许可证记录 $scenario" >&2
    exit 1
  fi
  if [[ -s "$fixture/actual" || ! -s "$fixture/errors" ]]; then
    echo "错误场景 $scenario 输出了部分结果或缺少错误说明" >&2
    exit 1
  fi
done
echo 'third-party-licenses.sh 版本、路径、许可和缺项自测通过'
